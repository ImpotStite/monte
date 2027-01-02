use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveMarketDataUpdate,
    live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, env_var_any, initial_lookback_env, market_data_root_env,
    now_timestamp_ns, optional_long_value, parse_segment_duration_env, rest_client,
    run_seconds_env, timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{ReadyFrames, connect_websocket};
use crate::replay::level_archive::{LevelEvent, LevelEventKind};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::{InstrumentId, Side};
use monte_venues::upbit::{self, MarketDefinition};
use serde::Deserialize;
use serde_json::json;
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "Upbit";
const UPBIT_DATA_DIR_NAME: &str = "upbit";
const DEFAULT_WS_URL: &str = "wss://api.upbit.com/websocket/v1";
/// Maximum orderbook depth supported by Upbit's public websocket (`{code}.30`).
const ORDERBOOK_DEPTH: usize = 30;
/// Upbit closes idle websocket connections after 120 seconds with no traffic;
/// send a ping well inside that window so quiet markets stay connected.
const PING_INTERVAL: Duration = Duration::from_secs(30);
/// Exit if no websocket frame (data or pong) arrives for this long, so a
/// half-open TCP socket is restarted promptly instead of stalling on RTO.
const SILENCE_LIMIT: Duration = Duration::from_secs(90);
/// Upbit's `ask_bid` (`BID` = buy aggressor, `ASK` = sell aggressor) is
/// normalized to aggressor side at archive time; replay reads it the same way.
pub(crate) const TRADE_SIDE: ArchivedTradeSide = ArchivedTradeSide::Aggressor;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/upbit_market_event.avsc"))
            .context("failed to parse Upbit Avro schema")?,
    ));
    App::new(config, schema)?.run().await
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn new(config: Config, schema: &'static Schema) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("upbit-market-data-writer");
        let publisher_session_id = new_publisher_session_id("upbit");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.market.clone(),
                    MarketRuntime {
                        symbol: market.symbol.clone(),
                        instrument: market.instrument(),
                        last_orderbook_timestamp_ns: None,
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                upbit::VENUE,
                                &market.symbol,
                                Some("spot"),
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
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self {
            config,
            schema,
            markets,
            min_event_timestamp_ns,
            publisher,
            publisher_session_id,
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
        let (mut ws, receive_clock) = connect_websocket(&self.config.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.config.ws_url))?;

        let codes = self.subscribed_codes();
        self.send_subscription(&mut ws, &codes).await?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut ping_tick = tokio::time::interval(PING_INTERVAL);
        ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping_tick.tick().await;
        let mut last_message = Instant::now();
        // Editing the recorded instruments file adds its new markets.
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = ping_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail!("Upbit websocket silent for {}s", SILENCE_LIMIT.as_secs());
                    }
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .context("failed to send Upbit websocket ping")?;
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
                    // Take every frame that is ready before publishing, so the
                    // frames of one socket read go out as one envelope per market.
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail!("Upbit websocket closed");
                        };
                        last_message = Instant::now();
                        match message.context("Upbit websocket error")? {
                            Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                            Message::Binary(bytes) => {
                                let text = std::str::from_utf8(&bytes)
                                    .context("Upbit websocket binary message is not UTF-8")?;
                                self.handle_text(text, received_timestamp_ns)?;
                            }
                            Message::Ping(payload) => {
                                ws.send(Message::Pong(payload))
                                    .await
                                    .context("failed to send pong")?;
                            }
                            Message::Close(frame) => {
                                bail!("Upbit websocket closed by the venue: {frame:?}")
                            }
                            Message::Pong(_) | Message::Frame(_) => {}
                        }
                        let Some(next) = ready.next(&mut ws, &receive_clock) else {
                            break;
                        };
                        frame = (next.message, next.received_ns);
                    }
                }
            }
            // Publish what the frames and timers just handled gathered.
            self.flush_live()?;
        }

        Ok(())
    }

    fn subscribed_codes(&self) -> Vec<String> {
        let mut codes: Vec<String> = self.markets.keys().cloned().collect();
        codes.sort();
        codes
    }

    /// Sends Upbit's subscription array. Upbit replaces the connection's
    /// subscription on each request, so this always lists every active market.
    async fn send_subscription<S>(&self, ws: &mut S, codes: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let orderbook_codes: Vec<String> = codes
            .iter()
            .map(|code| format!("{code}.{ORDERBOOK_DEPTH}"))
            .collect();
        let payload = json!([
            { "ticket": self.publisher_session_id },
            { "type": "orderbook", "codes": orderbook_codes },
            { "type": "trade", "codes": codes, "is_only_realtime": true },
            { "format": "SIMPLE" }
        ]);
        ws.send(Message::Text(payload.to_string().into()))
            .await
            .context("failed to subscribe Upbit orderbook and trade streams")
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.config.ws_url {
            crate::events::restart_required(
                "upbit",
                crate::events::RestartSetting::Connection,
                "websocket URL",
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets.contains_key(&market.market))
            .cloned()
            .collect::<Vec<_>>();
        if !new_markets.is_empty() {
            for market in &new_markets {
                self.add_market(&new_config, market.clone())?;
                crate::events::market_added("upbit", None, &market.market);
            }
            let codes = self.subscribed_codes();
            self.send_subscription(ws, &codes).await?;
        }
        self.config = new_config;
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.market.clone(),
            MarketRuntime {
                symbol: market.symbol.clone(),
                instrument: market.instrument(),
                last_orderbook_timestamp_ns: None,
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        upbit::VENUE,
                        &market.symbol,
                        Some("spot"),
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
        let msg: WsMessage = serde_json::from_str(text)
            .with_context(|| format!("failed to decode Upbit message {text}"))?;
        if let Some(error) = msg.error {
            bail!(
                "Upbit websocket error {}: {}",
                error.name.unwrap_or_default(),
                error.message.unwrap_or_default()
            );
        }
        match msg.message_type.as_deref() {
            Some("orderbook") => self.handle_orderbook(text, received_timestamp_ns),
            Some("trade") => self.handle_trade(text, received_timestamp_ns),
            // Keepalive status reply (`{"status":"UP"}`) or unknown control frame.
            None if msg.status.is_some() => Ok(()),
            _ => Ok(()),
        }
    }

    fn handle_orderbook(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let ob: WsOrderbook = serde_json::from_str(text)
            .with_context(|| format!("failed to decode Upbit orderbook {text}"))?;
        let Some(market) = self.markets.get_mut(&ob.code) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, ob.timestamp)?;
        // Hot-reloading a subscription causes Upbit to send a SNAPSHOT frame
        // for already-subscribed markets that can be older than the last
        // REALTIME orderbook; ignore any orderbook older than what we applied.
        if market
            .last_orderbook_timestamp_ns
            .is_some_and(|last| timestamp_ns < last)
        {
            return Ok(());
        }
        market.last_orderbook_timestamp_ns = Some(timestamp_ns);
        let mut bids = Vec::with_capacity(ob.orderbook_units.len());
        let mut asks = Vec::with_capacity(ob.orderbook_units.len());
        for unit in ob.orderbook_units {
            ensure!(
                unit.bid_price.is_finite()
                    && unit.bid_size.is_finite()
                    && unit.ask_price.is_finite()
                    && unit.ask_size.is_finite(),
                "non-finite Upbit orderbook level in {}",
                ob.code
            );
            ensure!(
                unit.bid_price >= 0.0
                    && unit.bid_size >= 0.0
                    && unit.ask_price >= 0.0
                    && unit.ask_size >= 0.0,
                "negative Upbit orderbook level in {}",
                ob.code
            );
            // Upbit pads missing side levels with 0 price / 0 size when one
            // side has fewer than 30 levels.
            if unit.bid_price > 0.0 && unit.bid_size > 0.0 {
                bids.push(Level {
                    price: unit.bid_price,
                    size: unit.bid_size,
                });
            }
            if unit.ask_price > 0.0 && unit.ask_size > 0.0 {
                asks.push(Level {
                    price: unit.ask_price,
                    size: unit.ask_size,
                });
            }
        }
        let symbol = market.symbol.clone();
        market.append_event(UpbitEvent {
            event_timestamp_ns: Some(timestamp_ns),
            timestamp_ns,
            received_timestamp_ns,
            market: ob.code,
            symbol,
            source_sequence: None,
            payload: UpbitPayload::Snapshot { bids, asks },
        })
    }

    fn handle_trade(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let trade: WsTrade = serde_json::from_str(text)
            .with_context(|| format!("failed to decode Upbit trade {text}"))?;
        // Skip pre-subscribe snapshot trades so reconnecting never replays an
        // old print as a fresh trade.
        if trade
            .stream_type
            .as_deref()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("SNAPSHOT"))
        {
            return Ok(());
        }
        let Some(market) = self.markets.get_mut(&trade.code) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.trade_timestamp)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        let event_timestamp_ns = Some(timestamp_ms_to_ns(VENUE, trade.timestamp)?);
        ensure!(
            trade.trade_price.is_finite()
                && trade.trade_volume.is_finite()
                && trade.trade_price >= 0.0
                && trade.trade_volume >= 0.0,
            "invalid Upbit trade price/volume in {}",
            trade.code
        );
        let side = side_from_upbit_ask_bid(&trade.ask_bid)?;
        let symbol = market.symbol.clone();
        market.append_event(UpbitEvent {
            event_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            market: trade.code,
            symbol,
            source_sequence: Some(trade.sequential_id),
            payload: UpbitPayload::Trade {
                side,
                price: trade.trade_price,
                size: trade.trade_volume,
                trade_id: trade.sequential_id.to_string(),
                extra: (),
            },
        })
    }
}

struct MarketRuntime {
    symbol: String,
    instrument: InstrumentId,
    /// Venue timestamp (ns) of the most recent orderbook applied for this
    /// market, used to ignore older SNAPSHOT frames sent on re-subscribe.
    last_orderbook_timestamp_ns: Option<i64>,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn append_event(&mut self, event: UpbitEvent) -> Result<()> {
        // Batch for the live stream first: it should not wait on the archive.
        let sequence_number = self.publish_live_event(&event);
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
        // Held until the envelope is published (`flush_live`): queueing it
        // wakes the writer thread, which the live stream must not wait on.
        self.writer
            .hold_with(timestamp_ns, move || event.into_avro(sequence_number));
        Ok(())
    }

    /// Adds `event` to the live envelope of its socket read and returns the
    /// envelope's sequence number, which its archive row records.
    fn publish_live_event(&mut self, event: &UpbitEvent) -> i64 {
        let updates = self.live_updates(event);
        self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
        )
    }

    /// Builds `MarketDataUpdate`s through the same normalizer replay uses
    /// (`LevelEvent::into_updates`) and wraps them for the live envelope, so
    /// the live stream matches replay identically.
    fn live_updates(&self, event: &UpbitEvent) -> Vec<LiveMarketDataUpdate> {
        let normalized = LevelEvent {
            timestamp_ns: event.received_timestamp_ns,
            venue_timestamp_ns: crate::replay::venue_time(
                event.timestamp_ns,
                event.received_timestamp_ns,
            ),
            source_sequence: event.source_sequence.and_then(|s| u64::try_from(s).ok()),
            kind: match &event.payload {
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
        match normalized.into_updates(self.instrument.clone()) {
            Ok(updates) => live_updates_from_market_data_updates(updates),
            Err(error) => {
                eprintln!("{error:#}");
                vec![LiveMarketDataUpdate::Status {
                    message: format!("{error:#}"),
                }]
            }
        }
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
    markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every market its
    /// recorded instruments file lists, looked up on Upbit's orderbook
    /// instruments API. The config watcher re-runs this whenever that file
    /// changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let market_codes = recorded_markets()?;
        let ws_url =
            env_var_any(&["UPBIT_WS_URL", "WS_URL"]).unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let rest_url =
            env_var_any(&["UPBIT_REST_URL"]).unwrap_or_else(|| upbit::DEFAULT_REST_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(UPBIT_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let http = rest_client("the Upbit REST client")?;
        let markets = upbit::fetch_definitions(&http, &rest_url, &market_codes)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Upbit markets")?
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
            markets,
        })
    }
}

/// One entry of the recorded instruments file: an Upbit market code,
/// `KRW-BTC`. The instrument ID comes from the naming rule in
/// `monte_venues::upbit`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market: String,
}

fn recorded_markets() -> Result<Vec<String>> {
    let mut markets = Vec::new();
    for RecordedMarket { market } in load_recorded::<RecordedMarket>()? {
        ensure!(
            !market.is_empty() && market.trim() == market,
            "invalid Upbit market code {market:?}"
        );
        ensure!(
            !markets.contains(&market),
            "Upbit market {market} is listed twice"
        );
        markets.push(market);
    }
    Ok(markets)
}

#[derive(Clone)]
struct MarketConfig {
    market: String,
    symbol: String,
    instrument: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            market: definition.market.clone(),
            symbol: definition.symbol().to_owned(),
            instrument: definition.instrument.clone(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode an Upbit market definition")?,
        })
    }

    fn instrument(&self) -> InstrumentId {
        InstrumentId::from(self.instrument.as_str())
    }
}

#[derive(Clone)]
struct UpbitEvent {
    event_timestamp_ns: Option<i64>,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    market: String,
    symbol: String,
    source_sequence: Option<i64>,
    payload: UpbitPayload,
}

impl UpbitEvent {
    fn into_avro(self, sequence_number: i64) -> Value {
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
            ("market".to_string(), Value::String(self.market)),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("payload".to_string(), payload),
        ])
    }
}

type UpbitPayload = LevelPayload<()>;

#[derive(Deserialize)]
struct WsMessage {
    #[serde(rename = "ty", default)]
    message_type: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    error: Option<WsErrorBody>,
}

#[derive(Deserialize)]
struct WsErrorBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Deserialize)]
struct WsOrderbook {
    #[serde(rename = "cd")]
    code: String,
    #[serde(rename = "tms")]
    timestamp: i64,
    #[serde(rename = "obu")]
    orderbook_units: Vec<WsOrderbookUnit>,
}

#[derive(Deserialize)]
struct WsOrderbookUnit {
    #[serde(rename = "ap")]
    ask_price: f64,
    #[serde(rename = "bp")]
    bid_price: f64,
    #[serde(rename = "as")]
    ask_size: f64,
    #[serde(rename = "bs")]
    bid_size: f64,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "cd")]
    code: String,
    #[serde(rename = "tms")]
    timestamp: i64,
    #[serde(rename = "ttms")]
    trade_timestamp: i64,
    #[serde(rename = "tp")]
    trade_price: f64,
    #[serde(rename = "tv")]
    trade_volume: f64,
    #[serde(rename = "ab")]
    ask_bid: String,
    #[serde(rename = "sid")]
    sequential_id: i64,
    #[serde(rename = "st", default)]
    stream_type: Option<String>,
}

/// One background rotating writer for an Upbit market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "upbit-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.market.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "upbit".to_string()),
                ("market".to_string(), market.market.clone()),
                ("market_symbol".to_string(), market.symbol.clone()),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: VENUE,
        },
    )
}

fn side_from_upbit_ask_bid(value: &str) -> Result<Side> {
    match value.trim().to_ascii_uppercase().as_str() {
        "BID" => Ok(Side::Buy),
        "ASK" => Ok(Side::Sell),
        other => bail!("unsupported Upbit ask_bid {other}"),
    }
}

#[cfg(test)]
#[path = "upbit_tests.rs"]
mod tests;
