//! Based (Atlas on LayerZero's Zero chain) public WebSocket market-data
//! recorder.
//!
//! Subscribes to Based's Binance-compatible combined streams
//! (`<symbol>@depth@0ms` and `<symbol>@trade` by default), seeds diff-depth
//! books via `GET /fapi/v1/depth?limit=500`, maintains `LocalBook` for
//! periodic minute images, emits empty-snapshot unseed markers on sequence
//! gaps, archives UTC-aligned 15-minute Avro segments, and publishes
//! socket-read batches over NATS.

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{
    ArchivedTradeSide, Level, LevelPayload, TradeExtra, is_book_trade_type,
    levels_from_string_pairs,
};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    ShutdownSignal, WsStr, normalize_symbol, now_timestamp_ns, optional_long_value, optional_value,
    parse_decimal_f64, periodic_images_enabled, timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use monte_core::Side;
use monte_venues::based::{self, Category};
use serde::{Deserialize, Deserializer as _, de};
use serde_json::{json, value::RawValue};
use std::{
    collections::{HashMap, HashSet},
    ops::Deref,
    path::PathBuf,
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

const VENUE: &str = "Based";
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
];
const TRADE_FIELDS: &[&str] = &["e", "E", "T", "s", "t", "p", "q", "m", "M", "X"];
const HEARTBEAT_PERIOD: Duration = Duration::from_secs(20);

mod config;
mod diff_book;
#[cfg(test)]
mod recorder_tests;

use crate::binance::depth_snapshot::{SnapshotFetcher, SnapshotResult};
use config::{BookStream, Config, MarketConfig, market_streams};
use diff_book::DiffBook;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    match config.category {
        Some(category) => crate::archive_lock::claim_category(&config.data_dir, category.as_str())?,
        None => crate::archive_lock::claim(&config.data_dir)?,
    }
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/based_market_event.avsc"))
            .context("failed to parse Based Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: Category,
    ws_url: String,
    base_ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    book_stream: BookStream,
    depth_levels: u16,
    depth_interval: String,
    markets: HashMap<String, MarketRuntime>,
    diff_books: HashMap<String, DiffBook>,
    fetcher: SnapshotFetcher,
    snapshot_results: Option<UnboundedReceiver<SnapshotResult>>,
    min_event_timestamp_ns: i64,
    subscription_request_id: u64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    reported_unknown_fields: HashSet<String>,
    /// Message counters used to sample `warn_unknown_fields` on high-rate
    /// `@depth` and `@trade` streams (frame 1 and every `HIGH_RATE_AUDIT_EVERY`
    /// frames to avoid a second JSON parse on every tick).
    depth_frames: u64,
    trade_frames: u64,
}

const HIGH_RATE_AUDIT_EVERY: u64 = 10_000;

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("based-market-data-writer");
        let publisher_session_id = new_publisher_session_id("based");
        let mut apps = Vec::new();
        let http = crate::binance::depth_snapshot::http_client_for_venue(VENUE)?;
        for category in [Category::Spot, Category::Perp] {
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
                                    based::VENUE,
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
                markets,
                diff_books,
                fetcher: SnapshotFetcher::new(
                    http.clone(),
                    config.rest_url(category).to_string(),
                    VENUE,
                    category == Category::Perp,
                    config.snapshot_limit,
                    snapshot_sender,
                ),
                snapshot_results: Some(snapshot_results),
                min_event_timestamp_ns,
                subscription_request_id: 0,
                reported_unknown_fields: HashSet::new(),
                depth_frames: 0,
                trade_frames: 0,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
            });
        }
        if apps.is_empty() {
            bail!("the recorded instruments list no Based market");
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
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut last_message = Instant::now();
        let mut heartbeat = skip_interval(HEARTBEAT_PERIOD);
        let mut rotate_tick = skip_interval(Duration::from_secs(1));
        let mut book_tick = skip_interval(diff_book::TICK);
        let mut snapshot_results = self
            .snapshot_results
            .take()
            .context("Based snapshot results already taken")?;
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        let ws_label = format!("{VENUE} {}", self.category.as_str());
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!(
                            "Based {} websocket silent for {:?}",
                            self.category.as_str(),
                            last_message.elapsed()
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
                        .with_context(|| format!("failed to send Based {} ping", self.category.as_str()))?;
                }
                message = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(&mut ws, &receive_clock, message, &ws_label, |text, ts| {
                        self.handle_text(text, ts)
                    })
                    .await?;
                }
            }
            self.flush_live()?;
        }

        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.base_ws_url(self.category) != self.base_ws_url
            || new_config.book_stream != self.book_stream
            || new_config.depth_levels != self.depth_levels
            || new_config.depth_interval != self.depth_interval
        {
            eprintln!(
                "Based websocket or depth settings changed; restart required to apply connection settings"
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
        for market in new_markets {
            self.subscribe_market(ws, &market).await?;
            self.add_market(&new_config, market.clone())?;
            eprintln!(
                "hot-added Based {} market {}",
                self.category.as_str(),
                market.symbol
            );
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
        .with_context(|| format!("failed to subscribe Based {}", market.symbol))?;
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
                        based::VENUE,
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
            symbol,
        )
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

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let frame: WsIncoming<'_> = serde_json::from_str(text)
            .with_context(|| format!("bad Based websocket message {text}"))?;
        if let Some(error) = frame.error {
            bail!("Based websocket error: {error}");
        }
        if let Some(code) = frame.code {
            bail!("Based websocket error (code={code}): {text}");
        }
        let (Some(stream), Some(data)) = (frame.stream, frame.data) else {
            // Control reply (e.g. `{"result":null,"id":1}` after hot-add SUBSCRIBE).
            if frame.id.is_some() {
                return Ok(());
            }
            bail!("unexpected Based websocket message {text}");
        };
        let Some((raw_symbol, channel)) = stream.split_once('@') else {
            return Ok(());
        };
        if channel.len() >= 5 && channel[..5].eq_ignore_ascii_case("depth") {
            let result = self.handle_depth(raw_symbol, data.get(), received_timestamp_ns);
            self.depth_frames += 1;
            if self.depth_frames == 1 || self.depth_frames.is_multiple_of(HIGH_RATE_AUDIT_EVERY) {
                self.warn_unknown_fields("depth", data, DEPTH_FIELDS);
            }
            result
        } else if channel.len() >= 5 && channel[..5].eq_ignore_ascii_case("trade") {
            let result = self.handle_trade(data.get(), received_timestamp_ns);
            self.trade_frames += 1;
            if self.trade_frames == 1 || self.trade_frames.is_multiple_of(HIGH_RATE_AUDIT_EVERY) {
                self.warn_unknown_fields("trade", data, TRADE_FIELDS);
            }
            result
        } else {
            Ok(())
        }
    }

    fn warn_unknown_fields(&mut self, stream: &str, data: &RawValue, known: &[&str]) {
        for name in unknown_fields(data, known) {
            if self
                .reported_unknown_fields
                .insert(format!("{}/{stream}/{name}", self.category.as_str()))
            {
                eprintln!(
                    "Based {} {stream} stream sent unknown field {name}",
                    self.category.as_str()
                );
            }
        }
    }

    fn handle_depth(
        &mut self,
        raw_symbol: &str,
        data: &str,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        if raw_symbol.is_empty() {
            bail!("Based stream missing symbol");
        }
        let symbol = normalize_symbol(raw_symbol);
        let data: WsDepth<'_> =
            serde_json::from_str(data).context("failed to decode Based depth message")?;
        if self.book_stream == BookStream::Diff {
            return self.handle_depth_diff(symbol, data, received_timestamp_ns);
        }
        let timestamp_ns = data
            .transaction_time_ms
            .or(data.event_time_ms)
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?
            .unwrap_or(received_timestamp_ns);
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        market.append_event(BasedEvent {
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
            payload: BasedPayload::Snapshot {
                bids: levels_from_ws(data.bids, "depth bid")?,
                asks: levels_from_ws(data.asks, "depth ask")?,
            },
        })
    }

    fn handle_trade(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let trade: WsTrade<'_> =
            serde_json::from_str(data).context("failed to decode Based trade message")?;
        let symbol = normalize_symbol(&trade.symbol);
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.trade_time_ms)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        market.append_event(BasedEvent {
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
            payload: BasedPayload::Trade {
                side: side_from_buyer_is_maker(trade.buyer_is_maker),
                price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                size: parse_decimal_f64(VENUE, &trade.quantity, "trade quantity")?,
                trade_id: trade.trade_id.to_string(),
                extra: BasedTradeExtra {
                    buyer_is_maker: trade.buyer_is_maker,
                    trade_type: trade.trade_type.map(|t| t.0.into_owned()),
                },
            },
        })
    }
}

struct MarketRuntime {
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn append_event(&mut self, event: BasedEvent) -> Result<()> {
        let sequence_number = self.publish(&event);
        self.archive(event, sequence_number)
    }

    fn append_minute_image(&mut self, event: BasedEvent, live_received_ns: i64) -> Result<()> {
        let updates = event.payload.live_updates(ArchivedTradeSide::Aggressor);
        let sequence_number = self.live.add(
            live_received_ns,
            live_received_ns,
            event.source_sequence,
            updates,
        );
        self.archive(event, sequence_number)
    }

    fn publish(&mut self, event: &BasedEvent) -> i64 {
        let updates = event.payload.live_updates_for(
            ArchivedTradeSide::Aggressor,
            self.live.instrument_id(),
            event.received_timestamp_ns,
            crate::replay::venue_time(event.timestamp_ns, event.received_timestamp_ns),
        );
        self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
        )
    }

    fn archive(&mut self, event: BasedEvent, sequence_number: i64) -> Result<()> {
        let timestamp_ns = event.received_timestamp_ns;
        self.writer
            .hold_with(timestamp_ns, move || event.to_avro(sequence_number));
        Ok(())
    }
}

#[derive(Clone)]
struct BasedEvent {
    timestamp_ns: i64,
    event_timestamp_ns: Option<i64>,
    received_timestamp_ns: i64,
    category: Category,
    symbol: String,
    source_sequence: Option<i64>,
    first_update_id: Option<i64>,
    previous_final_update_id: Option<i64>,
    payload: BasedPayload,
}

impl BasedEvent {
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
            ("payload".to_string(), payload),
        ])
    }
}

type BasedPayload = LevelPayload<BasedTradeExtra>;

#[derive(Clone)]
struct BasedTradeExtra {
    buyer_is_maker: bool,
    trade_type: Option<String>,
}

impl TradeExtra for BasedTradeExtra {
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
        ]
    }

    fn is_book_trade(&self) -> bool {
        is_book_trade_type(self.trade_type.as_deref())
    }
}

#[derive(Deserialize)]
struct WsIncoming<'a> {
    #[serde(default)]
    stream: Option<String>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
    #[serde(borrow, default)]
    error: Option<&'a RawValue>,
    #[serde(borrow, default)]
    code: Option<&'a RawValue>,
    #[serde(borrow, default)]
    id: Option<&'a RawValue>,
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
}

#[derive(Deserialize)]
struct WsTrade<'a> {
    #[serde(rename = "s", borrow)]
    symbol: WsStr<'a>,
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
    #[serde(rename = "t")]
    trade_id: i64,
    #[serde(rename = "p", borrow)]
    price: WsStr<'a>,
    #[serde(rename = "q", borrow)]
    quantity: WsStr<'a>,
    #[serde(rename = "T")]
    trade_time_ms: i64,
    #[serde(rename = "m")]
    buyer_is_maker: bool,
    #[serde(rename = "X", default, borrow)]
    trade_type: Option<WsStr<'a>>,
}

fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "based-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.category.as_str()).join("events"),
            market_dir: market.symbol.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "based".to_string()),
                ("category".to_string(), market.category.as_str().to_string()),
                ("symbol".to_string(), market.symbol.clone()),
                (
                    "instrument".to_string(),
                    format!("{}.{}", based::VENUE, market.instrument_symbol),
                ),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Based",
        },
    )
}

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
    }

    serde_json::Deserializer::from_str(data.get())
        .deserialize_map(UnknownKeys(known))
        .unwrap_or_default()
}
