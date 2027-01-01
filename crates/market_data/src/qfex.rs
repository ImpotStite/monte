//! QFEX public WebSocket market data recorder.
//!
//! Connects to `wss://mds.qfex.com` and subscribes to:
//! - `level2`: 500 ms pulsed full 20-level order-book snapshots (displayed
//!   liquidity only; private resting orders are omitted by QFEX).
//! - `trade`: real-time individual public trades (aggressor `side`, `price`,
//!   `size`, `trade_id`, `execution_type`).
//!
//! All frames on one connection share a single monotonic `sequence` counter.
//! Each frame is archived as an Avro row under `qfex/events/<SYMBOL>/` and
//! published on NATS via `LiveBatcher` using the shared `LevelPayload`
//! normalizer so live updates match replay byte for byte.

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload, TradeExtra, is_print};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, WsLevel, WsStr, env_var_any, initial_lookback_env,
    market_data_root_env, now_timestamp_ns, optional_long_value, optional_string_value,
    parse_buy_sell_side, parse_decimal_f64, parse_segment_duration_env, rest_client,
    run_seconds_env,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use chrono::DateTime;
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_venues::qfex;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

const VENUE: &str = "QFEX";
const QFEX_DATA_DIR_NAME: &str = "qfex";
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/qfex_market_event.avsc"))
            .context("failed to parse QFEX Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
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
    market_dir: String,
    definition_json: String,
}

impl Config {
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(QFEX_DATA_DIR_NAME);
        let ws_url = env_var_any(&["QFEX_WS_URL", "QFEX_MDS_WS_URL"])
            .unwrap_or_else(|| qfex::DEFAULT_MDS_WS_URL.to_string());
        let rest_url = env_var_any(&["QFEX_REST_URL", "QFEX_API_URL"])
            .unwrap_or_else(|| qfex::DEFAULT_REST_URL.to_string());
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let initial_lookback = initial_lookback_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RecordedSymbol {
            symbol: String,
        }
        let symbols: Vec<String> = load_recorded::<RecordedSymbol>()?
            .into_iter()
            .map(|entry| entry.symbol)
            .collect();
        ensure!(
            !symbols.is_empty(),
            "QFEX recorded instruments must contain at least one symbol"
        );
        let http = rest_client("QFEX")?;
        let definitions = qfex::resolve_markets(&http, &rest_url, &symbols)
            .await
            .map_err(|err| anyhow!(err))?;
        let markets = definitions
            .into_iter()
            .map(|def| {
                let definition_json = serde_json::to_string(&def)
                    .context("failed to serialize QFEX MarketDefinition")?;
                Ok(MarketConfig {
                    venue_symbol: def.venue_symbol.clone(),
                    instrument_symbol: def.symbol().to_owned(),
                    market_dir: def.market_dir(),
                    definition_json,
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct QfexTradeExtra {
    execution_type: Option<String>,
}

impl TradeExtra for QfexTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![(
            "executionType".to_string(),
            optional_string_value(self.execution_type),
        )]
    }
}

type QfexPayload = LevelPayload<QfexTradeExtra>;

/// Lightweight borrowed header parsed first so control frames never fail
/// deserialization on data-only fields.
#[derive(Deserialize)]
struct WsHeader<'a> {
    #[serde(default, borrow)]
    r#type: Option<WsStr<'a>>,
    #[serde(default)]
    sequence: Option<u64>,
    #[serde(default)]
    err: Option<serde_json::Value>,
    #[serde(default)]
    error: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct WsLevel2Frame<'a> {
    #[serde(default, borrow)]
    symbol: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    time: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    bid: Option<Vec<WsLevel<'a>>>,
    #[serde(default, borrow)]
    ask: Option<Vec<WsLevel<'a>>>,
}

#[derive(Deserialize)]
struct WsTradeFrame<'a> {
    #[serde(default, borrow)]
    symbol: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    time: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    trade_id: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    price: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    size: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    side: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    execution_type: Option<WsStr<'a>>,
}

fn parse_rfc3339_ns(raw: &str, field: &str) -> Result<i64> {
    let dt = DateTime::parse_from_rfc3339(raw.trim())
        .with_context(|| format!("invalid QFEX {field} timestamp {raw:?}"))?;
    dt.timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("QFEX {field} timestamp {raw:?} out of i64 nanosecond range"))
}

fn parse_levels(raw: &[WsLevel<'_>], field: &str) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for pair in raw {
        let Some(price_str) = pair.price.as_ref() else {
            bail!("QFEX {field} level missing price");
        };
        let Some(size_str) = pair.size.as_ref() else {
            bail!("QFEX {field} level missing size");
        };
        let price = parse_decimal_f64(VENUE, price_str.0.as_ref(), field)?;
        let size = parse_decimal_f64(VENUE, size_str.0.as_ref(), field)?;
        ensure!(
            price >= 0.0 && size >= 0.0,
            "QFEX {field} negative price/size: price={price} size={size}"
        );
        if price > 0.0 && size > 0.0 {
            levels.push(Level { price, size });
        }
    }
    Ok(levels)
}

fn encode_avro_event(
    sequence_number: i64,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    symbol: &str,
    payload: QfexPayload,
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
        ("payload".to_string(), payload.to_avro()),
    ])
}

struct MarketRuntime {
    config: MarketConfig,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    let writer = RotatingAvroWriter::new(RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join("events"),
        market_dir: market.market_dir.clone(),
        metadata: vec![
            ("exchange".to_string(), "QFEX".to_string()),
            ("stream".to_string(), "events".to_string()),
            ("symbol".to_string(), market.instrument_symbol.clone()),
            ("venue_symbol".to_string(), market.venue_symbol.clone()),
            (
                "market_definition".to_string(),
                market.definition_json.clone(),
            ),
        ],
        recording_start_ns,
        segment_duration,
        label: "QFEX",
    });
    BackgroundAvroWriter::spawn(
        "QFEX",
        format!("qfex-avro-{}", market.instrument_symbol),
        writer,
    )
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    last_source_sequence: Option<u64>,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("qfex-market-data-writer");
        let publisher_session_id = new_publisher_session_id("qfex");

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
            min_event_timestamp_ns,
            publisher,
            publisher_session_id,
            last_source_sequence: None,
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
        Ok(MarketRuntime {
            config: market.clone(),
            live: LiveBatcher::new(
                publisher.clone(),
                LiveEnvelopeHeader::for_market(
                    "QFEX",
                    &market.instrument_symbol,
                    Some("perp"),
                    publisher_session_id,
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

        let initial_symbols: Vec<String> = self
            .config
            .markets
            .iter()
            .map(|m| m.venue_symbol.clone())
            .collect();
        Self::subscribe_symbols(&mut ws, &initial_symbols).await?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut heartbeat = skip_interval(HEARTBEAT_INTERVAL);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!(
                            "QFEX websocket silent for {}s",
                            DEFAULT_SILENCE_LIMIT.as_secs()
                        );
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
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
                        .context("failed to send QFEX websocket ping")?;
                }
                next = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(&mut ws, &receive_clock, next, "QFEX", |text, received_ns| {
                        self.handle_text(text, received_ns)
                    })
                    .await?;
                    self.flush_live()?;
                }
            }
        }
        Ok(())
    }

    async fn subscribe_symbols<S>(ws: &mut S, symbols: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if symbols.is_empty() {
            return Ok(());
        }
        let payload = json!({
            "type": "subscribe",
            "channels": ["level2", "trade"],
            "symbols": symbols,
        });
        ws.send(Message::Text(payload.to_string().into()))
            .await
            .context("failed to subscribe to QFEX level2 and trade channels")?;
        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.config.ws_url {
            eprintln!(
                "QFEX ws_url changed ({} -> {}); restart recorder to apply",
                self.config.ws_url, new_config.ws_url
            );
            return Ok(());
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
                "hot-added QFEX market {} ({})",
                market.instrument_symbol, market.venue_symbol
            );
            added.push(market.venue_symbol.clone());
            self.markets.insert(market.venue_symbol.clone(), runtime);
        }
        self.config = new_config;
        if !added.is_empty() {
            Self::subscribe_symbols(ws, &added).await?;
        }
        Ok(())
    }

    fn handle_text(&mut self, text: &str, received_ns: i64) -> Result<()> {
        let header: WsHeader<'_> =
            serde_json::from_str(text).with_context(|| format!("bad QFEX frame: {text}"))?;

        if let Some(err) = header.err.or(header.error) {
            bail!("QFEX MDS error frame: {err}");
        }

        if let Some(seq) = header.sequence {
            if let Some(prev) = self.last_source_sequence {
                if seq <= prev {
                    eprintln!("QFEX MDS duplicate/out-of-order sequence: last={prev}, got={seq}");
                } else if seq > prev.saturating_add(1) {
                    eprintln!(
                        "QFEX MDS sequence gap: expected {}, got {} (missed {} frames); \
                         next 500ms level2 snapshot will refresh every book",
                        prev.saturating_add(1),
                        seq,
                        seq - prev - 1
                    );
                }
            }
            self.last_source_sequence =
                Some(self.last_source_sequence.map_or(seq, |prev| prev.max(seq)));
        }

        let Some(kind) = header.r#type.as_ref().map(|s| s.0.as_ref()) else {
            return Ok(());
        };
        let source_sequence = header.sequence.and_then(|s| i64::try_from(s).ok());
        match kind {
            "level2" => self.handle_level2(text, source_sequence, received_ns),
            "trade" => self.handle_trade(text, source_sequence, received_ns),
            "error" => bail!("QFEX MDS error frame: {text}"),
            "subscribed" | "unsubscribed" | "pong" | "heartbeat" | "refdata" => Ok(()),
            other => {
                eprintln!("QFEX MDS ignoring unexpected frame type {other:?}");
                Ok(())
            }
        }
    }

    fn handle_level2(
        &mut self,
        text: &str,
        source_sequence: Option<i64>,
        received_ns: i64,
    ) -> Result<()> {
        let frame: WsLevel2Frame<'_> =
            serde_json::from_str(text).with_context(|| format!("bad QFEX level2 frame: {text}"))?;
        let Some(symbol) = frame.symbol.as_ref().map(|s| s.0.as_ref()) else {
            return Ok(());
        };
        let Some(market) = self.markets.get_mut(symbol) else {
            return Ok(());
        };
        let timestamp_ns = match frame.time.as_ref() {
            Some(raw) => parse_rfc3339_ns(raw.0.as_ref(), "level2.time")?,
            None => received_ns,
        };
        let bids = parse_levels(frame.bid.as_deref().unwrap_or(&[]), "level2.bid")?;
        let asks = parse_levels(frame.ask.as_deref().unwrap_or(&[]), "level2.ask")?;
        let payload = QfexPayload::Snapshot { bids, asks };
        record_event(market, source_sequence, timestamp_ns, received_ns, payload)
    }

    fn handle_trade(
        &mut self,
        text: &str,
        source_sequence: Option<i64>,
        received_ns: i64,
    ) -> Result<()> {
        let frame: WsTradeFrame<'_> =
            serde_json::from_str(text).with_context(|| format!("bad QFEX trade frame: {text}"))?;
        let Some(symbol) = frame.symbol.as_ref().map(|s| s.0.as_ref()) else {
            return Ok(());
        };
        let Some(market) = self.markets.get_mut(symbol) else {
            return Ok(());
        };
        let timestamp_ns = match frame.time.as_ref() {
            Some(raw) => parse_rfc3339_ns(raw.0.as_ref(), "trade.time")?,
            None => received_ns,
        };
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        let (Some(price_raw), Some(size_raw), Some(side_raw)) = (
            frame.price.as_ref(),
            frame.size.as_ref(),
            frame.side.as_ref(),
        ) else {
            eprintln!("QFEX MDS malformed trade frame missing price/size/side: {text}");
            return Ok(());
        };
        let price = parse_decimal_f64(VENUE, price_raw.0.as_ref(), "trade.price")?;
        let size = parse_decimal_f64(VENUE, size_raw.0.as_ref(), "trade.size")?;
        if !is_print(price, size) {
            return Ok(());
        }
        let side = parse_buy_sell_side(VENUE, side_raw.0.as_ref())?;
        let trade_id = frame.trade_id.map(|s| s.0.into_owned()).unwrap_or_default();
        let payload = QfexPayload::Trade {
            side,
            price,
            size,
            trade_id,
            extra: QfexTradeExtra {
                execution_type: frame.execution_type.map(|s| s.0.into_owned()),
            },
        };
        record_event(market, source_sequence, timestamp_ns, received_ns, payload)
    }

    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_each(
            self.markets
                .values_mut()
                .map(|m| (&mut m.live, &mut m.writer)),
        )
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        recorder_output::close_expired(self.markets.values_mut().map(|m| &mut m.writer), now_ns)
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
        if let Some(err) = first_error {
            return Err(err);
        }
        Ok(())
    }
}

fn record_event(
    market: &mut MarketRuntime,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    received_ns: i64,
    payload: QfexPayload,
) -> Result<()> {
    let updates = payload.live_updates_for(
        ArchivedTradeSide::Aggressor,
        market.live.instrument_id(),
        received_ns,
        crate::replay::venue_time(timestamp_ns, received_ns),
    );
    let venue_symbol = market.config.venue_symbol.clone();
    let sequence_number = market
        .live
        .add(timestamp_ns, received_ns, source_sequence, updates);
    market.writer.hold_with(received_ns, move || {
        encode_avro_event(
            sequence_number,
            source_sequence,
            timestamp_ns,
            received_ns,
            &venue_symbol,
            payload,
        )
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::HistoricalMarketDataReader;
    use monte_core::{InstrumentId, Side};
    use monte_engine::{MarketDataUpdatePayload, SourceExchange};

    #[test]
    fn parses_rfc3339_nanoseconds_and_levels() {
        let ns = parse_rfc3339_ns("2026-12-12T06:37:50.299043046Z", "time").unwrap();
        assert_eq!(ns, 1_797_057_470_299_043_046);

        let raw: Vec<WsLevel<'_>> =
            serde_json::from_str(r#"[["127.95","3.907"],["127.94","0"]]"#).unwrap();
        let levels = parse_levels(&raw, "bid").unwrap();
        assert_eq!(
            levels,
            vec![Level {
                price: 127.95,
                size: 3.907
            }]
        );

        let neg: Vec<WsLevel<'_>> = serde_json::from_str(r#"[["127.95","-1"]]"#).unwrap();
        assert!(parse_levels(&neg, "bid").is_err());
    }

    #[test]
    fn records_and_replays_level2_and_trade() {
        let dir =
            std::env::temp_dir().join(format!("monte-qfex-recorder-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (nats_url, payloads) = crate::test_env::capturing_nats();
        let vars = [
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ];
        crate::test_env::with_env(&vars, || {
            let data_dir = dir.join("qfex");
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/qfex_market_event.avsc")).unwrap(),
            ));
            let def = qfex::MarketDefinition {
                schema_version: qfex::DEFINITION_SCHEMA_VERSION,
                instrument: "QFEX.NVDAUSDP".to_string(),
                venue_symbol: "NVDA-USD".to_string(),
                clob_pair_id: Some("3".to_string()),
                base: "NVDA".to_string(),
                quote: "USD".to_string(),
                margin_asset: Some("USDC".to_string()),
                product_category: Some("EQUITY".to_string()),
                price_tick: "0.01".to_string(),
                quantity_step: "0.001".to_string(),
                min_quantity: Some("0.1".to_string()),
                max_quantity: Some("10000000".to_string()),
                default_max_leverage: Some(20),
            };
            let market = MarketConfig {
                venue_symbol: def.venue_symbol.clone(),
                instrument_symbol: def.symbol().to_owned(),
                market_dir: def.market_dir(),
                definition_json: serde_json::to_string(&def).unwrap(),
            };
            let config = Config {
                data_dir: data_dir.clone(),
                ws_url: "wss://example.invalid".to_string(),
                run_seconds: None,
                segment_duration: Some(Duration::from_secs(900)),
                initial_lookback: Duration::from_secs(3600 * 24 * 365 * 10),
                avro_codec: AvroCodecChoice::Null,
                markets: vec![market],
            };
            let mut app = App::from_config(config, schema).unwrap();

            let l2_frame = r#"{"sequence":1,"type":"level2","time":"2026-12-12T06:37:50.299043046Z","symbol":"NVDA-USD","bid":[["127.95","3.907"],["127.94","10.0"]],"ask":[["127.96","52.137"]]}"#;
            let trade_frame = r#"{"sequence":2,"type":"trade","trade_id":"1e005bc5-8abf-5113-b95f-903090975ee2","time":"2026-12-12T06:37:50.455053450Z","symbol":"NVDA-USD","size":"1.5","price":"127.96","side":"BUY","execution_type":"NEW"}"#;

            let base_ns = now_timestamp_ns().unwrap() + 1_000_000;
            let t1 = base_ns;
            let t2 = base_ns + 130_000_000;
            app.handle_text(l2_frame, t1).unwrap();
            app.flush_live().unwrap();
            app.handle_text(trade_frame, t2).unwrap();
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let instrument = InstrumentId::from("QFEX.NVDAUSDP");
            let reader = HistoricalMarketDataReader::new(Some(dir.clone())).unwrap();
            let packets = reader
                .load_packets(&instrument, (t1 - 1) as u64, (t2 + 1) as u64)
                .unwrap();
            assert_eq!(packets.len(), 2);

            let snap_update = &packets[0].updates()[0];
            assert_eq!(snap_update.header.source_exchange, SourceExchange::Qfex);
            assert_eq!(
                snap_update.header.venue_timestamp_ns,
                Some(1_797_057_470_299_043_046)
            );
            match &snap_update.payload {
                MarketDataUpdatePayload::Snapshot(snap) => {
                    let monte_engine::SnapshotUpdate::BookSnapshot(book) = snap;
                    assert_eq!(book.bids.len(), 2);
                    assert_eq!(book.asks.len(), 1);
                    assert_eq!(book.bids[0].price, 127.95);
                    assert_eq!(book.asks[0].price, 127.96);
                }
                other => panic!("expected Snapshot, got {other:?}"),
            }

            let trade_update = &packets[1].updates()[0];
            assert_eq!(
                trade_update.header.venue_timestamp_ns,
                Some(1_797_057_470_455_053_450)
            );
            match &trade_update.payload {
                MarketDataUpdatePayload::PublicTrade(
                    monte_engine::PublicTradeUpdate::TradeUpdate(trade),
                ) => {
                    assert_eq!(trade.side, Side::Buy);
                    assert_eq!(trade.price, 127.96);
                    assert_eq!(trade.size, 1.5);
                }
                other => panic!("expected PublicTrade, got {other:?}"),
            }
            crate::test_env::assert_live_matches_archive(&payloads, &dir, "QFEX.NVDAUSDP");
        });
        let _ = std::fs::remove_dir_all(&dir);
    }
}
