//! Kalshi WebSocket market data recorder for both Event (`trade-api/ws/v2`)
//! and Perp/Margin (`trade-api/ws/v2/margin`) categories.
//!
//! Runs one WebSocket connection per category (`KALSHI_CATEGORY=event` or
//! `KALSHI_CATEGORY=perp`, one systemd unit each). Subscribes to
//! `orderbook_delta` and `trade` for the recorded tickers in that category.
//!
//! - **Event markets (`KALSHI.<TICKER>`):** single YES book where `yes_dollars_fp`
//!   maps to bids and `no_dollars_fp` maps to YES asks at `$1.0000 - no_price`.
//! - **Perp/margin markets (`KALSHI.PERP.<TICKER>`):** standard `bids` / `asks`
//!   book in fixed-point dollars per contract.
//! - **Signed deltas & fixed-point `LocalBook`:** Kalshi sends signed `delta_fp`
//!   / `delta` updates; the recorder maintains an exact fixed-point book (`1e-4`
//!   dollar ticks, `1e-2` contract lots) and archives/publishes absolute
//!   post-delta level sizes through the shared `LevelPayload` normalizer so
//!   live updates match replay byte for byte.
//! - **Sequence gaps & 1-minute snapshots:** detects `seq` gaps per subscription
//!   `sid`, emits empty-snapshot unseed markers, and requests `get_snapshot`;
//!   writes a 1-minute UTC book image for every seeded market.

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::binance::FastGapLog as GapLog;
use crate::events::{BookLost, LostReason};
use crate::level_events::{
    ArchivedTradeSide, Level, LevelChange, LevelPayload, TradeExtra, is_print,
};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, env_var_any, initial_lookback_env, market_data_root_env,
    now_timestamp_ns, optional_long_value, parse_segment_duration_env, run_seconds_env,
};
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, ReceiveClock, RecorderWebSocket, connect_websocket, drain_ready_frames,
    skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::Side;
use monte_venues::kalshi::rest::now_unix_ms;
use monte_venues::kalshi::signing::{
    HEADER_ACCESS_KEY, HEADER_ACCESS_SIGNATURE, HEADER_ACCESS_TIMESTAMP, KalshiCredentials,
    KalshiSigner,
};
use monte_venues::kalshi::units::{
    PRICE_SCALE, lots_to_contracts, parse_price_ticks, parse_qty_lots, parse_signed_qty_lots,
    ticks_to_dollars,
};
use monte_venues::kalshi::{
    KalshiCategory, KalshiEnvironment, KalshiRestClient, VENUE, validate_ticker,
};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

const KALSHI_DATA_DIR_NAME: &str = "kalshi";
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
const MINUTE_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(60);
const RESYNC_TIMEOUT: Duration = Duration::from_secs(15);
/// Old deltas ignored in a row before concluding that `seq` moved backwards.
const MAX_REPEATED_DELTAS: u32 = 10;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/kalshi_market_event.avsc"))
            .context("failed to parse Kalshi Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

#[derive(Clone, Debug)]
struct Config {
    category: KalshiCategory,
    data_dir: PathBuf,
    ws_url: String,
    credentials: KalshiCredentials,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

#[derive(Clone, Debug)]
struct MarketConfig {
    ticker: String,
    instrument_symbol: String,
    market_dir: String,
    contract_size: f64,
    definition_json: String,
}

impl Config {
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let category_raw = env_var_any(&["KALSHI_CATEGORY"]).unwrap_or_else(|| "event".to_owned());
        let category = KalshiCategory::parse(&category_raw).map_err(|e| anyhow!(e))?;
        let env_raw =
            env_var_any(&["KALSHI_ENV", "KALSHI_ENVIRONMENT"]).unwrap_or_else(|| "prod".to_owned());
        let environment = match env_raw.trim().to_ascii_lowercase().as_str() {
            "prod" | "production" | "mainnet" => KalshiEnvironment::Prod,
            "demo" | "sandbox" | "testnet" => KalshiEnvironment::Demo,
            other => bail!("invalid KALSHI_ENV {other:?} (expected \"prod\" or \"demo\")"),
        };

        let data_dir = market_data_root_env()
            .join(KALSHI_DATA_DIR_NAME)
            .join(category.as_str());
        let ws_url = env_var_any(&["KALSHI_WS_URL"])
            .unwrap_or_else(|| environment.default_market_ws_url(category).to_owned());
        let rest_url = env_var_any(&["KALSHI_REST_URL"])
            .unwrap_or_else(|| environment.default_rest_url().to_owned());
        let credentials = load_credentials_from_env()?;
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let initial_lookback = initial_lookback_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RecordedTicker {
            category: String,
            ticker: String,
            #[serde(default)]
            #[allow(dead_code)]
            comment: Option<String>,
        }
        let entries = load_recorded::<RecordedTicker>()?;
        let mut tickers = Vec::new();
        for entry in entries {
            let entry_cat = KalshiCategory::parse(&entry.category).map_err(|e| anyhow!(e))?;
            if entry_cat != category {
                continue;
            }
            let valid = validate_ticker(&entry.ticker).map_err(|e| anyhow!(e))?;
            if !tickers
                .iter()
                .any(|t: &String| t.eq_ignore_ascii_case(valid))
            {
                tickers.push(valid.to_owned());
            }
        }
        ensure!(
            !tickers.is_empty(),
            "Kalshi recorded instruments must contain at least one ticker for category {category}"
        );

        let rest = KalshiRestClient::new(&rest_url, None).map_err(|e| anyhow!(e))?;
        let mut markets = Vec::with_capacity(tickers.len());
        let mut seen_symbols = HashSet::with_capacity(tickers.len());
        let mut seen_dirs = HashSet::with_capacity(tickers.len());
        for ticker in &tickers {
            let info = rest
                .fetch_market(category, ticker)
                .await
                .map_err(|e| anyhow!(e))?;
            let symbol = info
                .definition
                .instrument
                .strip_prefix("KALSHI.")
                .ok_or_else(|| anyhow!("unexpected instrument {}", info.definition.instrument))?
                .to_owned();
            let definition_json = serde_json::to_string(&info.definition)
                .context("failed to serialize Kalshi MarketDefinition")?;
            let market_dir = symbol.strip_prefix("PERP.").unwrap_or(&symbol).to_owned();
            ensure!(
                seen_symbols.insert(symbol.clone()),
                "duplicate Kalshi instrument symbol KALSHI.{symbol} (ticker {ticker})"
            );
            ensure!(
                seen_dirs.insert(market_dir.clone()),
                "duplicate Kalshi market_dir {market_dir:?} (ticker {ticker})"
            );
            markets.push(MarketConfig {
                ticker: info.definition.ticker,
                instrument_symbol: symbol,
                market_dir,
                contract_size: info.rules.contract_size,
                definition_json,
            });
        }

        Ok(Self {
            category,
            data_dir,
            ws_url,
            credentials,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            markets,
        })
    }
}

fn load_credentials_from_env() -> Result<KalshiCredentials> {
    let api_key_id = env_var_any(&["KALSHI_API_KEY_ID", "KALSHI_API_KEY"])
        .ok_or_else(|| anyhow!("KALSHI_API_KEY_ID is required for Kalshi WebSocket auth"))?;
    let private_key_pem = if let Some(pem) =
        env_var_any(&["KALSHI_PRIVATE_KEY_PEM", "KALSHI_PRIVATE_KEY"])
    {
        pem
    } else if let Some(path) = env_var_any(&["KALSHI_PRIVATE_KEY_PATH"]) {
        std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read KALSHI_PRIVATE_KEY_PATH {path}"))?
    } else {
        bail!("set KALSHI_PRIVATE_KEY_PEM or KALSHI_PRIVATE_KEY_PATH for Kalshi WebSocket auth");
    };
    Ok(KalshiCredentials {
        api_key_id,
        private_key_pem,
    })
}

/// Exact fixed-point order book for one Kalshi market (`1e-4` dollar ticks,
/// `1e-2` contract lots).
#[derive(Clone, Debug, Default)]
pub struct KalshiLocalBook {
    pub bids: BTreeMap<i64, i64>,
    pub asks: BTreeMap<i64, i64>,
    pub seeded: bool,
    pub last_real_rx_ns: Option<i64>,
}

impl KalshiLocalBook {
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.seeded = false;
        self.last_real_rx_ns = None;
    }

    pub fn apply_snapshot_levels(
        &mut self,
        bids: Vec<(i64, i64)>,
        asks: Vec<(i64, i64)>,
        rx_ns: i64,
    ) {
        self.bids.clear();
        self.asks.clear();
        for (p, q) in bids {
            if q > 0 {
                self.bids.insert(p, q);
            }
        }
        for (p, q) in asks {
            if q > 0 {
                self.asks.insert(p, q);
            }
        }
        self.seeded = true;
        self.last_real_rx_ns = Some(rx_ns);
    }

    /// Apply a signed contract delta to `(side, price_ticks)`.
    /// Returns `Ok(None)` for a zero-lot no-op, `Ok(Some(change))` for a valid
    /// post-delta level (`size = 0.0` when removed), or `Err(())` if applying
    /// the delta would produce a negative level (indicating local book drift).
    pub(crate) fn apply_delta(
        &mut self,
        side: Side,
        price_ticks: i64,
        delta_lots: i64,
        rx_ns: i64,
    ) -> std::result::Result<Option<LevelChange>, ()> {
        if delta_lots == 0 {
            return Ok(None);
        }
        let map = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let next = map.get(&price_ticks).copied().unwrap_or(0) + delta_lots;
        if next < 0 {
            return Err(());
        }
        let final_lots = if next == 0 {
            map.remove(&price_ticks);
            0_u64
        } else {
            map.insert(price_ticks, next);
            next as u64
        };
        self.last_real_rx_ns = Some(rx_ns);
        Ok(Some(LevelChange {
            side,
            price: ticks_to_dollars(price_ticks),
            size: lots_to_contracts(final_lots),
        }))
    }

    /// Export sorted snapshot levels: bids descending, asks ascending.
    pub(crate) fn snapshot_levels(&self) -> (Vec<Level>, Vec<Level>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .map(|(&p, &q)| Level {
                price: ticks_to_dollars(p),
                size: lots_to_contracts(q as u64),
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .map(|(&p, &q)| Level {
                price: ticks_to_dollars(p),
                size: lots_to_contracts(q as u64),
            })
            .collect();
        (bids, asks)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct KalshiTradeExtra {
    is_block_trade: Option<bool>,
}

impl TradeExtra for KalshiTradeExtra {
    fn live_public_trade(
        &self,
        trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        (self.is_block_trade == Some(true))
            .then_some(monte_feed::PublicTradeUpdate::KalshiBlock(trade))
    }

    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![(
            "isBlockTrade".to_owned(),
            match self.is_block_trade {
                Some(b) => Value::Union(1, Box::new(Value::Boolean(b))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        )]
    }
}

// Stable codes in kalshi_market_event.avsc. Older archives lack this field.
pub(crate) const VENUE_SNAPSHOT: i64 = 1;
pub(crate) const MINUTE_SNAPSHOT: i64 = 2;
pub(crate) const GAP_SNAPSHOT: i64 = 3;

pub(crate) fn snapshot_update(
    book: monte_feed::BookSnapshot,
    kind: i64,
) -> monte_feed::MarketDataUpdate {
    use monte_feed::{GenericSourceEventType, MarketDataUpdate, SourceEventType};
    if kind == MINUTE_SNAPSHOT {
        return MarketDataUpdate::recorder_book_snapshot(book);
    }
    let empty_seed = kind == VENUE_SNAPSHOT && book.bids.is_empty() && book.asks.is_empty();
    let mut update = MarketDataUpdate::book_snapshot(book);
    if empty_seed {
        update.header.source_event_type =
            SourceEventType::Generic(GenericSourceEventType::EmptyBookSeed);
    }
    update
}

type KalshiPayload = LevelPayload<KalshiTradeExtra>;

#[derive(Clone)]
struct KalshiEventRow {
    source_sequence: Option<i64>,
    exchange_clock: Option<i64>,
    timestamp_ns: i64,
    event_timestamp_ns: Option<i64>,
    received_timestamp_ns: i64,
    ticker: String,
    symbol: String,
    payload: KalshiPayload,
}

impl KalshiEventRow {
    fn into_avro_value(self, sequence_number: i64, snapshot_kind: i64) -> Value {
        let event_type = self.payload.event_type();
        Value::Record(vec![
            ("eventType".to_owned(), event_type),
            ("sequenceNumber".to_owned(), Value::Long(sequence_number)),
            (
                "sourceSequence".to_owned(),
                optional_long_value(self.source_sequence),
            ),
            (
                "exchangeClock".to_owned(),
                optional_long_value(self.exchange_clock),
            ),
            ("timestampNs".to_owned(), Value::Long(self.timestamp_ns)),
            (
                "eventTimestampNs".to_owned(),
                optional_long_value(self.event_timestamp_ns),
            ),
            (
                "receivedTimestampNs".to_owned(),
                Value::Long(self.received_timestamp_ns),
            ),
            ("ticker".to_owned(), Value::String(self.ticker)),
            ("symbol".to_owned(), Value::String(self.symbol)),
            ("snapshotKind".to_owned(), Value::Long(snapshot_kind)),
            ("payload".to_owned(), self.payload.to_avro()),
        ])
    }
}

struct MarketRuntime {
    instrument: monte_core::InstrumentId,
    ticker: String,
    symbol: String,
    contract_size: f64,
    writer: BackgroundAvroWriter,
    book: KalshiLocalBook,
    /// The last `seq` whose change the book did not take. An older snapshot
    /// would seed a book without that change.
    missed_seq: Option<i64>,
    live: LiveBatcher,
    archive_seq: i64,
}

impl MarketRuntime {
    #[allow(clippy::too_many_arguments)]
    fn new(
        market: &MarketConfig,
        category: KalshiCategory,
        data_dir: &Path,
        schema: &'static Schema,
        codec: Codec,
        recording_start_ns: i64,
        segment_duration: Option<Duration>,
        publisher: &BestEffortNatsPublisher,
        publisher_session_id: &str,
    ) -> Result<Self> {
        let rotating = RotatingAvroWriter::new(RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.market_dir.clone(),
            metadata: vec![
                ("exchange".to_owned(), VENUE.to_owned()),
                ("stream".to_owned(), "events".to_owned()),
                ("category".to_owned(), category.as_str().to_owned()),
                ("ticker".to_owned(), market.ticker.clone()),
                ("symbol".to_owned(), market.instrument_symbol.clone()),
                (
                    "market_definition".to_owned(),
                    market.definition_json.clone(),
                ),
            ],
            recording_start_ns,
            segment_duration,
            label: "Kalshi",
        });
        let writer = BackgroundAvroWriter::spawn(
            "Kalshi",
            format!("kalshi-avro-{}", market.ticker),
            rotating,
        )?;
        let live = LiveBatcher::new(
            publisher.clone(),
            LiveEnvelopeHeader::for_market(
                VENUE,
                &market.instrument_symbol,
                Some(category.as_str()),
                publisher_session_id,
            ),
        );
        Ok(Self {
            instrument: monte_core::InstrumentId::from(format!(
                "KALSHI.{}",
                market.instrument_symbol
            )),
            ticker: market.ticker.clone(),
            symbol: market.instrument_symbol.clone(),
            contract_size: market.contract_size,
            writer,
            book: KalshiLocalBook::default(),
            missed_seq: None,
            live,
            archive_seq: 0,
        })
    }

    fn record_event(&mut self, row: KalshiEventRow) {
        let kind = if !matches!(row.payload, KalshiPayload::Snapshot { .. }) {
            0
        } else if self.book.seeded {
            VENUE_SNAPSHOT
        } else {
            GAP_SNAPSHOT
        };
        self.record_with_live_time(row.timestamp_ns, row.received_timestamp_ns, row, kind);
    }

    fn record_with_live_time(
        &mut self,
        event_ns: i64,
        live_rx_ns: i64,
        row: KalshiEventRow,
        kind: i64,
    ) {
        let mut updates = row.payload.live_updates_for(
            ArchivedTradeSide::Aggressor,
            &self.instrument,
            live_rx_ns,
            crate::replay::venue_time(event_ns, live_rx_ns),
        );
        if (self.contract_size - 1.0).abs() > 1e-12 {
            scale_live_updates(&mut updates, self.contract_size);
        }
        // The compact snapshot envelope has no origin field. Preserve the
        // distinction for minute images and valid empty venue seeds.
        if let [LiveMarketDataUpdate::BookSnapshot { bids, asks }] = updates.as_mut_slice()
            && (kind == MINUTE_SNAPSHOT
                || (kind == VENUE_SNAPSHOT && bids.is_empty() && asks.is_empty()))
        {
            let levels = |side: &mut Vec<crate::live_publish::LiveBookLevel>| {
                side.drain(..)
                    .map(|l| monte_feed::FeedBookLevel::aggregate(l.price, l.quantity))
                    .collect::<Vec<_>>()
            };
            let book = monte_feed::BookSnapshot::new(
                live_rx_ns as u64,
                self.instrument.clone(),
                levels(bids),
                levels(asks),
            );
            let mut update = snapshot_update(book, kind);
            crate::replay::mark_venue_time(
                std::slice::from_mut(&mut update),
                crate::replay::venue_time(event_ns, live_rx_ns),
            );
            updates[0] = LiveMarketDataUpdate::Update(Box::new(update));
        }
        self.live
            .add(event_ns, live_rx_ns, row.source_sequence, updates);
        let rx_ns = row.received_timestamp_ns;
        let seq = self.archive_seq;
        self.archive_seq += 1;
        self.writer
            .hold_with(rx_ns, move || row.into_avro_value(seq, kind));
    }

    fn record_minute_snapshot(&mut self, now_ns: i64) {
        // Publish a seed for late subscribers without refreshing a frozen book.
        // The archive still records the time the image was taken.
        let Some(last_rx) = self.book.last_real_rx_ns else {
            return;
        };
        let (bids, asks) = self.book.snapshot_levels();
        let row = KalshiEventRow {
            source_sequence: None,
            exchange_clock: None,
            timestamp_ns: now_ns,
            event_timestamp_ns: None,
            received_timestamp_ns: now_ns,
            ticker: self.ticker.clone(),
            symbol: self.symbol.clone(),
            payload: KalshiPayload::Snapshot { bids, asks },
        };
        self.record_with_live_time(last_rx, last_rx, row, MINUTE_SNAPSHOT);
    }

    fn flush(&mut self) -> Result<()> {
        self.live.flush();
        self.writer.release()?;
        Ok(())
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        self.writer.close_expired(now_ns)
    }

    fn close(&mut self) -> Result<()> {
        self.writer.close()
    }
}

fn scale_live_updates(updates: &mut [LiveMarketDataUpdate], contract_size: f64) {
    for u in updates {
        match u {
            LiveMarketDataUpdate::BookSnapshot { bids, asks } => {
                for l in bids.iter_mut().chain(asks.iter_mut()) {
                    l.price /= contract_size;
                    l.quantity *= contract_size;
                }
            }
            LiveMarketDataUpdate::BookDelta {
                price,
                qty_before,
                qty_after,
                ..
            } => {
                *price /= contract_size;
                if let Some(qb) = qty_before.as_mut() {
                    *qb *= contract_size;
                }
                *qty_after *= contract_size;
            }
            LiveMarketDataUpdate::Trade {
                price, quantity, ..
            }
            | LiveMarketDataUpdate::TimedTrade {
                price, quantity, ..
            } => {
                *price /= contract_size;
                *quantity *= contract_size;
            }
            LiveMarketDataUpdate::Update(update) => {
                if let monte_feed::MarketDataUpdatePayload::PublicTrade(trade) = &mut update.payload
                {
                    let trade = trade.trade_update_mut();
                    trade.price /= contract_size;
                    trade.size *= contract_size;
                }
            }
            LiveMarketDataUpdate::Status { .. }
            | LiveMarketDataUpdate::Scalar { .. }
            | LiveMarketDataUpdate::RowBoundary => {}
        }
    }
}

/// Single-pass typed Kalshi WebSocket envelope (borrowed `&str`, no DOM tree).
#[derive(Debug, Deserialize)]
struct WsEnvelope<'a> {
    #[serde(rename = "type")]
    msg_type: &'a str,
    #[serde(default)]
    sid: Option<u64>,
    #[serde(default)]
    seq: Option<i64>,
    #[serde(default)]
    sending_ts_ms: Option<i64>,
    #[serde(default)]
    msg: Option<&'a serde_json::value::RawValue>,
}

#[derive(Debug, Deserialize)]
struct EventSnapshotMsg<'a> {
    market_ticker: &'a str,
    #[serde(default)]
    clock: Option<i64>,
    #[serde(default)]
    yes_dollars_fp: Option<Vec<[&'a str; 2]>>,
    #[serde(default)]
    no_dollars_fp: Option<Vec<[&'a str; 2]>>,
}

#[derive(Debug, Deserialize)]
struct PerpSnapshotMsg<'a> {
    market_ticker: &'a str,
    #[serde(default, rename = "bid")]
    bids: Option<Vec<[&'a str; 2]>>,
    #[serde(default, rename = "ask")]
    asks: Option<Vec<[&'a str; 2]>>,
}

#[derive(Debug, Deserialize)]
struct EventDeltaMsg<'a> {
    market_ticker: &'a str,
    #[serde(default)]
    clock: Option<i64>,
    price_dollars: &'a str,
    delta_fp: &'a str,
    side: &'a str,
    #[serde(default)]
    ts_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct PerpDeltaMsg<'a> {
    market_ticker: &'a str,
    price: &'a str,
    delta: &'a str,
    side: &'a str,
    #[serde(default)]
    ts_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct EventTradeMsg<'a> {
    market_ticker: &'a str,
    #[serde(default)]
    trade_id: Option<&'a str>,
    yes_price_dollars: &'a str,
    count_fp: &'a str,
    #[serde(default)]
    taker_side: Option<&'a str>,
    #[serde(default)]
    taker_book_side: Option<&'a str>,
    #[serde(default)]
    is_block_trade: Option<bool>,
    #[serde(default)]
    ts_ms: Option<i64>,
    #[serde(default)]
    ts: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct PerpTradeMsg<'a> {
    market_ticker: &'a str,
    #[serde(default)]
    trade_id: Option<&'a str>,
    price: &'a str,
    count: &'a str,
    #[serde(default)]
    taker_side: Option<&'a str>,
    #[serde(default)]
    is_block_trade: Option<bool>,
    #[serde(default)]
    ts_ms: Option<i64>,
}

struct App {
    config: Config,
    signer: KalshiSigner,
    markets: HashMap<String, MarketRuntime>,
    last_seq_by_sid: HashMap<u64, i64>,
    gap_log: GapLog,
    repeat_log: GapLog,
    /// Old deltas ignored since `seq` last advanced.
    repeated_deltas: u32,
    /// A snapshot was too old to seed its book, so another must be requested.
    retry_snapshots: bool,
    orderbook_sid: Option<u64>,
    next_cmd_id: u64,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let signer = KalshiSigner::from_credentials(&config.credentials).map_err(|e| anyhow!(e))?;
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("kalshi-market-data-writer");
        let publisher_session_id = new_publisher_session_id("kalshi");
        let codec = config.avro_codec.codec();
        let mut markets = HashMap::with_capacity(config.markets.len());
        for m in &config.markets {
            let rt = MarketRuntime::new(
                m,
                config.category,
                &config.data_dir,
                schema,
                codec,
                recording_start_ns,
                config.segment_duration,
                &publisher,
                &publisher_session_id,
            )?;
            markets.insert(m.ticker.clone(), rt);
        }
        Ok(Self {
            config,
            signer,
            markets,
            last_seq_by_sid: HashMap::new(),
            gap_log: GapLog::default(),
            repeat_log: GapLog::default(),
            repeated_deltas: 0,
            retry_snapshots: false,
            orderbook_sid: None,
            next_cmd_id: 1,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_all();
        let close_result = self.close_all();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let run_deadline = self.config.run_seconds.map(|d| Instant::now() + d);
        let lookback_ns = self
            .config
            .initial_lookback
            .as_nanos()
            .min(i64::MAX as u128) as i64;
        let start_cutoff_ns = now_timestamp_ns()?.saturating_sub(lookback_ns);

        let (mut ws, receive_clock) =
            connect_authenticated_ws(&self.config.ws_url, &self.signer).await?;
        self.send_subscribe(&mut ws).await?;

        let mut ping_timer = skip_interval(HEARTBEAT_INTERVAL);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut minute_timer = skip_interval(MINUTE_SNAPSHOT_INTERVAL);
        let mut last_rx = Instant::now();
        let mut resync_deadline: Option<Instant> = None;

        loop {
            tokio::select! {
                _ = shutdown.recv() => {
                    break;
                }
                _ = async {
                    if let Some(deadline) = run_deadline {
                        sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    break;
                }
                _ = rotate_tick.tick() => {
                    if last_rx.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!("Kalshi WS silent for {:?}", last_rx.elapsed());
                    }
                    if let Some(deadline) = resync_deadline {
                        if self.markets.values().all(|rt| rt.book.seeded) {
                            resync_deadline = None;
                        } else if Instant::now() >= deadline {
                            bail!("Kalshi resync snapshot timed out after {RESYNC_TIMEOUT:?}");
                        }
                    }
                    // Retried here, at most once a second, so that old replies
                    // cannot each trigger another request. The deadline is not
                    // extended: if retries keep failing, the recorder restarts.
                    if std::mem::take(&mut self.retry_snapshots)
                        && self.markets.values().any(|rt| !rt.book.seeded)
                    {
                        self.request_resync_snapshots(&mut ws).await?;
                        resync_deadline.get_or_insert(Instant::now() + RESYNC_TIMEOUT);
                    }
                    let now_ns = now_timestamp_ns()?;
                    for rt in self.markets.values_mut() {
                        rt.close_expired(now_ns)?;
                    }
                }
                _ = ping_timer.tick() => {
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .context("Kalshi WS ping failed")?;
                }
                _ = minute_timer.tick() => {
                    let rx_ns = now_timestamp_ns()?;
                    for rt in self.markets.values_mut() {
                        rt.record_minute_snapshot(rx_ns);
                        rt.flush()?;
                    }
                }
                first = ws.next() => {
                    last_rx = Instant::now();
                    let mut need_resync = false;
                    drain_ready_frames(&mut ws, &receive_clock, first, "Kalshi", |text, rx_ns| {
                        self.handle_text_frame(text, rx_ns, start_cutoff_ns, &mut need_resync)
                    })
                    .await?;
                    self.flush_all()?;
                    if need_resync {
                        self.request_resync_snapshots(&mut ws).await?;
                        resync_deadline = Some(Instant::now() + RESYNC_TIMEOUT);
                    } else if resync_deadline.is_some()
                        && self.markets.values().all(|rt| rt.book.seeded)
                    {
                        resync_deadline = None;
                    }
                }
            }
        }
        Ok(())
    }

    fn flush_all(&mut self) -> Result<()> {
        for rt in self.markets.values_mut() {
            rt.flush()?;
        }
        Ok(())
    }

    fn close_all(&mut self) -> Result<()> {
        let mut first_err = None;
        for rt in self.markets.values_mut() {
            if let Err(err) = rt.close()
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

    async fn send_subscribe<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let tickers: Vec<&str> = self.markets.keys().map(String::as_str).collect();
        let id = self.next_cmd_id;
        self.next_cmd_id += 1;
        let msg = serde_json::json!({
            "id": id,
            "cmd": "subscribe",
            "params": {
                "channels": ["orderbook_delta", "trade"],
                "market_tickers": tickers,
            }
        });
        ws.send(Message::Text(msg.to_string().into()))
            .await
            .context("failed to send Kalshi WS subscribe")
    }

    async fn request_resync_snapshots<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let Some(sid) = self.orderbook_sid else {
            bail!("Kalshi sequence gap detected before orderbook subscription sid was known");
        };
        let tickers: Vec<&str> = self.markets.keys().map(String::as_str).collect();
        let id = self.next_cmd_id;
        self.next_cmd_id += 1;
        let msg = serde_json::json!({
            "id": id,
            "cmd": "update_subscription",
            "params": {
                "sids": [sid],
                "market_tickers": tickers,
                "action": "get_snapshot",
            }
        });
        ws.send(Message::Text(msg.to_string().into()))
            .await
            .context("failed to send Kalshi get_snapshot resync")
    }

    fn handle_text_frame(
        &mut self,
        text: &str,
        rx_ns: i64,
        start_cutoff_ns: i64,
        need_resync: &mut bool,
    ) -> Result<()> {
        let env: WsEnvelope<'_> = match serde_json::from_str(text) {
            Ok(e) => e,
            Err(err) => {
                eprintln!("Kalshi WS envelope parse warning: {err}; frame={text}");
                return Ok(());
            }
        };
        if env.msg_type == "error" {
            bail!("Kalshi WS error frame: {text}");
        }
        let event_ts_ns = env.sending_ts_ms.map(|ms| ms.saturating_mul(1_000_000));

        // Sequence-gap tracking on orderbook_delta subscription. A message at or
        // before the last `seq` is a repeat, not a gap, and never moves it back.
        let mut repeated = false;
        if matches!(env.msg_type, "orderbook_snapshot" | "orderbook_delta") {
            if let Some(sid) = env.sid {
                self.orderbook_sid = Some(sid);
                if let Some(seq) = env.seq {
                    if let Some(&prev) = self.last_seq_by_sid.get(&sid) {
                        repeated = seq <= prev;
                        if repeated {
                            if let Some(repeats) = self.repeat_log.record(rx_ns) {
                                eprintln!(
                                    "Kalshi orderbook repeats={repeats} since last logged (latest sid={sid}: last seq {prev}, got {seq})"
                                );
                            }
                            if env.msg_type == "orderbook_delta" {
                                self.repeated_deltas += 1;
                            }
                        }
                        // A long run of old deltas means the numbering restarted.
                        // Ignoring them would freeze the books.
                        let restarted = self.repeated_deltas >= MAX_REPEATED_DELTAS;
                        if restarted {
                            let detail =
                                format!("sequence numbers restarted: last {prev}, now {seq}");
                            BookLost {
                                venue: "kalshi",
                                category: None,
                                symbol: None,
                                channel: None,
                                reason: LostReason::SequenceRestarted,
                                detail: &detail,
                                gaps_in_a_row: None,
                            }
                            .log();
                            repeated = false;
                        }
                        let skipped = seq > prev.saturating_add(1);
                        if skipped && let Some(gaps) = self.gap_log.record(rx_ns) {
                            crate::events::BookGap {
                                venue: "kalshi",
                                expected: Some(prev + 1),
                                got: Some(seq),
                                unreported: Some(gaps - 1),
                                ..Default::default()
                            }
                            .log();
                        }
                        if skipped || restarted {
                            for rt in self.markets.values_mut() {
                                rt.book.clear();
                                rt.missed_seq = Some(seq);
                                rt.record_event(KalshiEventRow {
                                    source_sequence: Some(seq),
                                    exchange_clock: None,
                                    timestamp_ns: rx_ns,
                                    event_timestamp_ns: event_ts_ns,
                                    received_timestamp_ns: rx_ns,
                                    ticker: rt.ticker.clone(),
                                    symbol: rt.symbol.clone(),
                                    payload: KalshiPayload::Snapshot {
                                        bids: Vec::new(),
                                        asks: Vec::new(),
                                    },
                                });
                            }
                            self.last_seq_by_sid.insert(sid, seq);
                            self.repeated_deltas = 0;
                            *need_resync = true;
                            if env.msg_type == "orderbook_delta" {
                                return Ok(());
                            }
                        }
                    }
                    if !repeated {
                        self.repeated_deltas = 0;
                        self.last_seq_by_sid.insert(sid, seq);
                    }
                }
            }
        }
        // Deltas are signed, so applying one twice would corrupt the book.
        if repeated && env.msg_type == "orderbook_delta" {
            return Ok(());
        }

        let Some(raw) = env.msg else {
            return Ok(());
        };
        match (self.config.category, env.msg_type) {
            (KalshiCategory::Event, "orderbook_snapshot") => {
                let m: EventSnapshotMsg<'_> = serde_json::from_str(raw.get())
                    .context("failed to parse Kalshi event orderbook_snapshot")?;
                let Some(rt) = self.markets.get_mut(m.market_ticker) else {
                    return Ok(());
                };
                // An old snapshot can still reseed an empty book, but would
                // take a seeded one back in time.
                if repeated && rt.book.seeded {
                    return Ok(());
                }
                // Unless it predates a change the empty book missed.
                if repeated && env.seq < rt.missed_seq {
                    self.retry_snapshots = true;
                    return Ok(());
                }
                let bids =
                    parse_price_qty_pairs(m.yes_dollars_fp.as_deref().unwrap_or(&[]), false)?;
                let asks = parse_price_qty_pairs(m.no_dollars_fp.as_deref().unwrap_or(&[]), true)?;
                rt.book.apply_snapshot_levels(bids, asks, rx_ns);
                let (out_bids, out_asks) = rt.book.snapshot_levels();
                rt.record_event(KalshiEventRow {
                    source_sequence: env.seq,
                    exchange_clock: m.clock,
                    timestamp_ns: event_ts_ns.unwrap_or(rx_ns),
                    event_timestamp_ns: event_ts_ns,
                    received_timestamp_ns: rx_ns,
                    ticker: rt.ticker.clone(),
                    symbol: rt.symbol.clone(),
                    payload: KalshiPayload::Snapshot {
                        bids: out_bids,
                        asks: out_asks,
                    },
                });
            }
            (KalshiCategory::Perp, "orderbook_snapshot") => {
                let m: PerpSnapshotMsg<'_> = serde_json::from_str(raw.get())
                    .context("failed to parse Kalshi perp orderbook_snapshot")?;
                let Some(rt) = self.markets.get_mut(m.market_ticker) else {
                    return Ok(());
                };
                // An old snapshot can still reseed an empty book, but would
                // take a seeded one back in time.
                if repeated && rt.book.seeded {
                    return Ok(());
                }
                // Unless it predates a change the empty book missed.
                if repeated && env.seq < rt.missed_seq {
                    self.retry_snapshots = true;
                    return Ok(());
                }
                let bids = parse_price_qty_pairs(m.bids.as_deref().unwrap_or(&[]), false)?;
                let asks = parse_price_qty_pairs(m.asks.as_deref().unwrap_or(&[]), false)?;
                rt.book.apply_snapshot_levels(bids, asks, rx_ns);
                let (out_bids, out_asks) = rt.book.snapshot_levels();
                rt.record_event(KalshiEventRow {
                    source_sequence: env.seq,
                    exchange_clock: None,
                    timestamp_ns: event_ts_ns.unwrap_or(rx_ns),
                    event_timestamp_ns: event_ts_ns,
                    received_timestamp_ns: rx_ns,
                    ticker: rt.ticker.clone(),
                    symbol: rt.symbol.clone(),
                    payload: KalshiPayload::Snapshot {
                        bids: out_bids,
                        asks: out_asks,
                    },
                });
            }
            (KalshiCategory::Event, "orderbook_delta") => {
                let m: EventDeltaMsg<'_> = serde_json::from_str(raw.get())
                    .context("failed to parse Kalshi event orderbook_delta")?;
                let Some(rt) = self.markets.get_mut(m.market_ticker) else {
                    return Ok(());
                };
                if !rt.book.seeded {
                    rt.missed_seq = env.seq;
                    return Ok(());
                }
                let raw_ticks = parse_price_ticks(m.price_dollars).map_err(|e| anyhow!(e))?;
                let delta_lots = parse_signed_qty_lots(m.delta_fp).map_err(|e| anyhow!(e))?;
                let (side, yes_ticks) = if m.side.eq_ignore_ascii_case("yes") {
                    (Side::Buy, raw_ticks)
                } else if m.side.eq_ignore_ascii_case("no") {
                    (Side::Sell, PRICE_SCALE - raw_ticks)
                } else {
                    return Ok(());
                };
                let change = match rt.book.apply_delta(side, yes_ticks, delta_lots, rx_ns) {
                    Ok(Some(c)) => c,
                    Ok(None) => return Ok(()),
                    Err(()) => {
                        let detail = format!("negative level after delta_fp={}", m.delta_fp);
                        BookLost {
                            venue: "kalshi",
                            category: None,
                            symbol: Some(&rt.ticker),
                            channel: None,
                            reason: LostReason::InvalidLevel,
                            detail: &detail,
                            gaps_in_a_row: None,
                        }
                        .log();
                        rt.book.clear();
                        rt.missed_seq = env.seq;
                        rt.record_event(KalshiEventRow {
                            source_sequence: env.seq,
                            exchange_clock: m.clock,
                            timestamp_ns: rx_ns,
                            event_timestamp_ns: event_ts_ns,
                            received_timestamp_ns: rx_ns,
                            ticker: rt.ticker.clone(),
                            symbol: rt.symbol.clone(),
                            payload: KalshiPayload::Snapshot {
                                bids: Vec::new(),
                                asks: Vec::new(),
                            },
                        });
                        *need_resync = true;
                        return Ok(());
                    }
                };
                let ts_ns = m
                    .ts_ms
                    .map(|ms| ms.saturating_mul(1_000_000))
                    .or(event_ts_ns)
                    .unwrap_or(rx_ns);
                rt.record_event(KalshiEventRow {
                    source_sequence: env.seq,
                    exchange_clock: m.clock,
                    timestamp_ns: ts_ns,
                    event_timestamp_ns: event_ts_ns,
                    received_timestamp_ns: rx_ns,
                    ticker: rt.ticker.clone(),
                    symbol: rt.symbol.clone(),
                    payload: KalshiPayload::L2Update {
                        changes: vec![change],
                    },
                });
            }
            (KalshiCategory::Perp, "orderbook_delta") => {
                let m: PerpDeltaMsg<'_> = serde_json::from_str(raw.get())
                    .context("failed to parse Kalshi perp orderbook_delta")?;
                let Some(rt) = self.markets.get_mut(m.market_ticker) else {
                    return Ok(());
                };
                if !rt.book.seeded {
                    rt.missed_seq = env.seq;
                    return Ok(());
                }
                let price_ticks = parse_price_ticks(m.price).map_err(|e| anyhow!(e))?;
                let delta_lots = parse_signed_qty_lots(m.delta).map_err(|e| anyhow!(e))?;
                let side = if m.side.eq_ignore_ascii_case("bid") {
                    Side::Buy
                } else if m.side.eq_ignore_ascii_case("ask") {
                    Side::Sell
                } else {
                    return Ok(());
                };
                let change = match rt.book.apply_delta(side, price_ticks, delta_lots, rx_ns) {
                    Ok(Some(c)) => c,
                    Ok(None) => return Ok(()),
                    Err(()) => {
                        let detail = format!("negative level after delta={}", m.delta);
                        BookLost {
                            venue: "kalshi",
                            category: None,
                            symbol: Some(&rt.ticker),
                            channel: None,
                            reason: LostReason::InvalidLevel,
                            detail: &detail,
                            gaps_in_a_row: None,
                        }
                        .log();
                        rt.book.clear();
                        rt.missed_seq = env.seq;
                        rt.record_event(KalshiEventRow {
                            source_sequence: env.seq,
                            exchange_clock: None,
                            timestamp_ns: rx_ns,
                            event_timestamp_ns: event_ts_ns,
                            received_timestamp_ns: rx_ns,
                            ticker: rt.ticker.clone(),
                            symbol: rt.symbol.clone(),
                            payload: KalshiPayload::Snapshot {
                                bids: Vec::new(),
                                asks: Vec::new(),
                            },
                        });
                        *need_resync = true;
                        return Ok(());
                    }
                };
                let ts_ns = m
                    .ts_ms
                    .map(|ms| ms.saturating_mul(1_000_000))
                    .or(event_ts_ns)
                    .unwrap_or(rx_ns);
                rt.record_event(KalshiEventRow {
                    source_sequence: env.seq,
                    exchange_clock: None,
                    timestamp_ns: ts_ns,
                    event_timestamp_ns: event_ts_ns,
                    received_timestamp_ns: rx_ns,
                    ticker: rt.ticker.clone(),
                    symbol: rt.symbol.clone(),
                    payload: KalshiPayload::L2Update {
                        changes: vec![change],
                    },
                });
            }
            (KalshiCategory::Event, "trade") => {
                let m: EventTradeMsg<'_> = serde_json::from_str(raw.get())
                    .context("failed to parse Kalshi event trade")?;
                let Some(rt) = self.markets.get_mut(m.market_ticker) else {
                    return Ok(());
                };
                let ts_ns = m
                    .ts_ms
                    .map(|ms| ms.saturating_mul(1_000_000))
                    .or_else(|| m.ts.map(|s| s.saturating_mul(1_000_000_000)))
                    .or(event_ts_ns)
                    .unwrap_or(rx_ns);
                if ts_ns < start_cutoff_ns {
                    return Ok(());
                }
                let price_ticks = parse_price_ticks(m.yes_price_dollars).map_err(|e| anyhow!(e))?;
                let qty_lots = parse_qty_lots(m.count_fp).map_err(|e| anyhow!(e))?;
                let price = ticks_to_dollars(price_ticks);
                let size = lots_to_contracts(qty_lots);
                if !is_print(price, size) {
                    return Ok(());
                }
                let Some(side) = parse_event_trade_aggressor(m.taker_book_side, m.taker_side)
                else {
                    eprintln!(
                        "Kalshi event trade on {} has unknown/missing aggressor side (taker_book_side={:?}, taker_side={:?}); skipping",
                        rt.ticker, m.taker_book_side, m.taker_side
                    );
                    return Ok(());
                };
                rt.record_event(KalshiEventRow {
                    source_sequence: env.seq,
                    exchange_clock: None,
                    timestamp_ns: ts_ns,
                    event_timestamp_ns: event_ts_ns,
                    received_timestamp_ns: rx_ns,
                    ticker: rt.ticker.clone(),
                    symbol: rt.symbol.clone(),
                    payload: KalshiPayload::Trade {
                        side,
                        price,
                        size,
                        trade_id: m.trade_id.unwrap_or_default().to_owned(),
                        extra: KalshiTradeExtra {
                            is_block_trade: m.is_block_trade,
                        },
                    },
                });
            }
            (KalshiCategory::Perp, "trade") => {
                let m: PerpTradeMsg<'_> =
                    serde_json::from_str(raw.get()).context("failed to parse Kalshi perp trade")?;
                let Some(rt) = self.markets.get_mut(m.market_ticker) else {
                    return Ok(());
                };
                let ts_ns = m
                    .ts_ms
                    .map(|ms| ms.saturating_mul(1_000_000))
                    .or(event_ts_ns)
                    .unwrap_or(rx_ns);
                if ts_ns < start_cutoff_ns {
                    return Ok(());
                }
                let price_ticks = parse_price_ticks(m.price).map_err(|e| anyhow!(e))?;
                let qty_lots = parse_qty_lots(m.count).map_err(|e| anyhow!(e))?;
                let price = ticks_to_dollars(price_ticks);
                let size = lots_to_contracts(qty_lots);
                if !is_print(price, size) {
                    return Ok(());
                }
                let Some(side) = parse_perp_trade_aggressor(m.taker_side) else {
                    eprintln!(
                        "Kalshi perp trade on {} has unknown/missing taker_side={:?}; skipping",
                        rt.ticker, m.taker_side
                    );
                    return Ok(());
                };
                rt.record_event(KalshiEventRow {
                    source_sequence: env.seq,
                    exchange_clock: None,
                    timestamp_ns: ts_ns,
                    event_timestamp_ns: event_ts_ns,
                    received_timestamp_ns: rx_ns,
                    ticker: rt.ticker.clone(),
                    symbol: rt.symbol.clone(),
                    payload: KalshiPayload::Trade {
                        side,
                        price,
                        size,
                        trade_id: m.trade_id.unwrap_or_default().to_owned(),
                        extra: KalshiTradeExtra {
                            is_block_trade: m.is_block_trade,
                        },
                    },
                });
            }
            _ => {}
        }
        Ok(())
    }
}

fn parse_price_qty_pairs(
    pairs: &[[&str; 2]],
    invert_binary_price: bool,
) -> Result<Vec<(i64, i64)>> {
    let mut out = Vec::with_capacity(pairs.len());
    for [p, q] in pairs {
        let raw_ticks = parse_price_ticks(p).map_err(|e| anyhow!(e))?;
        let price_ticks = if invert_binary_price {
            PRICE_SCALE - raw_ticks
        } else {
            raw_ticks
        };
        let qty_lots = parse_qty_lots(q).map_err(|e| anyhow!(e))? as i64;
        if qty_lots > 0 {
            out.push((price_ticks, qty_lots));
        }
    }
    Ok(out)
}

fn parse_event_trade_aggressor(
    taker_book_side: Option<&str>,
    taker_side: Option<&str>,
) -> Option<Side> {
    if let Some(bs) = taker_book_side {
        if bs.eq_ignore_ascii_case("bid") || bs.eq_ignore_ascii_case("buy") {
            return Some(Side::Buy);
        }
        if bs.eq_ignore_ascii_case("ask") || bs.eq_ignore_ascii_case("sell") {
            return Some(Side::Sell);
        }
    }
    match taker_side {
        Some(s) if s.eq_ignore_ascii_case("yes") => Some(Side::Buy),
        Some(s) if s.eq_ignore_ascii_case("no") => Some(Side::Sell),
        _ => None,
    }
}

fn parse_perp_trade_aggressor(taker_side: Option<&str>) -> Option<Side> {
    match taker_side {
        Some(s) if s.eq_ignore_ascii_case("bid") || s.eq_ignore_ascii_case("buy") => {
            Some(Side::Buy)
        }
        Some(s) if s.eq_ignore_ascii_case("ask") || s.eq_ignore_ascii_case("sell") => {
            Some(Side::Sell)
        }
        _ => None,
    }
}

async fn connect_authenticated_ws(
    ws_url: &str,
    signer: &KalshiSigner,
) -> Result<(RecorderWebSocket, ReceiveClock)> {
    let parsed =
        reqwest::Url::parse(ws_url).with_context(|| format!("invalid Kalshi WS URL {ws_url:?}"))?;
    let auth = signer
        .sign_request("GET", parsed.path(), now_unix_ms())
        .map_err(|e| anyhow!(e))?;
    let mut req = ws_url
        .into_client_request()
        .context("failed to build Kalshi WS request")?;
    let headers = req.headers_mut();
    headers.insert(HEADER_ACCESS_KEY, HeaderValue::from_str(&auth.access_key)?);
    headers.insert(
        HEADER_ACCESS_TIMESTAMP,
        HeaderValue::from_str(&auth.timestamp_ms)?,
    );
    headers.insert(
        HEADER_ACCESS_SIGNATURE,
        HeaderValue::from_str(&auth.signature)?,
    );
    connect_websocket(req)
        .await
        .with_context(|| format!("Kalshi WS connect to {ws_url} failed"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minute_snapshot_seeds_live_consumers_at_last_book_time() {
        let schema =
            Schema::parse_str(include_str!("../schemas/kalshi_market_event.avsc")).unwrap();
        let market = MarketConfig {
            ticker: "KXBTCPERP".into(),
            instrument_symbol: "PERP.BTCUSDP".into(),
            market_dir: "BTCUSDP".into(),
            contract_size: 0.0001,
            definition_json: "{}".into(),
        };
        let dir =
            std::env::temp_dir().join(format!("kalshi-minute-{}", now_timestamp_ns().unwrap()));
        let mut rt = MarketRuntime::new(
            &market,
            KalshiCategory::Perp,
            &dir,
            Box::leak(Box::new(schema)),
            Codec::Null,
            1,
            None,
            &BestEffortNatsPublisher::disabled(),
            "test",
        )
        .unwrap();
        rt.book
            .apply_snapshot_levels(vec![(40000, 200)], vec![(41000, 300)], 100);
        rt.book.apply_delta(Side::Buy, 40000, 100, 200).unwrap();
        rt.record_minute_snapshot(60_000_000_000);
        assert_eq!(rt.live.pending_timestamps(), Some((200, 200)));
        let [LiveMarketDataUpdate::Update(update)] = rt.live.pending_updates().unwrap() else {
            panic!("missing live snapshot")
        };
        assert!(update.is_recorder_book_snapshot());
        let book = update.as_book_snapshot().unwrap();
        assert_eq!(book.bids[0].price, 40000.0);
        assert!((book.asks[0].quantity() - 0.0003).abs() < 1e-12);
        rt.flush().unwrap();
        rt.book.clear();
        rt.record_minute_snapshot(120_000_000_000);
        assert!(rt.live.pending_timestamps().is_none());
        rt.close().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn seq_repeats_gaps_and_restarts() {
        let dir = std::env::temp_dir().join(format!("kalshi-seq-{}", now_timestamp_ns().unwrap()));
        let schema =
            Schema::parse_str(include_str!("../schemas/kalshi_market_event.avsc")).unwrap();
        let config = Config {
            category: KalshiCategory::Perp,
            data_dir: dir.clone(),
            ws_url: String::new(),
            credentials: KalshiCredentials {
                api_key_id: "test".into(),
                // An Ed25519 key whose seed is 32 bytes of 7.
                private_key_pem: format!(
                    "-----BEGIN {0}-----\n{1}\n-----END {0}-----",
                    "PRIVATE KEY",
                    "MC4CAQAwBQYDK2VwBCIEIAcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcH"
                ),
            },
            run_seconds: None,
            segment_duration: None,
            initial_lookback: Duration::ZERO,
            avro_codec: AvroCodecChoice::parse("zstandard").unwrap(),
            markets: ["A", "B"]
                .map(|ticker| MarketConfig {
                    ticker: ticker.into(),
                    instrument_symbol: ticker.into(),
                    market_dir: ticker.into(),
                    contract_size: 1.0,
                    definition_json: "{}".into(),
                })
                .into(),
        };
        let mut app = App::from_config(config, Box::leak(Box::new(schema))).unwrap();
        let snapshot = |seq: i64, ticker: &str, size: &str| {
            format!(
                r#"{{"type":"orderbook_snapshot","sid":1,"seq":{seq},"msg":{{"market_ticker":"{ticker}","bid":[["1.0000","{size}"]],"ask":[["2.0000","5.00"]]}}}}"#
            )
        };
        let delta_for = |seq: i64, ticker: &str| {
            format!(
                r#"{{"type":"orderbook_delta","sid":1,"seq":{seq},"msg":{{"market_ticker":"{ticker}","price":"1.0000","delta":"1.00","side":"bid"}}}}"#
            )
        };
        let delta = |seq: i64| delta_for(seq, "A");
        // Handles a message; returns whether it asked for snapshots.
        let send = |app: &mut App, text: String| {
            let mut need_resync = false;
            app.handle_text_frame(&text, now_timestamp_ns().unwrap(), 0, &mut need_resync)
                .unwrap();
            need_resync
        };
        let bid = |app: &App, ticker: &str| {
            let (bids, _) = app.markets[ticker].book.snapshot_levels();
            bids.first().map(|level| level.size)
        };

        assert!(!send(&mut app, snapshot(1, "A", "10.00")));
        assert!(!send(&mut app, snapshot(2, "B", "20.00")));
        assert!(!send(&mut app, delta(3)));
        // A repeat and an older message change nothing, and 4 still follows 3.
        assert!(!send(&mut app, delta(3)));
        assert!(!send(&mut app, delta(2)));
        assert!(!send(&mut app, snapshot(1, "A", "10.00")));
        assert_eq!(bid(&app, "A"), Some(11.0));
        assert!(!send(&mut app, delta(4)));
        assert_eq!(bid(&app, "A"), Some(12.0));
        assert_eq!(bid(&app, "B"), Some(20.0));

        // 5 is missing: every book clears until its snapshot arrives.
        assert!(send(&mut app, delta(6)));
        assert_eq!((bid(&app, "A"), bid(&app, "B")), (None, None));
        assert!(!send(&mut app, snapshot(7, "A", "30.00")));
        // A reply that reuses an old seq still seeds an empty book.
        assert!(!send(&mut app, snapshot(6, "B", "40.00")));
        assert_eq!((bid(&app, "A"), bid(&app, "B")), (Some(30.0), Some(40.0)));
        assert!(!send(&mut app, delta(8)));
        assert_eq!(bid(&app, "A"), Some(31.0));

        // 9 is missing, and B misses 11 while it waits for its snapshot. A
        // snapshot from before 11 would leave that change out for good.
        assert!(send(&mut app, delta(10)));
        assert!(!send(&mut app, delta_for(11, "B")));
        assert!(!send(&mut app, snapshot(10, "B", "40.00")));
        assert_eq!(bid(&app, "B"), None);
        assert!(app.retry_snapshots);
        assert!(!send(&mut app, snapshot(12, "A", "50.00")));
        assert!(!send(&mut app, snapshot(13, "B", "41.00")));
        assert!(!send(&mut app, delta_for(14, "B")));
        assert_eq!((bid(&app, "A"), bid(&app, "B")), (Some(50.0), Some(42.0)));

        // Numbering restarts at 1. A run of old deltas clears the books, and
        // the new numbering then works as usual.
        let run = i64::from(MAX_REPEATED_DELTAS);
        for seq in 1..run {
            assert!(!send(&mut app, delta(seq)));
        }
        assert_eq!(bid(&app, "A"), Some(50.0));
        assert!(send(&mut app, delta(run)));
        assert_eq!((bid(&app, "A"), bid(&app, "B")), (None, None));
        assert!(!send(&mut app, snapshot(run + 1, "A", "60.00")));
        assert!(!send(&mut app, delta(run + 2)));
        assert_eq!(bid(&app, "A"), Some(61.0));
        // A new seq ends a run, so scattered repeats never clear the books.
        for seq in run + 3..run * 3 {
            assert!(!send(&mut app, delta(seq)));
            assert!(!send(&mut app, delta(seq)));
        }
        assert!(bid(&app, "A").is_some());
        app.close_all().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn live_block_trades_keep_their_flag_and_contract_units() {
        use crate::live_consume::parse_market_data_envelope;
        use crate::live_publish::{LiveEnvelopeMeta, encode_envelope_payload};
        use monte_feed::{MarketDataUpdatePayload, PublicTradeUpdate};

        for (symbol, price, contract_size) in [("TEST", 0.5, 1.0), ("PERP.BTCUSDP", 4.4948, 0.0001)]
        {
            for flag in [Some(true), Some(false), None] {
                let payload = KalshiPayload::Trade {
                    side: Side::Sell,
                    price,
                    size: 12.0,
                    trade_id: "t".into(),
                    extra: KalshiTradeExtra {
                        is_block_trade: flag,
                    },
                };
                let instrument = monte_core::InstrumentId::from(format!("KALSHI.{symbol}"));
                let mut updates = payload.live_updates_for(
                    ArchivedTradeSide::Aggressor,
                    &instrument,
                    1100,
                    Some(1050),
                );
                scale_live_updates(&mut updates, contract_size);
                let meta = LiveEnvelopeMeta::new("KALSHI", symbol, 1, "session", 1050, 1100);
                let bytes = encode_envelope_payload(&meta, &updates, 1200).unwrap();
                let packet = parse_market_data_envelope(&bytes)
                    .unwrap()
                    .unwrap()
                    .packet
                    .unwrap();
                let update = &packet.updates()[0];
                assert_eq!(update.instrument(), &instrument);
                assert_eq!(
                    matches!(
                        update.payload,
                        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::KalshiBlock(_))
                    ),
                    flag == Some(true)
                );
                let trade = update.as_trade_update().unwrap();
                assert_eq!(trade.price, price / contract_size);
                assert_eq!(trade.size, 12.0 * contract_size);
                assert_eq!(trade.side, Side::Sell);
            }
        }
    }

    #[test]
    fn perp_snapshot_seeds_levels_for_negative_deltas() {
        let msg: PerpSnapshotMsg<'_> = serde_json::from_str(
            r#"{"market_ticker":"KXBTCPERP","bid":[["0.0001","1.00"]],"ask":[["8.8000","6.00"]]}"#,
        )
        .unwrap();
        let mut book = KalshiLocalBook::default();
        book.apply_snapshot_levels(
            parse_price_qty_pairs(&msg.bids.unwrap(), false).unwrap(),
            parse_price_qty_pairs(&msg.asks.unwrap(), false).unwrap(),
            1,
        );
        book.apply_delta(Side::Buy, 1, -100, 2).unwrap();
        book.apply_delta(Side::Sell, 88000, -200, 3).unwrap();
        let (bids, asks) = book.snapshot_levels();
        assert!(bids.is_empty());
        assert_eq!(asks[0].size, 4.0);
    }

    #[test]
    fn event_yes_no_inversion_and_signed_deltas_are_exact() {
        let mut book = KalshiLocalBook::default();
        // YES bids at 0.40 (100), 0.45 (50); NO bids at 0.52 (80) => YES ask 0.48, 0.50 (40) => YES ask 0.50
        let bids =
            parse_price_qty_pairs(&[["0.4000", "100.00"], ["0.4500", "50.00"]], false).unwrap();
        let asks =
            parse_price_qty_pairs(&[["0.5200", "80.00"], ["0.5000", "40.00"]], true).unwrap();
        book.apply_snapshot_levels(bids, asks, 1_000);

        let (snap_bids, snap_asks) = book.snapshot_levels();
        assert_eq!(snap_bids.len(), 2);
        assert!((snap_bids[0].price - 0.45).abs() < 1e-12);
        assert!((snap_bids[0].size - 50.0).abs() < 1e-12);
        assert_eq!(snap_asks.len(), 2);
        assert!((snap_asks[0].price - 0.48).abs() < 1e-12);
        assert!((snap_asks[0].size - 80.0).abs() < 1e-12);

        // Zero-lot delta is a no-op.
        assert!(
            book.apply_delta(Side::Sell, PRICE_SCALE - 5200, 0, 1_500)
                .unwrap()
                .is_none()
        );

        // Signed delta: -30.00 on NO 0.52 (YES ask 0.48) => remaining 50.00
        let c1 = book
            .apply_delta(Side::Sell, PRICE_SCALE - 5200, -3000, 2_000)
            .unwrap()
            .unwrap();
        assert_eq!(c1.side, Side::Sell);
        assert!((c1.price - 0.48).abs() < 1e-12);
        assert!((c1.size - 50.0).abs() < 1e-12);

        // Overshoot delta signals drift.
        assert!(
            book.apply_delta(Side::Sell, PRICE_SCALE - 5200, -6000, 2_500)
                .is_err()
        );

        // Signed delta: -50.00 removes the level cleanly
        let c2 = book
            .apply_delta(Side::Sell, PRICE_SCALE - 5200, -5000, 3_000)
            .unwrap()
            .unwrap();
        assert_eq!(c2.size, 0.0);
        let (_, snap_asks2) = book.snapshot_levels();
        assert_eq!(snap_asks2.len(), 1);
        assert!((snap_asks2[0].price - 0.50).abs() < 1e-12);
    }

    #[test]
    fn kalshi_avro_schema_parses_and_validates_rows() {
        let schema = Schema::parse_str(include_str!("../schemas/kalshi_market_event.avsc"))
            .expect("schema must parse");
        let row = KalshiEventRow {
            source_sequence: Some(1),
            exchange_clock: Some(42),
            timestamp_ns: 1_797_000_000_000_000_000,
            event_timestamp_ns: Some(1_797_000_000_005_000_000),
            received_timestamp_ns: 1_797_000_000_010_000_000,
            ticker: "KXBTC-26DEC31-T100000".to_owned(),
            symbol: "KXBTC-26DEC31-T100000".to_owned(),
            payload: KalshiPayload::Trade {
                side: Side::Buy,
                price: 0.56,
                size: 10.0,
                trade_id: "t-1".to_owned(),
                extra: KalshiTradeExtra {
                    is_block_trade: Some(false),
                },
            },
        };
        let value = row.into_avro_value(1, 0);
        assert!(value.validate(&schema), "Kalshi Avro row must validate");
    }

    #[test]
    #[ignore]
    fn generate_reconstructed_fixtures() {
        use apache_avro::Writer;
        use std::fs::{self, File};

        let schema = Schema::parse_str(include_str!("../schemas/kalshi_market_event.avsc"))
            .expect("schema must parse");
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let start_ns: i64 = 1_797_206_400_000_000_000;
        let end_ns: i64 = 1_797_206_430_000_000_000;

        // 1. Event market fixture: KALSHI.KXBTC-26DEC31-T100000
        {
            let ticker = "KXBTC-26DEC31-T100000";
            let def = monte_venues::kalshi::MarketDefinition {
                schema_version: 1,
                instrument: format!("KALSHI.{ticker}"),
                category: KalshiCategory::Event,
                ticker: ticker.to_owned(),
                market_id: None,
                event_ticker: Some("KXBTC-26DEC31".to_owned()),
                kind: "binary_event".to_owned(),
                quote: "USD".to_owned(),
                tick_size: "0.01".to_owned(),
                price_ranges: vec![monte_venues::kalshi::PriceRange {
                    start: "0.01".to_owned(),
                    end: "0.99".to_owned(),
                    step: "0.01".to_owned(),
                }],
                fractional_trading_enabled: false,
                min_order_size: "1.00".to_owned(),
                contract_size: None,
                underlying_multiplier: None,
                exchange_index: None,
                market_version: None,
            };
            let def_json = serde_json::to_string(&def).unwrap();
            let dir = repo_root
                .join("tests/fixtures/market_data/kalshi/event/events")
                .join(ticker)
                .join("2026/12/14");
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join(format!("{start_ns}_{end_ns}.avro"));
            let file = File::create(&path).unwrap();
            let mut writer = Writer::with_codec(
                &schema,
                file,
                AvroCodecChoice::parse("zstandard").unwrap().codec(),
            );
            writer
                .add_user_metadata("exchange".to_owned(), "KALSHI")
                .unwrap();
            writer
                .add_user_metadata("stream".to_owned(), "events")
                .unwrap();
            writer
                .add_user_metadata("category".to_owned(), "event")
                .unwrap();
            writer
                .add_user_metadata("ticker".to_owned(), ticker)
                .unwrap();
            writer
                .add_user_metadata("symbol".to_owned(), ticker)
                .unwrap();
            writer
                .add_user_metadata("market_definition".to_owned(), def_json)
                .unwrap();

            let mut book = KalshiLocalBook::default();
            let init_bids = parse_price_qty_pairs(
                &[
                    ["0.5200", "250.00"],
                    ["0.5300", "180.00"],
                    ["0.5400", "120.00"],
                ],
                false,
            )
            .unwrap();
            let init_asks = parse_price_qty_pairs(
                &[
                    ["0.4400", "140.00"], // YES ask 0.56
                    ["0.4300", "200.00"], // YES ask 0.57
                    ["0.4200", "300.00"], // YES ask 0.58
                ],
                true,
            )
            .unwrap();
            book.apply_snapshot_levels(init_bids, init_asks, start_ns);
            let (bids, asks) = book.snapshot_levels();

            let mut seq: i64 = 1;
            let mut push = |ts: i64, src_seq: i64, payload: KalshiPayload| {
                let row = KalshiEventRow {
                    source_sequence: Some(src_seq),
                    exchange_clock: Some(100 + src_seq),
                    timestamp_ns: ts,
                    event_timestamp_ns: Some(ts),
                    received_timestamp_ns: ts + 1_500_000,
                    ticker: ticker.to_owned(),
                    symbol: ticker.to_owned(),
                    payload,
                };
                let kind = if matches!(row.payload, KalshiPayload::Snapshot { .. }) {
                    VENUE_SNAPSHOT
                } else {
                    0
                };
                writer.append(row.into_avro_value(seq, kind)).unwrap();
                seq += 1;
            };

            push(start_ns, 1, KalshiPayload::Snapshot { bids, asks });

            // Reconstructed signed deltas + trades across 30s
            let deltas: &[(i64, Side, i64, i64)] = &[
                (2, Side::Buy, 5400, 3000),    // 0.54 bid -> 150
                (4, Side::Sell, 5600, -4000),  // 0.56 ask -> 100
                (6, Side::Buy, 5500, 6000),    // new best bid 0.55 (60)
                (8, Side::Sell, 5600, -10000), // lift 0.56 ask -> 0 (removed)
                (10, Side::Sell, 5600, 8500),  // replenish 0.56 ask -> 85
                (12, Side::Buy, 5500, -2500),  // 0.55 bid -> 35
                (15, Side::Buy, 5500, -3500),  // remove 0.55 bid
                (18, Side::Buy, 5400, 5000),   // 0.54 bid -> 200
                (21, Side::Sell, 5700, 7500),  // 0.57 ask -> 275
                (24, Side::Buy, 5500, 9000),   // 0.55 bid -> 90
                (27, Side::Sell, 5600, 4500),  // 0.56 ask -> 130
            ];
            let trades: &[(i64, Side, f64, f64, &str)] = &[
                (7, Side::Buy, 0.56, 40.0, "ev-t-1"),
                (13, Side::Sell, 0.55, 25.0, "ev-t-2"),
                (16, Side::Sell, 0.55, 35.0, "ev-t-3"),
                (25, Side::Buy, 0.56, 15.0, "ev-t-4"),
            ];
            let mut src_seq = 2_i64;
            for sec in 1..=29_i64 {
                let ts = start_ns + sec * 1_000_000_000;
                for &(s, side, price_ticks, delta_lots) in deltas {
                    if s == sec {
                        let change = book
                            .apply_delta(side, price_ticks, delta_lots, ts)
                            .unwrap()
                            .unwrap();
                        push(
                            ts,
                            src_seq,
                            KalshiPayload::L2Update {
                                changes: vec![change],
                            },
                        );
                        src_seq += 1;
                    }
                }
                for &(s, side, price, size, tid) in trades {
                    if s == sec {
                        push(
                            ts + 250_000_000,
                            src_seq,
                            KalshiPayload::Trade {
                                side,
                                price,
                                size,
                                trade_id: tid.to_owned(),
                                extra: KalshiTradeExtra {
                                    is_block_trade: Some(false),
                                },
                            },
                        );
                        src_seq += 1;
                    }
                }
            }
            writer.flush().unwrap();
        }

        // 2. Perp market fixture: KALSHI.PERP.XRPUSDP
        {
            let ticker = "KXXRPPERP";
            let symbol = "PERP.XRPUSDP";
            let market_dir = "XRPUSDP";
            let def = monte_venues::kalshi::MarketDefinition {
                schema_version: 1,
                instrument: format!("KALSHI.{symbol}"),
                category: KalshiCategory::Perp,
                ticker: ticker.to_owned(),
                market_id: None,
                event_ticker: None,
                kind: "perpetual".to_owned(),
                quote: "USD".to_owned(),
                tick_size: "0.0001".to_owned(),
                price_ranges: Vec::new(),
                fractional_trading_enabled: true,
                min_order_size: "1.00".to_owned(),
                contract_size: Some("1.000000".to_owned()),
                underlying_multiplier: Some("1.000000".to_owned()),
                exchange_index: Some(10),
                market_version: Some(1),
            };
            let def_json = serde_json::to_string(&def).unwrap();
            let dir = repo_root
                .join("tests/fixtures/market_data/kalshi/perp/events")
                .join(market_dir)
                .join("2026/12/14");
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join(format!("{start_ns}_{end_ns}.avro"));
            let file = File::create(&path).unwrap();
            let mut writer = Writer::with_codec(
                &schema,
                file,
                AvroCodecChoice::parse("zstandard").unwrap().codec(),
            );
            writer
                .add_user_metadata("exchange".to_owned(), "KALSHI")
                .unwrap();
            writer
                .add_user_metadata("stream".to_owned(), "events")
                .unwrap();
            writer
                .add_user_metadata("category".to_owned(), "perp")
                .unwrap();
            writer
                .add_user_metadata("ticker".to_owned(), ticker)
                .unwrap();
            writer
                .add_user_metadata("symbol".to_owned(), symbol)
                .unwrap();
            writer
                .add_user_metadata("market_definition".to_owned(), def_json)
                .unwrap();

            let mut book = KalshiLocalBook::default();
            let init_bids = parse_price_qty_pairs(
                &[
                    ["0.7890", "500.00"],
                    ["0.7895", "320.50"],
                    ["0.7900", "150.25"],
                ],
                false,
            )
            .unwrap();
            let init_asks = parse_price_qty_pairs(
                &[
                    ["0.7905", "180.00"],
                    ["0.7910", "260.75"],
                    ["0.7915", "400.00"],
                ],
                false,
            )
            .unwrap();
            book.apply_snapshot_levels(init_bids, init_asks, start_ns);
            let (bids, asks) = book.snapshot_levels();

            let mut seq: i64 = 1;
            let mut push = |ts: i64, src_seq: i64, payload: KalshiPayload| {
                let row = KalshiEventRow {
                    source_sequence: Some(src_seq),
                    exchange_clock: None,
                    timestamp_ns: ts,
                    event_timestamp_ns: Some(ts),
                    received_timestamp_ns: ts + 1_200_000,
                    ticker: ticker.to_owned(),
                    symbol: symbol.to_owned(),
                    payload,
                };
                let kind = if matches!(row.payload, KalshiPayload::Snapshot { .. }) {
                    VENUE_SNAPSHOT
                } else {
                    0
                };
                writer.append(row.into_avro_value(seq, kind)).unwrap();
                seq += 1;
            };

            push(start_ns, 1, KalshiPayload::Snapshot { bids, asks });

            let deltas: &[(i64, Side, i64, i64)] = &[
                (2, Side::Buy, 7900, 4975),    // 0.7900 bid -> 200.00
                (4, Side::Sell, 7905, -5500),  // 0.7905 ask -> 125.00
                (6, Side::Buy, 7902, 8550),    // new best bid 0.7902 -> 85.50
                (9, Side::Sell, 7905, -12500), // remove 0.7905 ask
                (11, Side::Sell, 7906, 14025), // new best ask 0.7906 -> 140.25
                (14, Side::Buy, 7902, -3550),  // 0.7902 bid -> 50.00
                (18, Side::Buy, 7903, 11000),  // new best bid 0.7903 -> 110.00
                (22, Side::Sell, 7906, 6000),  // 0.7906 ask -> 200.25
                (26, Side::Buy, 7903, -4000),  // 0.7903 bid -> 70.00
            ];
            let trades: &[(i64, Side, f64, f64, &str)] = &[
                (5, Side::Buy, 0.7905, 55.0, "perp-t-1"),
                (10, Side::Buy, 0.7905, 125.0, "perp-t-2"),
                (15, Side::Sell, 0.7902, 35.5, "perp-t-3"),
                (27, Side::Sell, 0.7903, 40.0, "perp-t-4"),
            ];
            let mut src_seq = 2_i64;
            for sec in 1..=29_i64 {
                let ts = start_ns + sec * 1_000_000_000;
                for &(s, side, price_ticks, delta_lots) in deltas {
                    if s == sec {
                        let change = book
                            .apply_delta(side, price_ticks, delta_lots, ts)
                            .unwrap()
                            .unwrap();
                        push(
                            ts,
                            src_seq,
                            KalshiPayload::L2Update {
                                changes: vec![change],
                            },
                        );
                        src_seq += 1;
                    }
                }
                for &(s, side, price, size, tid) in trades {
                    if s == sec {
                        push(
                            ts + 300_000_000,
                            src_seq,
                            KalshiPayload::Trade {
                                side,
                                price,
                                size,
                                trade_id: tid.to_owned(),
                                extra: KalshiTradeExtra {
                                    is_block_trade: Some(false),
                                },
                            },
                        );
                        src_seq += 1;
                    }
                }
            }
            writer.flush().unwrap();
        }
    }
}
