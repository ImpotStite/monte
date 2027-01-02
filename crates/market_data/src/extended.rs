//! Extended Exchange public market data recorder.
//!
//! For each recorded market (`MARKET_DATA_RECORDED_INSTRUMENTS`, native names
//! such as `BTC-USD` or `BTCSPOT-USD`), the recorder opens three WebSocket
//! streams on Extended:
//!
//! 1. Full order book (`/stream.extended.exchange/v1/orderbooks/{market}`):
//!    100 ms push cadence, full depth, initial + 1-minute `SNAPSHOT`s and
//!    `DELTA`s carrying absolute level size `c`.
//! 2. Best bid & ask (`/stream.extended.exchange/v1/orderbooks/{market}?depth=1`):
//!    10 ms push cadence, top-of-book `SNAPSHOT`s.
//! 3. Public trades (`/stream.extended.exchange/v1/publicTrades/{market}`):
//!    real-time taker trades (skipping the historical backlog sent on connect).
//!
//! [`ExtendedBookMerger`] merges the 10 ms BBO stream into the 100 ms full
//! depth book in between full-book updates while keeping the authoritative
//! full-book state separately so every fresh 100 ms update reconciles any
//! touched levels with zero drift. Both the Avro archive and the NATS live
//! stream receive the same `LevelPayload` (`Snapshot`, `L2Update`, `Trade`),
//! guaranteeing live == replay parity.

use crate::avro_files::require_segment_spool;
use crate::background_avro_writer::{BackgroundAvroWriter, WriterQueue};
use crate::events::ConnectionLog;
use crate::level_events::{Level, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, now_timestamp_ns, optional_long_value,
    parse_decimal_f64, parse_segment_duration_env, run_seconds_env, timestamp_ms_to_ns,
};
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, Handled, RateLimited, ReadyFrames, ReceiveClock, RecorderWebSocket,
    Session, bail_lost, connect_websocket, reconnect_after, record_connections_with, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{SinkExt, StreamExt, future::try_join_all};
use monte_core::Side;
use monte_venues::extended::{self, MarketDefinition, MarketKind};
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc};
use tokio::sync::Semaphore;
use tokio::time::{Duration, Instant, interval, sleep_until, timeout};
use tokio_tungstenite::tungstenite::{
    Error as WsError, Message,
    client::IntoClientRequest,
    http::{HeaderName, HeaderValue},
};

const VENUE_LABEL: &str = "Extended";
const EXTENDED_DATA_DIR_NAME: &str = "extended";
/// How long one attempt to open a stream may take. No ping is answered before
/// all of a market's streams are open, and Extended closes a stream after 16 s
/// without an answer, so a stalled attempt and its retry must fit well within
/// that.
const CONNECT_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 5 });
const CONNECT_ATTEMPTS: usize = 2;
/// How many markets may open their three streams at a time.
const MARKETS_CONNECTING: usize = 5;

use crate::extended_merger::{ExtendedBookMerger, MergeOutcome};

#[derive(Clone, Debug)]
struct ExtendedTradeExtra {
    batch_event_ts_ns: i64,
    batch_start: bool,
    trade_type: String,
}

impl TradeExtra for ExtendedTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            ("tradeType".to_owned(), Value::String(self.trade_type)),
            ("batchStart".to_owned(), Value::Boolean(self.batch_start)),
        ]
    }

    fn starts_batch(&self) -> bool {
        self.batch_start
    }

    fn is_book_trade(&self) -> bool {
        self.trade_type == "TRADE"
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market: String,
}

fn recorded_market_names() -> Result<Vec<String>> {
    let mut names = Vec::new();
    for RecordedMarket { market } in load_recorded::<RecordedMarket>()? {
        ensure!(!market.trim().is_empty(), "empty Extended market name");
        ensure!(
            !names.contains(&market),
            "Extended market {market} is listed twice"
        );
        names.push(market);
    }
    Ok(names)
}

#[derive(Clone, Debug)]
struct Config {
    ws_url: String,
    data_dir: PathBuf,
    segment_duration: Option<Duration>,
    avro_codec: AvroCodecChoice,
    run_seconds: Option<Duration>,
    markets: Vec<MarketDefinition>,
}

impl Config {
    async fn from_env() -> Result<Self> {
        require_segment_spool()?;
        let data_dir = market_data_root_env().join(EXTENDED_DATA_DIR_NAME);
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let run_seconds = run_seconds_env()?;
        let rest_url = env_var_any(&["EXTENDED_REST_URL"])
            .unwrap_or_else(|| extended::DEFAULT_REST_URL.to_owned());
        let ws_url = env_var_any(&["EXTENDED_WS_URL"])
            .unwrap_or_else(|| extended::DEFAULT_WS_URL.to_owned());
        let market_names = recorded_market_names()?;
        if market_names.is_empty() {
            bail!("Extended recorded instruments list is empty");
        }
        let markets = extended::fetch_definitions(&rest_url, &market_names)
            .await
            .map_err(|err| anyhow!("resolve Extended markets: {err}"))?;
        Ok(Self {
            ws_url,
            data_dir,
            segment_duration,
            avro_codec,
            run_seconds,
            markets,
        })
    }
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/extended_market_event.avsc"))
            .context("failed to parse Extended Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamKind {
    FullBook,
    Bbo,
    Trades,
}

impl StreamKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::FullBook => "full",
            Self::Bbo => "bbo",
            Self::Trades => "trades",
        }
    }

    fn url(self, ws_base: &str, market_name: &str) -> String {
        let base = ws_base.trim_end_matches('/');
        match self {
            Self::FullBook => {
                format!("{base}/stream.extended.exchange/v1/orderbooks/{market_name}")
            }
            Self::Bbo => {
                format!("{base}/stream.extended.exchange/v1/orderbooks/{market_name}?depth=1")
            }
            Self::Trades => {
                format!("{base}/stream.extended.exchange/v1/publicTrades/{market_name}")
            }
        }
    }
}

/// One market, recorded over its own three streams. They feed one book, so
/// losing any of them replaces all three, but no other market's.
struct MarketRuntime {
    definition: MarketDefinition,
    ws_url: String,
    /// Shared by every market, to limit how many connect at a time.
    connecting: Arc<Semaphore>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    merger: ExtendedBookMerger,
    sequence_number: i64,
    last_trade_id: Option<u64>,
    /// When the first trades stream connected. Trades from well before it are
    /// history; later ones a reconnect missed.
    first_connect_ms: Option<i64>,
    last_received_ns: i64,
    last_flushed_received_ns: i64,
}

struct StreamConn {
    kind: StreamKind,
    ws: RecorderWebSocket,
    clock: ReceiveClock,
    last_rx: Instant,
    /// It still worked `HEALTHY_AFTER` after it opened; see
    /// [`MarketRuntime::handle_ws_frame`].
    healthy: bool,
}

struct App {
    run_seconds: Option<Duration>,
    markets: Vec<MarketRuntime>,
}

/// Open the stream at `url`, trying again if an attempt stalls. Also returns
/// when the successful attempt started, in Unix milliseconds.
async fn open_stream(url: &str) -> Result<(i64, RecorderWebSocket, ReceiveClock)> {
    for attempt in 1..=CONNECT_ATTEMPTS {
        let mut req = url
            .into_client_request()
            .with_context(|| format!("build WS request for {url}"))?;
        req.headers_mut().insert(
            HeaderName::from_static("user-agent"),
            HeaderValue::from_static(extended::USER_AGENT),
        );
        let connect_time_ms = now_timestamp_ns()? / 1_000_000;
        match timeout(CONNECT_LIMIT, connect_websocket(req)).await {
            // Wait out the rate-limit window here: a restart would forget
            // `last_trade_id`, and with it the trades to recover.
            Ok(Err(WsError::Http(response))) if response.status().as_u16() == 429 => {
                return Err(anyhow::Error::new(RateLimited(format!(
                    "Extended refused {url}: too many requests (HTTP 429)"
                ))));
            }
            Ok(opened) => {
                let (ws, clock) = opened.with_context(|| format!("connect Extended WS {url}"))?;
                return Ok((connect_time_ms, ws, clock));
            }
            Err(_) => eprintln!(
                "Extended WS {url} not open after {CONNECT_LIMIT:?} (attempt {attempt}/{CONNECT_ATTEMPTS})"
            ),
        }
    }
    bail_lost!("connect Extended WS {url}: timed out {CONNECT_ATTEMPTS} times")
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("extended-market-data-writer");
        let publisher_session_id = new_publisher_session_id("extended");
        let connecting = Arc::new(Semaphore::new(MARKETS_CONNECTING));
        let markets = config
            .markets
            .into_iter()
            .map(|definition| {
                let kind_str = definition.kind.as_str();
                let live = LiveBatcher::new(
                    publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        extended::VENUE,
                        definition.symbol(),
                        Some(kind_str),
                        &publisher_session_id,
                    ),
                );
                let writer = new_background_writer(
                    schema,
                    config.avro_codec.codec(),
                    config.data_dir.clone(),
                    &definition,
                    recording_start_ns,
                    config.segment_duration,
                )?;
                Ok(MarketRuntime {
                    definition,
                    ws_url: config.ws_url.clone(),
                    connecting: connecting.clone(),
                    live,
                    writer,
                    merger: ExtendedBookMerger::new(),
                    sequence_number: 0,
                    last_trade_id: None,
                    first_connect_ms: None,
                    last_received_ns: 0,
                    last_flushed_received_ns: 0,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            run_seconds: config.run_seconds,
            markets,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    /// Record every market, each reconnecting on its own, until the recorder
    /// stops or one market gives up. That stops them all: a market that quietly
    /// went unrecorded would be missed.
    async fn run_loop(&mut self) -> Result<()> {
        let run_seconds = self.run_seconds;
        try_join_all(
            self.markets
                .iter_mut()
                .map(|market| market.run(run_seconds)),
        )
        .await?;
        Ok(())
    }

    fn flush_live(&mut self) -> Result<()> {
        for market in &mut self.markets {
            market.flush_live()?;
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        let mut first_err = None;
        for market in &mut self.markets {
            if let Err(err) = market.writer.close()
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl MarketRuntime {
    async fn run(&mut self, run_seconds: Option<Duration>) -> Result<()> {
        let name = self.definition.market_name.clone();
        let steps = (Self::connect_in_turn, Self::record, Self::forget_book);
        let logged = ConnectionLog::for_market("extended", &name);
        record_connections_with(logged, run_seconds, self, (), steps)
            .await
            .with_context(|| format!("Extended {name} recording ended"))
    }

    /// Wait `delay`, if reconnecting, then for a turn, then connect. Waiting for
    /// a turn is no part of the attempt: it neither times out nor uses up a
    /// reconnect. Nor does a market hold a turn during its `delay`.
    async fn connect_in_turn(
        &mut self,
        (): &mut (),
        delay: Option<Duration>,
    ) -> Result<Vec<StreamConn>> {
        tokio::time::sleep(delay.unwrap_or_default()).await;
        let connecting = self.connecting.clone();
        let _turn = connecting.acquire().await?;
        match delay {
            None => self.connect().await,
            Some(_) => reconnect_after(Duration::ZERO, self.connect()).await,
        }
    }

    /// Open the market's three streams, together to finish before Extended
    /// closes the first; see `CONNECT_LIMIT`.
    async fn connect(&mut self) -> Result<Vec<StreamConn>> {
        let opening = [StreamKind::FullBook, StreamKind::Bbo, StreamKind::Trades].map(|kind| {
            let url = kind.url(&self.ws_url, &self.definition.market_name);
            async move {
                let (connect_time_ms, ws, clock) = open_stream(&url).await?;
                let conn = StreamConn {
                    kind,
                    ws,
                    clock,
                    last_rx: Instant::now(),
                    healthy: false,
                };
                Ok::<_, anyhow::Error>((connect_time_ms, conn))
            }
        });
        let mut conns = Vec::with_capacity(3);
        for (connect_time_ms, conn) in try_join_all(opening).await? {
            if conn.kind == StreamKind::Trades {
                self.first_connect_ms.get_or_insert(connect_time_ms);
            }
            conns.push(conn);
        }
        Ok(conns)
    }

    /// Record from the streams until one is lost or the recorder stops.
    async fn record(
        &mut self,
        mut conns: Vec<StreamConn>,
        (): &mut (),
        (shutdown, stop_at, health): Session<'_>,
    ) -> Result<()> {
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut snapshot_tick = skip_interval(Duration::from_secs(60));
        let mut ping_tick = skip_interval(Duration::from_secs(20));
        let mut silence_tick = skip_interval(Duration::from_secs(5));
        let mut poll_offset: usize = 0;

        loop {
            let next_frame = std::future::poll_fn(|cx| {
                let len = conns.len();
                for i in 0..len {
                    let idx = (poll_offset + i) % len;
                    if let std::task::Poll::Ready(msg) = conns[idx].ws.poll_next_unpin(cx) {
                        poll_offset = (idx + 1) % len;
                        return std::task::Poll::Ready((idx, msg));
                    }
                }
                std::task::Poll::Pending
            });

            tokio::select! {
                biased;
                _ = shutdown.recv() => {
                    return Ok(());
                }
                _ = async {
                    if let Some(deadline) = stop_at {
                        sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    return Ok(());
                }
                _ = rotate_tick.tick() => {
                    let now_ns = now_timestamp_ns()?;
                    self.writer.close_expired(now_ns)?;
                }
                _ = snapshot_tick.tick() => {
                    let now_ns = now_timestamp_ns()?;
                    if let Some((bids, asks)) = self.merger.snapshot() {
                        self.record_snapshot(now_ns, bids, asks)?;
                    }
                    self.flush_live()?;
                }
                _ = ping_tick.tick() => {
                    for conn in &mut conns {
                        conn.ws.send(Message::Ping(Vec::new().into())).await.with_context(|| {
                            format!(
                                "send Extended ping on {} {}",
                                self.definition.market_name,
                                conn.kind.as_str()
                            )
                        })?;
                    }
                }
                _ = silence_tick.tick() => {
                    let now = Instant::now();
                    for conn in &conns {
                        if now.duration_since(conn.last_rx) > DEFAULT_SILENCE_LIMIT {
                            bail_lost!(
                                "Extended {} {} stream silent for {:?}",
                                self.definition.market_name,
                                conn.kind.as_str(),
                                now.duration_since(conn.last_rx)
                            );
                        }
                    }
                }
                (conn_idx, first_msg) = next_frame => {
                    // The streams are healthy only once each is: one that keeps
                    // dying must not reconnect forever behind the busy ones.
                    // Until this one is, look at the others; it is last to
                    // turn healthy if they all are.
                    let others_healthy = !conns[conn_idx].healthy
                        && conns
                            .iter()
                            .enumerate()
                            .all(|(idx, conn)| idx == conn_idx || conn.healthy);
                    let conn = &mut conns[conn_idx];
                    let received_ns = conn.clock.last_read_ns();
                    conn.last_rx = Instant::now();
                    let kind = conn.kind;

                    let handled = self
                        .handle_ws_frame(conn, kind, first_msg, received_ns)
                        .await?;
                    health.note_lane(handled, &mut conn.healthy, others_healthy);

                    // Drain any remaining buffered frames from the same socket read so they
                    // share one NATS envelope.
                    let mut ready = ReadyFrames::new();
                    while let Some(frame) = ready.next(&mut conn.ws, &conn.clock) {
                        conn.last_rx = Instant::now();
                        let handled = self
                            .handle_ws_frame(
                                conn,
                                kind,
                                frame.message,
                                frame.received_ns,
                            )
                            .await?;
                        health.note_lane(handled, &mut conn.healthy, others_healthy);
                    }
                    self.flush_live()?;
                }
            }
        }
    }

    /// Archive and publish the whole book as the recorder holds it at `now_ns`.
    fn record_snapshot(&mut self, now_ns: i64, bids: Vec<Level>, asks: Vec<Level>) -> Result<()> {
        let now_ns = now_ns
            .max(self.last_received_ns)
            .max(self.last_flushed_received_ns.saturating_add(1));
        record_event(
            self,
            StreamKind::FullBook,
            None,
            now_ns,
            None,
            now_ns,
            LevelPayload::Snapshot { bids, asks },
        )
    }

    /// Forget the book the lost streams built, if any: an empty `Snapshot`,
    /// published at once, until new streams seed it. The last trade ID stays,
    /// so trades the venue resends are not repeated.
    fn forget_book(&mut self) -> Result<Vec<WriterQueue>> {
        if self.merger.reset() {
            self.record_snapshot(now_timestamp_ns()?, Vec::new(), Vec::new())?;
        }
        self.flush_live()?;
        Ok(vec![self.writer.rotation_queue()])
    }

    /// Handle one frame, and return what it says of the stream's health. A full
    /// book must send book messages, as it does at least every minute. A quiet
    /// market's touch and trades can send nothing for longer, so any frame
    /// counts for those, an answered ping included.
    async fn handle_ws_frame(
        &mut self,
        conn: &mut StreamConn,
        kind: StreamKind,
        msg: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
        received_ns: i64,
    ) -> Result<Handled> {
        let control = match kind {
            StreamKind::FullBook => Handled::Control,
            StreamKind::Bbo | StreamKind::Trades => Handled::MarketData,
        };
        let market_name = self.definition.market_name.clone();
        match msg {
            None => bail_lost!("Extended {market_name} {} stream ended", kind.as_str()),
            Some(Err(err)) => Err(err)
                .with_context(|| format!("Extended {market_name} {} WS error", kind.as_str())),
            Some(Ok(Message::Close(frame))) => {
                bail_lost!(
                    "Extended {market_name} {} WS closed: {frame:?}",
                    kind.as_str()
                )
            }
            Some(Ok(Message::Ping(payload))) => {
                conn.ws
                    .send(Message::Pong(payload))
                    .await
                    .with_context(|| {
                        format!("send pong on Extended {market_name} {}", kind.as_str())
                    })?;
                Ok(control)
            }
            Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => Ok(control),
            Some(Ok(Message::Text(text))) => {
                self.handle_text_message(kind, text.as_str(), received_ns)?;
                Ok(Handled::MarketData)
            }
            Some(Ok(Message::Binary(bytes))) => {
                let text = std::str::from_utf8(&bytes).with_context(|| {
                    format!(
                        "non-UTF-8 binary frame on Extended {market_name} {}",
                        kind.as_str()
                    )
                })?;
                self.handle_text_message(kind, text, received_ns)?;
                Ok(Handled::MarketData)
            }
        }
    }

    fn handle_text_message(
        &mut self,
        kind: StreamKind,
        text: &str,
        received_ns: i64,
    ) -> Result<()> {
        let market = self;
        match kind {
            StreamKind::FullBook => {
                let msg: WsBookEnvelope = serde_json::from_str(text)
                    .with_context(|| format!("parse Extended full book message: {text}"))?;
                let venue_ts_ns = timestamp_ms_to_ns(VENUE_LABEL, msg.ts)?;
                let seq = msg.seq;
                let outcome = match msg.msg_type.as_str() {
                    "SNAPSHOT" => {
                        let bids = parse_levels(&msg.data.b)?;
                        let asks = parse_levels(&msg.data.a)?;
                        market.merger.apply_full_snapshot(seq, msg.ts, bids, asks)
                    }
                    "DELTA" => {
                        let bid_deltas = parse_deltas(&msg.data.b)?;
                        let ask_deltas = parse_deltas(&msg.data.a)?;
                        market
                            .merger
                            .apply_full_delta(seq, msg.ts, &bid_deltas, &ask_deltas)
                    }
                    other => {
                        bail!("unexpected Extended book message type {other:?}");
                    }
                };
                match outcome {
                    MergeOutcome::None => Ok(()),
                    MergeOutcome::Snapshot { bids, asks } => record_event(
                        market,
                        kind,
                        Some(seq as i64),
                        venue_ts_ns,
                        None,
                        received_ns,
                        LevelPayload::Snapshot { bids, asks },
                    ),
                    MergeOutcome::L2Update { changes } => record_event(
                        market,
                        kind,
                        Some(seq as i64),
                        venue_ts_ns,
                        None,
                        received_ns,
                        LevelPayload::L2Update { changes },
                    ),
                    MergeOutcome::SequenceGap { expected, got } => {
                        // Emit empty-snapshot unseed marker so live & replay hold the feed
                        // invalid until a new connection brings a fresh snapshot.
                        record_event(
                            market,
                            kind,
                            Some(seq as i64),
                            venue_ts_ns,
                            None,
                            received_ns,
                            LevelPayload::Snapshot {
                                bids: Vec::new(),
                                asks: Vec::new(),
                            },
                        )?;
                        bail_lost!(
                            "Extended {} full book sequence gap: expected {expected}, got {got}",
                            market.definition.market_name
                        );
                    }
                }
            }
            StreamKind::Bbo => {
                let msg: WsBookEnvelope = serde_json::from_str(text)
                    .with_context(|| format!("parse Extended BBO message: {text}"))?;
                anyhow::ensure!(
                    msg.msg_type == "SNAPSHOT",
                    "unexpected Extended BBO message type {:?} for {}",
                    msg.msg_type,
                    market.definition.market_name
                );
                let venue_ts_ns = timestamp_ms_to_ns(VENUE_LABEL, msg.ts)?;
                let best_bid = msg.data.b.first().map(parse_single_level).transpose()?;
                let best_ask = msg.data.a.first().map(parse_single_level).transpose()?;
                match market
                    .merger
                    .apply_bbo_snapshot(msg.seq, msg.ts, best_bid, best_ask)
                {
                    MergeOutcome::None => Ok(()),
                    MergeOutcome::L2Update { changes } => record_event(
                        market,
                        kind,
                        Some(msg.seq as i64),
                        venue_ts_ns,
                        None,
                        received_ns,
                        LevelPayload::L2Update { changes },
                    ),
                    MergeOutcome::Snapshot { .. } | MergeOutcome::SequenceGap { .. } => {
                        unreachable!("BBO never returns Snapshot or SequenceGap")
                    }
                }
            }
            StreamKind::Trades => {
                let msg: WsTradesEnvelope = serde_json::from_str(text)
                    .with_context(|| format!("parse Extended trades message: {text}"))?;
                let event_ts_ns = msg
                    .ts
                    .map(|ts| timestamp_ms_to_ns(VENUE_LABEL, ts))
                    .transpose()?;
                let seq = msg.seq;
                let mut latest = None;
                let mut trades = msg.data;
                retain_fresh_trades(&mut trades, &mut market.last_trade_id);
                for trade in trades {
                    let history = |first_ms| trade.t_ms + 2_000 < first_ms;
                    if seq == 1 && market.first_connect_ms.is_some_and(history) {
                        continue;
                    }
                    let side = match trade.side.as_str() {
                        "BUY" => Side::Buy,
                        "SELL" => Side::Sell,
                        other => bail!("unknown Extended trade side {other:?}"),
                    };
                    let price = parse_decimal_f64(VENUE_LABEL, &trade.price, "trade price")?;
                    let size = parse_decimal_f64(VENUE_LABEL, &trade.qty, "trade qty")?;
                    if !(price > 0.0 && size > 0.0) {
                        continue;
                    }
                    let trade_ts_ns = timestamp_ms_to_ns(VENUE_LABEL, trade.t_ms)?;
                    // Even non-book trades set the envelope time. They are absent
                    // from NATS updates, so the parser cannot recover it from prints.
                    let batch_start = latest.is_none();
                    let newest = (trade.id, trade_ts_ns);
                    let highest = latest.unwrap_or(newest).max(newest);
                    latest = Some(highest);
                    record_event(
                        market,
                        kind,
                        Some(seq as i64),
                        trade_ts_ns,
                        event_ts_ns,
                        received_ns,
                        LevelPayload::Trade {
                            side,
                            price,
                            size,
                            trade_id: trade.id.to_string(),
                            extra: ExtendedTradeExtra {
                                batch_start,
                                batch_event_ts_ns: highest.1,
                                trade_type: trade.trade_type,
                            },
                        },
                    )?;
                }
                Ok(())
            }
        }
    }

    fn flush_live(&mut self) -> Result<()> {
        self.live.flush();
        self.last_flushed_received_ns = self.last_flushed_received_ns.max(self.last_received_ns);
        self.writer.release()
    }
}

/// Compare every ID with the high-water mark from *before* the message.
/// Advancing it between entries would drop valid trades in a descending batch.
fn retain_fresh_trades(trades: &mut Vec<WsTrade>, last: &mut Option<u64>) {
    let previous = *last;
    let mut seen = std::collections::HashSet::new();
    let multiple = trades.len() > 1;
    trades.retain(|trade| {
        if previous.is_some_and(|id| trade.id <= id) || (multiple && !seen.insert(trade.id)) {
            return false;
        }
        *last = Some(last.map_or(trade.id, |id| id.max(trade.id)));
        true
    });
}

fn record_event(
    market: &mut MarketRuntime,
    kind: StreamKind,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    event_timestamp_ns: Option<i64>,
    received_ns: i64,
    payload: LevelPayload<ExtendedTradeExtra>,
) -> Result<()> {
    // Enforce monotonic receive timestamps across the 3 concurrent WebSocket streams of a market,
    // and strictly advance past the previous flushed envelope so live NATS and Avro replay share
    // identical packet boundaries.
    let received_ns = received_ns
        .max(market.last_received_ns)
        .max(market.last_flushed_received_ns.saturating_add(1));
    market.last_received_ns = received_ns;

    if payload.starts_trade_batch() {
        market.live.mark_raw_trade_batch(received_ns);
    }
    let live_event_ts_ns = match &payload {
        LevelPayload::Trade { extra, .. } => extra.batch_event_ts_ns,
        _ => timestamp_ns,
    };
    let live_updates = payload.live_batch_updates(timestamp_ns);
    let seq = market
        .live
        .add(live_event_ts_ns, received_ns, source_sequence, live_updates);
    market.sequence_number = seq;

    let market_type = market.definition.kind.as_str().to_owned();
    let market_name = market.definition.market_name.clone();
    let source_stream = kind.as_str().to_owned();

    market.writer.hold_with(received_ns, move || {
        let event_type = payload.event_type();
        let payload_val = payload.to_avro();
        Value::Record(vec![
            ("eventType".to_owned(), event_type),
            ("sequenceNumber".to_owned(), Value::Long(seq)),
            (
                "sourceSequence".to_owned(),
                optional_long_value(source_sequence),
            ),
            ("timestampNs".to_owned(), Value::Long(timestamp_ns)),
            (
                "eventTimestampNs".to_owned(),
                optional_long_value(event_timestamp_ns),
            ),
            ("receivedTimestampNs".to_owned(), Value::Long(received_ns)),
            ("marketType".to_owned(), Value::String(market_type)),
            ("marketName".to_owned(), Value::String(market_name)),
            ("sourceStream".to_owned(), Value::String(source_stream)),
            ("payload".to_owned(), payload_val),
        ])
    });
    Ok(())
}

fn new_background_writer(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    definition: &MarketDefinition,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    let kind_dir = match definition.kind {
        MarketKind::Perp => "perp",
        MarketKind::Spot => "spot",
    };
    let def_json = serde_json::to_string(definition)
        .context("serialize Extended MarketDefinition for Avro header")?;
    RotatingAvroWriter::spawn(
        "extended-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(kind_dir).join("events"),
            market_dir: definition.market_dir(),
            metadata: vec![
                ("dataset_kind".to_owned(), "events".to_owned()),
                ("exchange".to_owned(), "extended".to_owned()),
                ("market_type".to_owned(), kind_dir.to_owned()),
                ("market_name".to_owned(), definition.market_name.clone()),
                ("instrument".to_owned(), definition.instrument.clone()),
                ("market_definition".to_owned(), def_json),
                ("schema_version".to_owned(), "v1".to_owned()),
            ],
            recording_start_ns,
            segment_duration,
            label: VENUE_LABEL,
        },
    )
}

#[derive(Deserialize)]
struct WsBookEnvelope {
    #[serde(rename = "type")]
    msg_type: String,
    ts: i64,
    seq: u64,
    data: WsBookData,
}

#[derive(Deserialize)]
struct WsBookData {
    #[serde(default)]
    b: Vec<WsLevel>,
    #[serde(default)]
    a: Vec<WsLevel>,
}

#[derive(Deserialize)]
struct WsLevel {
    p: String,
    q: String,
    #[serde(default)]
    c: Option<String>,
}

#[derive(Deserialize)]
struct WsTradesEnvelope {
    #[serde(default)]
    ts: Option<i64>,
    seq: u64,
    #[serde(default)]
    data: Vec<WsTrade>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "i")]
    id: u64,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "tT")]
    trade_type: String,
    #[serde(rename = "T")]
    t_ms: i64,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    qty: String,
}

fn parse_single_level(lvl: &WsLevel) -> Result<Level> {
    let price = parse_decimal_f64(VENUE_LABEL, &lvl.p, "book price")?;
    let size = parse_decimal_f64(VENUE_LABEL, &lvl.q, "book qty")?;
    Ok(Level { price, size })
}

fn parse_levels(levels: &[WsLevel]) -> Result<Vec<Level>> {
    levels.iter().map(parse_single_level).collect()
}

fn parse_deltas(levels: &[WsLevel]) -> Result<Vec<(f64, f64, Option<f64>)>> {
    levels
        .iter()
        .map(|lvl| {
            let price = parse_decimal_f64(VENUE_LABEL, &lvl.p, "delta price")?;
            let dq = parse_decimal_f64(VENUE_LABEL, &lvl.q, "delta q")?;
            let abs_c = lvl
                .c
                .as_deref()
                .map(|c| parse_decimal_f64(VENUE_LABEL, c, "delta c"))
                .transpose()?;
            Ok((price, dq, abs_c))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level_events::LevelChange;

    #[test]
    fn descending_batches_keep_unseen_ids_in_exchange_order() {
        let trade = |id| WsTrade {
            id,
            side: "BUY".into(),
            trade_type: "TRADE".into(),
            t_ms: 1,
            price: "10".into(),
            qty: "1".into(),
        };
        let mut last = Some(8);
        let mut trades = vec![trade(12), trade(9), trade(12), trade(8), trade(10)];
        retain_fresh_trades(&mut trades, &mut last);
        assert_eq!(trades.iter().map(|t| t.id).collect::<Vec<_>>(), [12, 9, 10]);
        assert_eq!(last, Some(12));
        retain_fresh_trades(&mut trades, &mut last);
        assert!(trades.is_empty());
    }

    #[test]
    fn raw_batches_keep_message_boundaries_and_filter_non_book_trades() {
        use crate::test_env::{archived_rows, replay_recent, segment_files, with_recorder_env};
        use serde_json::json;

        let (nats_url, payloads) = crate::test_env::capturing_nats();
        let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
        with_recorder_env::<serde_json::Value>("extended_trade_batches", &[], &env, |root| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/extended_market_event.avsc")).unwrap(),
            ));
            let config = Config {
                ws_url: String::new(),
                data_dir: root.join("extended"),
                segment_duration: Some(Duration::from_secs(900)),
                avro_codec: AvroCodecChoice::Null,
                run_seconds: None,
                markets: vec![MarketDefinition {
                    schema_version: extended::DEFINITION_SCHEMA_VERSION,
                    instrument: "EXTENDED.BTCUSDCP".into(),
                    market_name: "BTC-USD".into(),
                    kind: MarketKind::Perp,
                    base: "BTC".into(),
                    quote: "USDC".into(),
                    asset_precision: 5,
                    collateral_precision: 6,
                    size_step: "0.00001".into(),
                    price_tick: "0.1".into(),
                    min_order_size: "0.0001".into(),
                    max_limit_order_value: None,
                    category: None,
                }],
            };
            let mut app = App::from_config(config, schema).unwrap();
            let now = now_timestamp_ns().unwrap();
            let base_ms = now / 1_000_000 - 100;
            let trade = |i: u64, kind: &str| {
                json!({
                    "i": i, "p": i.to_string(), "q": "1", "S": "BUY", "tT": kind, "T": base_ms + i as i64
                })
            };
            for message in [
                json!({"seq":1,"data":[trade(12,"TRADE"),trade(9,"TRADE"),trade(11,"TRADE")]}),
                json!({"seq":2,"data":[trade(15,"LIQUIDATION"),trade(14,"TRADE"),trade(12,"TRADE"),trade(13,"TRADE")]}),
            ] {
                app.markets[0]
                    .handle_text_message(StreamKind::Trades, &message.to_string(), now)
                    .unwrap();
            }
            let live = &app.markets[0].live;
            let wire =
                crate::live_publish::encode_live_updates(live.pending_updates().unwrap()).unwrap();
            let raw: Vec<serde_json::Value> = serde_json::from_str(&wire).unwrap();
            let ids: Vec<_> = raw.iter().map(|row| row["trade_id"].as_str()).collect();
            assert_eq!(
                ids,
                [
                    None,
                    Some("12"),
                    Some("9"),
                    Some("11"),
                    None,
                    Some("14"),
                    Some("13")
                ]
            );
            app.flush_live().unwrap();

            // A final message containing only filtered rows also sets the time.
            for message in [
                json!({"seq":3,"data":[trade(16,"TRADE")]}),
                json!({"seq":4,"data":[trade(18,"LIQUIDATION"),trade(17,"LIQUIDATION")]}),
            ] {
                app.markets[0]
                    .handle_text_message(StreamKind::Trades, &message.to_string(), now + 1)
                    .unwrap();
            }
            app.flush_live().unwrap();
            app.close_writers().unwrap();
            let published = crate::test_env::captured_envelopes(&payloads, "EXTENDED.BTCUSDCP", 2);
            for (envelope, id) in published.iter().zip([15, 18]) {
                let expected = Some(((base_ms + id) * 1_000_000) as u64);
                assert_eq!(envelope.meta.event_ts_ns, expected);
                assert_eq!(envelope.meta.normalized_ts_ns, expected);
            }

            let files = segment_files(&root.join("extended/perp/events/BTCUSDCP"));
            let raw = archived_rows(&files[0]);
            let ids: Vec<_> = raw
                .iter()
                .map(|row| row["payload"]["tradeId"].as_str().unwrap())
                .collect();
            assert_eq!(ids, ["12", "9", "11", "15", "14", "13", "16", "18", "17"]);
            let packets = replay_recent(root, "EXTENDED.BTCUSDCP").unwrap();
            assert_eq!(packets.len(), 2);
            for (i, expected) in [vec![9.0, 11.0, 12.0, 13.0, 14.0], vec![16.0]]
                .iter()
                .enumerate()
            {
                for updates in [
                    published[i].packet.as_ref().unwrap().updates(),
                    packets[i].updates(),
                ] {
                    let prices: Vec<_> = updates
                        .iter()
                        .map(|u| u.as_trade_update().unwrap().price)
                        .collect();
                    assert_eq!(&prices, expected);
                }
            }
        });
    }

    fn lvl(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    #[test]
    fn bbo_updates_full_book_between_100ms_ticks_and_reconciles() {
        let mut m = ExtendedBookMerger::new();
        let snap = m.apply_full_snapshot(
            1,
            1000,
            vec![lvl(100.0, 2.0), lvl(99.0, 5.0)],
            vec![lvl(101.0, 3.0), lvl(102.0, 4.0)],
        );
        assert!(matches!(snap, MergeOutcome::Snapshot { .. }));

        // 10ms BBO shows best bid dropped from 100 to 99 (size 4.0) and best ask improved to 100.5.
        let bbo = m.apply_bbo_snapshot(1, 1020, Some(lvl(99.0, 4.0)), Some(lvl(100.5, 1.5)));
        match bbo {
            MergeOutcome::L2Update { changes } => {
                assert!(changes.contains(&LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 0.0,
                }));
                assert!(changes.contains(&LevelChange {
                    side: Side::Buy,
                    price: 99.0,
                    size: 4.0,
                }));
                assert!(changes.contains(&LevelChange {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                }));
            }
            other => panic!("expected L2Update, got {other:?}"),
        }

        // Stale BBO (ts < last_bbo_ts) is ignored.
        assert_eq!(
            m.apply_bbo_snapshot(2, 1010, Some(lvl(100.0, 2.0)), Some(lvl(101.0, 3.0))),
            MergeOutcome::None
        );

        // Next 100ms full delta arrives with ts=1100: 100.5 was cancelled before the 100ms
        // snapshot so the 100ms delta doesn't mention 100.5, only 100.0 -> 0 and 99.0 -> 4.0.
        // Reconciliation must remove the transient 100.5 ask!
        let delta = m.apply_full_delta(
            2,
            1100,
            &[(100.0, -2.0, Some(0.0)), (99.0, -1.0, Some(4.0))],
            &[],
        );
        match delta {
            MergeOutcome::L2Update { changes } => {
                assert_eq!(
                    changes,
                    vec![LevelChange {
                        side: Side::Sell,
                        price: 100.5,
                        size: 0.0,
                    }]
                );
            }
            other => panic!("expected reconciliation L2Update, got {other:?}"),
        }
    }

    #[test]
    fn stale_full_delta_does_not_clobber_newer_bbo() {
        let mut m = ExtendedBookMerger::new();
        m.apply_full_snapshot(
            1,
            1000,
            vec![lvl(100.0, 2.0), lvl(98.0, 1.0)],
            vec![lvl(101.0, 3.0)],
        );
        // BBO at t=1050 moves bid to 100.0 size 0.5.
        let _ = m.apply_bbo_snapshot(1, 1050, Some(lvl(100.0, 0.5)), Some(lvl(101.0, 3.0)));
        // Full delta at t=1030 arrives late: updates 100.0 (skipped) and deeper 98.0 (applied).
        let out = m.apply_full_delta(
            2,
            1030,
            &[(100.0, 0.5, Some(2.5)), (98.0, 1.0, Some(2.0))],
            &[],
        );
        assert_eq!(
            out,
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 98.0,
                    size: 2.0,
                }]
            }
        );
        // Next fresh full delta at t=1100 reconciles 100.0 to full book's 2.5.
        let out2 = m.apply_full_delta(3, 1100, &[], &[]);
        assert_eq!(
            out2,
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 2.5,
                }]
            }
        );
    }

    #[test]
    fn sequence_gap_resets_and_reports_gap() {
        let mut m = ExtendedBookMerger::new();
        m.apply_full_snapshot(1, 1000, vec![lvl(100.0, 1.0)], vec![lvl(101.0, 1.0)]);
        assert_eq!(
            m.apply_full_delta(3, 1100, &[(100.0, 0.0, Some(2.0))], &[]),
            MergeOutcome::SequenceGap {
                expected: 2,
                got: 3
            }
        );
        // After gap, BBO and deltas are ignored until a new full snapshot arrives.
        assert_eq!(
            m.apply_bbo_snapshot(1, 1120, Some(lvl(100.0, 2.0)), Some(lvl(101.0, 1.0))),
            MergeOutcome::None
        );
    }

    fn test_app(root: &std::path::Path, ws_url: String) -> App {
        let market = |base: &str| {
            serde_json::from_value(serde_json::json!({
                "schema_version": extended::DEFINITION_SCHEMA_VERSION,
                "instrument": format!("EXTENDED.{base}USDCP"),
                "market_name": format!("{base}-USD"), "kind": "perp", "base": base,
                "quote": "USDC", "asset_precision": 5, "collateral_precision": 6,
                "size_step": "0.00001", "price_tick": "1", "min_order_size": "0.0001"
            }))
            .unwrap()
        };
        let config = Config {
            ws_url,
            data_dir: root.join("extended"),
            segment_duration: crate::test_env::ONE_SEGMENT,
            avro_codec: AvroCodecChoice::Null,
            run_seconds: None,
            markets: vec![market("BTC"), market("ETH")],
        };
        let schema = Schema::parse_str(include_str!("../schemas/extended_market_event.avsc"));
        App::from_config(config, Box::leak(Box::new(schema.unwrap()))).unwrap()
    }

    /// Connect a two-market recorder to `ws_url`: it opens six streams.
    fn open_six_streams(runtime: &tokio::runtime::Runtime, ws_url: String, test_name: &str) {
        crate::test_env::with_recorder_env::<serde_json::Value>(test_name, &[], &[], |root| {
            let mut app = test_app(root, ws_url);
            let streams = runtime.block_on(async {
                let connecting = app.markets.iter_mut().map(MarketRuntime::connect);
                timeout(Duration::from_secs(20), try_join_all(connecting))
                    .await
                    .expect("connects")
            });
            assert_eq!(streams.unwrap().iter().map(Vec::len).sum::<usize>(), 6);
            app.close_writers().unwrap();
        });
    }

    /// What one stream is sent, by the end of its URL.
    type Script = Vec<(&'static str, Vec<Message>)>;

    /// A venue for [`test_app`]. ETH's three streams are held open, its book
    /// changing every 50 ms. Each session takes BTC's three, outlasts the
    /// healthy threshold if `idle`, sends its script, and closes the stream
    /// `lose` names, if any. The recorder must then drop BTC's others before it
    /// opens the next session's. After the last session every connection is
    /// refused. Also returns how many streams BTC and ETH opened.
    async fn stream_sessions(
        idle: bool,
        sessions: Vec<(Script, Option<&'static str>)>,
    ) -> (String, Arc<[std::sync::atomic::AtomicUsize; 2]>) {
        use std::sync::atomic::Ordering::SeqCst;
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let opened = Arc::new([0, 0].map(std::sync::atomic::AtomicUsize::new));
        let counts = opened.clone();
        tokio::spawn(async move {
            for (script, lose) in sessions {
                let mut streams = std::collections::HashMap::new();
                while streams.len() < 3 || counts[1].load(SeqCst) < 3 {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut path = String::new();
                    #[allow(clippy::result_large_err)]
                    let read_path = |request: &Request, response: Response| {
                        path = request.uri().to_string();
                        Ok(response)
                    };
                    let ws = tokio_tungstenite::accept_hdr_async(stream, read_path);
                    let mut ws = ws.await.unwrap();
                    let name = path.split("/v1/").last().unwrap().to_owned();
                    if name.contains("BTC-USD") {
                        counts[0].fetch_add(1, SeqCst);
                        assert!(streams.insert(name, ws).is_none(), "one stream per URL");
                        continue;
                    }
                    counts[1].fetch_add(1, SeqCst);
                    tokio::spawn(async move {
                        if name == "orderbooks/ETH-USD" {
                            let mut frame = book_frame("SNAPSHOT", 1, "11");
                            for seq in 2.. {
                                if ws.send(frame).await.is_err() {
                                    return;
                                }
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                frame = book_frame("DELTA", seq, &(10 + seq).to_string());
                            }
                        }
                        while let Some(Ok(_)) = ws.next().await {}
                    });
                }
                if idle {
                    tokio::time::sleep(
                        crate::recorder_websocket::HEALTHY_AFTER + Duration::from_millis(300),
                    )
                    .await;
                }
                for (name, messages) in script {
                    for message in messages {
                        streams.get_mut(name).unwrap().send(message).await.unwrap();
                    }
                    // Let the recorder read this stream's before the next's.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if let Some(name) = lose {
                    let mut lost = streams.remove(name).unwrap();
                    let _ = lost.send(Message::Close(None)).await;
                }
                for (_, mut kept) in streams {
                    let dropped = async { while let Some(Ok(_)) = kept.next().await {} };
                    timeout(Duration::from_secs(5), dropped)
                        .await
                        .expect("losing one stream must drop the market's others");
                }
            }
        });
        (url, opened)
    }

    fn book_frame(kind: &str, seq: u64, bid: &str) -> Message {
        let ts = now_timestamp_ns().unwrap() / 1_000_000;
        Message::Text(
            serde_json::json!({
                "type": kind, "ts": ts, "seq": seq,
                "data": {"b": [{"p": bid, "q": "1", "c": "1"}], "a": [{"p": "9000", "q": "1", "c": "1"}]}
            })
            .to_string()
            .into(),
        )
    }

    /// Losing one stream, or a book message, replaces that market's three in
    /// process: it gets an empty book, trades the venue resends are recorded
    /// once, and the segment stays whole. The other market records on over the
    /// streams it had.
    #[test]
    fn a_lost_stream_or_book_message_reconnects_in_process() {
        use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
        use crate::test_env::{
            archived_rows, assert_live_replay_equivalence, captured_envelopes, capturing_nats,
            parity_signals, reconnect_books, run_until_done, segment_files, with_recorder_env,
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let trades = |ids: &[u64]| {
            let ms = now_timestamp_ns().unwrap() / 1_000_000;
            let rows: Vec<_> = ids
                .iter()
                .map(|id| {
                    serde_json::json!({"i": id, "S": "BUY", "tT": "TRADE", "T": ms, "p": "200", "q": "1"})
                })
                .collect();
            let message = serde_json::json!({"ts": ms, "seq": 1, "data": rows});
            Message::Text(message.to_string().into())
        };
        const BTC: &str = "orderbooks/BTC-USD";
        let (nats_url, payloads) = capturing_nats();
        let vars = [
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
            (RECONNECT_LIMIT_ENV, Some("3")),
        ];
        with_recorder_env::<serde_json::Value>("extended_reconnect", &[], &vars, |root| {
            // Built once this holds the environment: old trades are skipped.
            let sessions = vec![
                (
                    vec![
                        (BTC, vec![book_frame("SNAPSHOT", 1, "101")]),
                        ("publicTrades/BTC-USD", vec![trades(&[1, 2])]),
                    ],
                    Some("publicTrades/BTC-USD"),
                ),
                // The first change follows on from the lost book, so only clearing
                // it keeps the change out. The last skips a message.
                (
                    vec![
                        ("publicTrades/BTC-USD", vec![trades(&[3, 2, 1])]),
                        (
                            BTC,
                            vec![
                                book_frame("DELTA", 2, "102"),
                                book_frame("SNAPSHOT", 7, "103"),
                            ],
                        ),
                        // Read, and so published, on its own.
                        (BTC, vec![book_frame("DELTA", 9, "104")]),
                    ],
                    None,
                ),
                (
                    vec![(BTC, vec![book_frame("SNAPSHOT", 1, "105")])],
                    Some(BTC),
                ),
            ];
            let (ws_url, opened) = runtime.block_on(stream_sessions(false, sessions));
            let before = now_timestamp_ns().unwrap() as u64 - 1_000_000_000;
            let app = test_app(root, ws_url);
            let recording = crate::events::recording::Recording::start();
            let error = run_until_done(&runtime, || app.run()).expect_err("gave up");
            let error = format!("{error:#}");
            let logged = recording.take();
            let of = |event: &str| -> Vec<_> {
                logged
                    .iter()
                    .filter(|fields| fields["event"] == event)
                    .map(|fields| fields["symbol"].as_str())
                    .collect()
            };
            // Each says which market, as the other may be fine.
            assert_eq!(of("market_data.feed.dropped"), ["BTC-USD"; 3]);
            assert_eq!(of("market_data.feed.restored"), ["BTC-USD"; 2]);
            assert!(
                error.contains("Extended BTC-USD") && error.contains("gave up after 3 reconnects"),
                "{error}"
            );
            let opened = [0, 1].map(|i| opened[i].load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(opened, [9, 3], "BTC and ETH streams");

            let events = root.join("extended/perp/events");
            let rows = reconnect_books(&events.join("BTCUSDCP"));
            assert_eq!(
                rows,
                [
                    "Snapshot [101.0]",
                    "Trade []",
                    "Trade []",
                    "Snapshot []",
                    "Trade []",
                    "Snapshot [103.0]",
                    "Snapshot []",
                    "Snapshot [105.0]",
                    "Snapshot []",
                ]
            );
            let files = segment_files(&events.join("BTCUSDCP"));
            let ids: Vec<_> = archived_rows(&files[0])
                .iter()
                .filter_map(|row| row["payload"]["tradeId"].as_str().map(str::to_owned))
                .collect();
            assert_eq!(ids, ["1", "2", "3"]);
            let eth = reconnect_books(&events.join("ETHUSDCP"));
            assert_eq!(eth[0], "Snapshot [11.0]");
            assert!(eth[1..].iter().all(|row| row == "L2Update []"), "{eth:?}");
            // ETH changed while BTC had no book, and after.
            let received = |market: &str| -> Vec<(bool, i64)> {
                archived_rows(&segment_files(&events.join(market))[0])
                    .iter()
                    .map(|row| {
                        let empty = row["payload"]["bids"].as_array().is_some_and(Vec::is_empty);
                        (empty, row["receivedTimestampNs"].as_i64().unwrap())
                    })
                    .collect()
            };
            let gap = received("BTCUSDCP")
                .into_iter()
                .find(|(empty, _)| *empty)
                .unwrap()
                .1;
            let after = received("ETHUSDCP")
                .iter()
                .filter(|(_, at)| *at > gap)
                .count();
            assert!(after >= 3, "{after} ETH changes after BTC's first gap");

            let name = "EXTENDED.BTCUSDCP";
            let instrument = monte_core::InstrumentId::from(name);
            // The two trades of one message share an envelope.
            let live = captured_envelopes(&payloads, name, rows.len() - 1);
            let replay = crate::replay::HistoricalMarketDataReader::new(Some(root.to_path_buf()))
                .unwrap()
                .load_packets(&instrument, before, before + 60_000_000_000)
                .unwrap();
            assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
        });
    }

    /// The retry count starts over only once every stream still worked after
    /// the healthy threshold: a full book by its messages, the rest by any
    /// frame, since a quiet market sends them nothing else.
    #[test]
    fn every_stream_must_work_for_a_market_to_be_healthy() {
        use crate::test_env::{run_until_done, with_recorder_env};
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ping = || vec![Message::Ping(Vec::new().into())];
        let healthy = || -> Script {
            vec![
                ("orderbooks/BTC-USD", vec![book_frame("SNAPSHOT", 1, "101")]),
                ("orderbooks/BTC-USD?depth=1", ping()),
                ("publicTrades/BTC-USD", ping()),
            ]
        };
        let without = |name: &str| -> Script {
            healthy()
                .into_iter()
                .filter(|(stream, _)| *stream != name)
                .collect()
        };
        let mut only_pinged = without("orderbooks/BTC-USD");
        only_pinged.push(("orderbooks/BTC-USD", ping()));
        for (case, script, sessions) in [
            ("all work", healthy(), 3),
            ("trades silent", without("publicTrades/BTC-USD"), 2),
            ("full book only pinged", only_pinged, 2),
        ] {
            let venue = vec![(script, Some("orderbooks/BTC-USD?depth=1")); 3];
            let (ws_url, opened) = runtime.block_on(stream_sessions(true, venue));
            let vars = [(crate::recorder_websocket::RECONNECT_LIMIT_ENV, Some("1"))];
            with_recorder_env::<serde_json::Value>("extended_health", &[], &vars, |root| {
                let app = test_app(root, ws_url);
                let error = run_until_done(&runtime, || app.run()).expect_err("gave up");
                let error = format!("{error:#}");
                assert!(
                    error.contains("gave up after 1 reconnects in a row"),
                    "{case}: {error}"
                );
                let btc = opened[0].load(std::sync::atomic::Ordering::SeqCst);
                assert_eq!(btc, 3 * sessions, "{case}");
            });
        }
    }

    /// A venue that accepts every stream, and sends nothing.
    async fn silent_venue() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                let stream = listener.accept().await.unwrap().0;
                open.push(tokio_tungstenite::accept_async(stream).await.unwrap());
            }
        });
        url
    }

    #[test]
    fn a_handshake_refused_with_429_is_rate_limited() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let runtime = tokio::runtime::Runtime::new().unwrap();
        for (status, limited) in [("429 Too Many Requests", true), ("503 Unavailable", false)] {
            let error = runtime.block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("ws://{}", listener.local_addr().unwrap());
                tokio::spawn(async move {
                    let mut stream = listener.accept().await.unwrap().0;
                    let _ = stream.read(&mut [0; 4096]).await;
                    let refusal = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
                    stream.write_all(refusal.as_bytes()).await.unwrap();
                });
                open_stream(&url).await.err().expect("refused")
            });
            assert_eq!(error.is::<RateLimited>(), limited, "{error:#}");
        }
    }

    /// Other markets take longer to connect here than a reconnect may.
    #[test]
    fn waiting_for_a_turn_does_not_time_out_a_reconnect() {
        use crate::recorder_websocket::RECONNECT_TIMEOUT;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ws_url = runtime.block_on(silent_venue());
        crate::test_env::with_recorder_env::<serde_json::Value>(
            "extended_turn",
            &[],
            &[],
            |root| {
                let mut app = test_app(root, ws_url);
                let connecting = app.markets[0].connecting.clone();
                let wait = RECONNECT_TIMEOUT + Duration::from_millis(500);
                let turns = connecting
                    .clone()
                    .try_acquire_many_owned(MARKETS_CONNECTING as u32);
                let others = turns.unwrap();
                let started = Instant::now();
                let streams = runtime.block_on(async {
                    tokio::spawn(async move {
                        tokio::time::sleep(wait).await;
                        drop(others);
                    });
                    let state = &mut ();
                    let reconnect = app.markets[0].connect_in_turn(state, Some(Duration::ZERO));
                    timeout(wait * 3, reconnect).await.expect("gets a turn")
                });
                assert_eq!(streams.unwrap().len(), 3);
                assert!(started.elapsed() >= wait, "connected out of turn");
                assert_eq!(connecting.available_permits(), MARKETS_CONNECTING);
                app.close_writers().unwrap();
            },
        );
    }

    /// Extended resends recent trades on subscribe. A new connection keeps all
    /// those since the first one, however long the market was cut off.
    #[test]
    fn a_reconnect_recovers_every_trade_resent_since_the_first_connection() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ws_url = runtime.block_on(silent_venue());
        crate::test_env::with_recorder_env::<serde_json::Value>(
            "extended_recovered_trades",
            &[],
            &[],
            |root| {
                let mut app = test_app(root, ws_url);
                let market = &mut app.markets[0];
                runtime.block_on(market.connect()).unwrap();
                let now = now_timestamp_ns().unwrap();
                // As if that was a minute ago.
                let first_ms = market.first_connect_ms.unwrap() - 60_000;
                market.first_connect_ms = Some(first_ms);
                let backlog = |trades: &[(u64, i64)]| {
                    let rows: Vec<_> = trades
                        .iter()
                        .map(|(id, after_first_ms)| {
                            serde_json::json!({"i": id, "S": "BUY", "tT": "TRADE",
                                "T": first_ms + after_first_ms, "p": "200", "q": "1"})
                        })
                        .collect();
                    serde_json::json!({"ts": now / 1_000_000, "seq": 1, "data": rows}).to_string()
                };
                let first = backlog(&[(2, -1_000), (1, -5_000)]);
                market
                    .handle_text_message(StreamKind::Trades, &first, now)
                    .unwrap();
                runtime.block_on(market.connect()).unwrap();
                let resent = backlog(&[(4, 59_000), (3, 10_000), (2, -1_000), (1, -5_000)]);
                market
                    .handle_text_message(StreamKind::Trades, &resent, now + 1)
                    .unwrap();
                app.flush_live().unwrap();
                app.close_writers().unwrap();

                let events = root.join("extended/perp/events/BTCUSDCP");
                let rows =
                    crate::test_env::archived_rows(&crate::test_env::segment_files(&events)[0]);
                let ids: Vec<_> = rows
                    .iter()
                    .map(|row| row["payload"]["tradeId"].as_str().unwrap())
                    .collect();
                assert_eq!(ids, ["2", "4", "3"]);
            },
        );
    }

    #[test]
    fn live_trades_keep_their_venue_time() {
        let (nats_url, payloads) = crate::test_env::capturing_nats();
        crate::test_env::with_recorder_env::<serde_json::Value>(
            "extended_live_trade_time",
            &[],
            &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
            |root| {
                let mut app = test_app(root, String::new());
                let received_ns = now_timestamp_ns().unwrap();
                let first_ms = received_ns / 1_000_000 - 50;
                let trades = |seq: u64, rows: &[(u64, i64)]| {
                    let rows: Vec<_> = rows
                        .iter()
                        .map(|(id, ms)| {
                            serde_json::json!({"i": id, "S": "BUY", "tT": "TRADE",
                                "T": first_ms + ms, "p": "50001", "q": "0.25"})
                        })
                        .collect();
                    serde_json::json!({"ts": first_ms + 2, "seq": seq, "data": rows}).to_string()
                };
                let mut handle = |text: String, received_ns| {
                    app.markets[0]
                        .handle_text_message(StreamKind::Trades, &text, received_ns)
                        .unwrap()
                };
                handle(trades(2, &[(1, 0), (2, 1)]), received_ns);
                handle(trades(3, &[(3, 1)]), received_ns + 1_000_000);
                app.flush_live().unwrap();
                app.close_writers().unwrap();
                crate::test_env::assert_live_matches_archive(&payloads, root, "EXTENDED.BTCUSDCP");
            },
        );
    }

    #[test]
    fn a_slow_handshake_does_not_hold_up_the_other_streams() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ws_url = runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                // Answers no handshake before all six streams have asked.
                let mut asking = Vec::new();
                while asking.len() < 6 {
                    asking.push(listener.accept().await.unwrap().0);
                }
                let mut open = Vec::new();
                for stream in asking {
                    open.push(tokio_tungstenite::accept_async(stream).await.unwrap());
                }
                std::future::pending::<()>().await;
            });
            url
        });
        open_six_streams(&runtime, ws_url, "extended_streams_open_together");
    }

    #[test]
    fn a_stalled_handshake_is_tried_again() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (ws_url, accepted) = runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let count = accepted.clone();
            tokio::spawn(async move {
                // Never answers the first connection, and answers every other.
                let _stalled = listener.accept().await.unwrap();
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut open = Vec::new();
                loop {
                    let stream = listener.accept().await.unwrap().0;
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    open.push(tokio_tungstenite::accept_async(stream).await.unwrap());
                }
            });
            (url, accepted)
        });
        open_six_streams(&runtime, ws_url, "extended_stalled_handshake");
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 7);
    }

    #[test]
    fn crossed_bbo_is_ignored() {
        let mut m = ExtendedBookMerger::new();
        m.apply_full_snapshot(1, 1000, vec![lvl(100.0, 1.0)], vec![lvl(101.0, 1.0)]);
        assert_eq!(
            m.apply_bbo_snapshot(1, 1010, Some(lvl(101.0, 1.0)), Some(lvl(101.0, 1.0))),
            MergeOutcome::None
        );
    }

    #[test]
    fn ghost_bbo_level_behind_new_bbo_is_reconciled_even_when_full_not_fresh() {
        let mut m = ExtendedBookMerger::new();
        m.apply_full_snapshot(1, 1000, vec![lvl(99.0, 1.0)], vec![lvl(101.0, 1.0)]);
        // BBO creates transient ask at 100.5 at t=1020.
        m.apply_bbo_snapshot(1, 1020, Some(lvl(99.0, 1.0)), Some(lvl(100.5, 2.0)));
        // BBO improves ask to 100.2 at t=1040 (leaving 100.5 behind best ask as a dirty key).
        m.apply_bbo_snapshot(2, 1040, Some(lvl(99.0, 1.0)), Some(lvl(100.2, 1.5)));
        // Full delta at t=1030 (not fresh: 1030 < 1040) knows 100.5 is NOT in full_asks.
        // Because dirty_ts(100.5) == 1020 <= 1030 and 100.5 > best_ask(100.2), it must be reconciled to 0.
        let out = m.apply_full_delta(2, 1030, &[], &[]);
        assert_eq!(
            out,
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Sell,
                    price: 100.5,
                    size: 0.0,
                }]
            }
        );
    }

    #[test]
    fn stale_full_delta_does_not_cross_when_one_side_empty() {
        let mut m = ExtendedBookMerger::new();
        // Start with empty bids, ask at 100.0.
        m.apply_full_snapshot(1, 1000, vec![], vec![lvl(100.0, 1.0)]);
        m.apply_bbo_snapshot(1, 1050, None, Some(lvl(100.0, 1.0)));
        // Stale full delta at t=1020 tries to insert a bid at 100.0 (would lock/cross ask 100.0).
        let out = m.apply_full_delta(2, 1020, &[(100.0, 1.0, Some(1.0))], &[]);
        assert_eq!(out, MergeOutcome::None);
        // Snapshot must remain uncrossed.
        let (bids, asks) = m.snapshot().unwrap();
        assert!(bids.is_empty());
        assert_eq!(asks, vec![lvl(100.0, 1.0)]);
    }
}
