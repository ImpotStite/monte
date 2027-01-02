use crate::background_avro_writer::{BackgroundAvroWriter, WriterQueue};
use crate::config_refresh::{ConfigRefresh, recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, WsStr, env_var_any, initial_lookback_env, json_scalar_to_string,
    market_data_root_env, now_timestamp_ns, parse_decimal_f64, parse_segment_duration_env,
    rest_client, run_seconds_env, timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    Connection, DEFAULT_SILENCE_LIMIT, Handled, Session, bail_lost, connect_websocket,
    drain_ready_frames, record_connections, skip_interval,
};
use crate::replay::hyperliquid::{HyperliquidBookState, HyperliquidLevel};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use monte_core::InstrumentId;
use monte_venues::hyperliquid::{self, MarketDefinition};
mod l2;

use self::l2::{L2StreamBook, WsL2, WsL2Diff, decompress_diff};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json, value::RawValue};
use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "Hyperliquid";
const HYPERLIQUID_DATA_DIR_NAME: &str = "hyperliquid";
const DEFAULT_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/hyperliquid_market_event.avsc"))
            .context("failed to parse Hyperliquid Avro schema")?,
    ));
    App::new(config, schema)?.run().await
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn new(config: Config, schema: &'static Schema) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("hyperliquid-market-data-writer");
        let publisher_session_id = new_publisher_session_id("hyperliquid");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.coin.clone(),
                    MarketRuntime {
                        config: market.clone(),
                        instrument: market.instrument(),
                        l2_book: None,
                        l2_timestamp_ns: None,
                        min_trade_timestamp_ns: config.min_trade_timestamp_ns(recording_start_ns),
                        recent_trades: Default::default(),
                        book: HyperliquidBookState::default(),
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                "HYPERLIQUID",
                                &market.symbol,
                                Some(market.kind.live_product_kind()),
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
        // Editing the recorded instruments file adds its new coins.
        let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        let steps = (Self::connect, Self::record, Self::forget_books);
        record_connections(
            crate::events::ConnectionLog::new("hyperliquid"),
            self.config.run_seconds,
            self,
            refresh,
            steps,
        )
        .await
    }

    /// Connect, and subscribe every coin recorded, hot-added ones included.
    async fn connect(&mut self) -> Result<Connection> {
        let (mut ws, receive_clock) = connect_websocket(&self.config.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.config.ws_url))?;

        for market in self.markets.values() {
            self.subscribe_market(&mut ws, &market.config).await?;
        }
        Ok((ws, receive_clock))
    }

    /// Record from a connection until it is lost or the recorder stops.
    async fn record(
        &mut self,
        (mut ws, receive_clock): Connection,
        config_refresh: &mut ConfigRefresh<Config>,
        (shutdown, stop_at, health): Session<'_>,
    ) -> Result<()> {
        let mut heartbeat = skip_interval(Duration::from_secs(20));
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail_lost!(
                            "Hyperliquid websocket silent for {}s",
                            DEFAULT_SILENCE_LIMIT.as_secs()
                        );
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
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
                    ws.send(Message::Text(r#"{"method":"ping"}"#.into()))
                        .await
                        .context("failed to send Hyperliquid ping")?;
                }
                message = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(
                        &mut ws,
                        &receive_clock,
                        message,
                        "Hyperliquid",
                        |text, ts| self.handle_text(text, ts).map(|handled| health.note(handled)),
                    )
                    .await?;
                }
            }
            // Publish what the frames, timers and snapshots just handled gathered.
            self.flush_live()?;
        }

        Ok(())
    }

    /// Forget the lost connection's books: an empty, untimed `l2Book`, published
    /// at once, for each coin, and no `l2` diff until the new `l2` snapshot.
    fn forget_books(&mut self) -> Result<Vec<WriterQueue>> {
        let now_ns = now_timestamp_ns()?;
        for market in self.markets.values_mut() {
            market.l2_book = None;
            market.l2_timestamp_ns = None;
            market.append_event(HyperliquidEvent {
                timestamp_ns: now_ns,
                received_timestamp_ns: now_ns,
                payload: HyperliquidPayload::L2Book {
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

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.config.ws_url {
            crate::events::restart_required(
                "hyperliquid",
                crate::events::RestartSetting::Connection,
                "websocket URL",
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets.contains_key(&market.coin))
            .cloned()
            .collect::<Vec<_>>();
        // Added first, so a reconnect subscribes them even if this one fails to.
        for market in &new_markets {
            self.add_market(&new_config, market.clone())?;
        }
        for market in new_markets {
            self.subscribe_market(ws, &market).await?;
            crate::events::market_added("hyperliquid", None, &market.coin);
        }
        self.config = new_config;
        Ok(())
    }

    async fn subscribe_market<S>(&self, ws: &mut S, market: &MarketConfig) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let mut subscriptions = vec![("l2", json!({ "type": "l2", "c": market.coin }))];
        // On HIP-4 outcome markets, `bbo` reports only direct-side orders while
        // `l2` carries the merged/complemented book; overlaying `bbo` onto `l2`
        // strips tighter complemented levels on every update.
        if market.kind != hyperliquid::MarketKind::Outcome {
            subscriptions.push(("bbo", json!({ "type": "bbo", "coin": market.coin })));
        }
        subscriptions.push(("trades", json!({ "type": "trades", "coin": market.coin })));
        for (channel, subscription) in subscriptions {
            ws.send(Message::Text(
                json!({
                    "method": "subscribe",
                    "subscription": subscription,
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe {channel} {}", market.coin))?;
        }
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.coin.clone(),
            MarketRuntime {
                config: market.clone(),
                instrument: market.instrument(),
                l2_book: None,
                l2_timestamp_ns: None,
                min_trade_timestamp_ns: config.min_trade_timestamp_ns(recording_start_ns),
                recent_trades: Default::default(),
                book: HyperliquidBookState::default(),
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        "HYPERLIQUID",
                        &market.symbol,
                        Some(market.kind.live_product_kind()),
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
        recorder_output::flush_all(&mut self.markets, |m| (&mut m.live, &mut m.writer))
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets.values_mut().map(|m| &mut m.writer))
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        // Fast path: Hyperliquid frames lead with `{"channel":"<name>","data":...}`.
        // Routing by prefix avoids scanning the entire JSON payload twice; if a
        // frame has trailing envelope fields or whitespace, the JSON decode
        // fails and falls through to the general `WsEnvelope` path below.
        if let Some(rest) = text.strip_prefix(r#"{"channel":""#) {
            if let Some(data) = rest
                .strip_prefix(r#"l2","data":"#)
                .and_then(|body| body.strip_suffix('}'))
                && let Ok(parsed) = serde_json::from_str::<WsL2<'_>>(data)
            {
                self.apply_l2(parsed, received_timestamp_ns)?;
                return Ok(Handled::MarketData);
            }
            if let Some(data) = rest
                .strip_prefix(r#"l2Book","data":"#)
                .and_then(|body| body.strip_suffix('}'))
                && let Ok(parsed) = serde_json::from_str::<WsL2Book<'_>>(data)
            {
                self.apply_l2_book(parsed, received_timestamp_ns)?;
                return Ok(Handled::MarketData);
            }
            if let Some(data) = rest
                .strip_prefix(r#"bbo","data":"#)
                .and_then(|body| body.strip_suffix('}'))
                && let Ok(parsed) = serde_json::from_str::<WsBbo<'_>>(data)
            {
                self.apply_bbo(parsed, received_timestamp_ns)?;
                return Ok(Handled::MarketData);
            }
            if let Some(data) = rest
                .strip_prefix(r#"trades","data":"#)
                .and_then(|body| body.strip_suffix('}'))
                && let Ok(parsed) = serde_json::from_str::<Vec<WsTrade<'_>>>(data)
            {
                return self.apply_trades(parsed, received_timestamp_ns);
            }
        }
        let envelope: WsEnvelope<'_> = serde_json::from_str(text)
            .with_context(|| format!("bad Hyperliquid message {text}"))?;
        match &*envelope.channel {
            "subscriptionResponse" => return Ok(Handled::Control),
            "l2" => self.handle_l2(envelope.data(), received_timestamp_ns)?,
            "l2Book" => self.handle_l2_book(envelope.data(), received_timestamp_ns)?,
            "bbo" => self.handle_bbo(envelope.data(), received_timestamp_ns)?,
            "trades" => return self.handle_trades(envelope.data(), received_timestamp_ns),
            _ => return Ok(Handled::Control),
        }
        Ok(Handled::MarketData)
    }

    fn handle_l2(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let data: WsL2<'_> =
            serde_json::from_str(data).context("failed to decode Hyperliquid l2")?;
        self.apply_l2(data, received_timestamp_ns)
    }

    fn apply_l2(&mut self, data: WsL2<'_>, received_timestamp_ns: i64) -> Result<()> {
        match data {
            WsL2::Snapshot(book) => self.apply_l2_book(book, received_timestamp_ns),
            WsL2::Uncompressed(diff) => self.apply_l2_diff(diff, received_timestamp_ns),
            WsL2::Compressed(encoded) => {
                let decompressed = decompress_diff(&encoded)?;
                let diff: WsL2Diff<'_> = serde_json::from_slice(&decompressed)
                    .context("failed to decode decompressed Hyperliquid l2 diff")?;
                self.apply_l2_diff(diff, received_timestamp_ns)
            }
        }
    }

    fn apply_l2_diff(&mut self, diff: WsL2Diff<'_>, received_timestamp_ns: i64) -> Result<()> {
        let Some(market) = self.markets.get_mut(&*diff.coin) else {
            return Ok(());
        };
        let Some(l2_book) = market.l2_book.as_mut() else {
            bail!(
                "Hyperliquid l2 diff arrived before snapshot for {}",
                &*diff.coin
            );
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, diff.time)?;
        // A subscription may deliver its snapshot and then the last diff
        // that produced that same state. Applying it again corrupts indexes.
        if market
            .l2_timestamp_ns
            .is_some_and(|previous| timestamp_ns <= previous)
        {
            return Ok(());
        }
        l2_book.apply_diff(VENUE, &diff.removed, &diff.levels)?;
        market.l2_timestamp_ns = Some(timestamp_ns);
        let (bids, asks) = l2_book.to_levels();
        let event = HyperliquidEvent {
            timestamp_ns,
            received_timestamp_ns,
            payload: HyperliquidPayload::L2Book { bids, asks },
        };
        market.append_event(event)?;
        market.live.flush();
        Ok(())
    }

    fn handle_l2_book(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let data: WsL2Book<'_> =
            serde_json::from_str(data).context("failed to decode Hyperliquid l2Book")?;
        self.apply_l2_book(data, received_timestamp_ns)
    }

    fn apply_l2_book(&mut self, data: WsL2Book<'_>, received_timestamp_ns: i64) -> Result<()> {
        let Some(market) = self.markets.get_mut(&*data.coin) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, data.time)?;
        let [raw_bids, raw_asks] = data.levels;
        let bids = raw_bids
            .iter()
            .map(level_from_ws)
            .collect::<Result<Vec<_>>>()?;
        let asks = raw_asks
            .iter()
            .map(level_from_ws)
            .collect::<Result<Vec<_>>>()?;
        market.l2_book = Some(L2StreamBook::from_snapshot(&bids, &asks));
        market.l2_timestamp_ns = Some(timestamp_ns);
        // Unlike trades, book snapshots are not dropped as older than the
        // lookback: a quiet market's initial l2 snapshot may carry an older
        // venue timestamp, and dropping it leaves the book unseeded.
        let event = HyperliquidEvent {
            timestamp_ns,
            received_timestamp_ns,
            payload: HyperliquidPayload::L2Book { bids, asks },
        };
        market.append_event(event)?;
        market.live.flush();
        Ok(())
    }

    fn handle_bbo(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let data: WsBbo<'_> =
            serde_json::from_str(data).context("failed to decode Hyperliquid bbo")?;
        self.apply_bbo(data, received_timestamp_ns)
    }

    fn apply_bbo(&mut self, data: WsBbo<'_>, received_timestamp_ns: i64) -> Result<()> {
        let Some(market) = self.markets.get_mut(&*data.coin) else {
            return Ok(());
        };
        if market.config.kind == hyperliquid::MarketKind::Outcome {
            return Ok(());
        }
        let timestamp_ns = timestamp_ms_to_ns(VENUE, data.time)?;
        let [raw_bid, raw_ask] = data.bbo;
        // Unlike trades, bbo updates are not dropped as older than the
        // lookback: a consumer applies each update to the book the records
        // before it built.
        let event = HyperliquidEvent {
            timestamp_ns,
            received_timestamp_ns,
            payload: HyperliquidPayload::Bbo {
                bid: raw_bid.as_ref().map(level_from_ws).transpose()?,
                ask: raw_ask.as_ref().map(level_from_ws).transpose()?,
            },
        };
        market.append_event(event)?;
        market.live.flush();
        Ok(())
    }

    fn handle_trades(&mut self, data: &str, received_timestamp_ns: i64) -> Result<Handled> {
        let trades: Vec<WsTrade<'_>> =
            serde_json::from_str(data).context("failed to decode Hyperliquid trades")?;
        self.apply_trades(trades, received_timestamp_ns)
    }

    fn apply_trades(
        &mut self,
        trades: Vec<WsTrade<'_>>,
        received_timestamp_ns: i64,
    ) -> Result<Handled> {
        let handled = Handled::batch_of(&trades);
        let mut any_appended = false;
        for trade in trades {
            let Some(market) = self.markets.get_mut(&*trade.coin) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.time)?;
            if timestamp_ns < market.min_trade_timestamp_ns {
                continue;
            }
            // Hyperliquid sends the latest 30 trades on subscription. Keep
            // a bounded history per coin, including distinct fills in one ms.
            const RECENT_TRADES: usize = 64;
            let trade_id = json_scalar_to_string(&trade.trade_id);
            if market
                .recent_trades
                .iter()
                .any(|(time, id)| *time == trade.time && *id == trade_id)
            {
                continue;
            }
            if market.recent_trades.len() == RECENT_TRADES {
                market.recent_trades.pop_front();
            }
            market
                .recent_trades
                .push_back((trade.time, trade_id.clone()));
            let event = HyperliquidEvent {
                timestamp_ns,
                received_timestamp_ns,
                payload: HyperliquidPayload::Trade {
                    side: Side::from_hyperliquid_code(&trade.side)?,
                    price: parse_decimal_f64(VENUE, &trade.price, "trade px")?,
                    size: parse_decimal_f64(VENUE, &trade.size, "trade sz")?,
                    hash: trade.hash,
                    trade_id,
                    users: trade.users,
                },
            };
            market.append_event(event)?;
            any_appended = true;
        }
        if any_appended {
            for market in self.markets.values_mut() {
                market.live.flush();
            }
        }
        Ok(handled)
    }
}

struct MarketRuntime {
    config: MarketConfig,
    /// The instrument ID the live stream's updates name.
    instrument: InstrumentId,
    /// The raw `l2` channel book state (untouched by `bbo`), so index-based
    /// removals in `WsL2Diff.r` always refer to the previous `l2` message.
    l2_book: Option<L2StreamBook>,
    /// A startup diff can repeat the state already represented by its snapshot.
    l2_timestamp_ns: Option<i64>,
    /// Older trades, sent on subscribing, are from before this market was recorded.
    min_trade_timestamp_ns: i64,
    /// Retained across connections so a trades subscription's recent prints
    /// cannot be published or archived twice.
    recent_trades: VecDeque<(i64, String)>,
    /// The book as replay builds it, so the live stream publishes every
    /// change a replayed book shows, `bbo` corrections included.
    book: HyperliquidBookState,
    /// The live envelope the events of the current frame gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn append_event(&mut self, event: HyperliquidEvent) -> Result<()> {
        // Add to the current frame's live envelope before holding the Avro
        // row; the frame handler flushes once all events in the frame are added.
        let sequence_number = self.publish_live_event(&event);
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
        // The writer thread builds the row: this thread reads the next
        // message once it returns.
        // Held until the burst finishes (`flush_live`): queueing it wakes
        // the writer thread, which the live stream must not wait on.
        self.writer
            .hold_with(timestamp_ns, move || event.to_avro(sequence_number));
        Ok(())
    }

    /// Adds `event`'s live updates to the envelope of its frame and
    /// returns the envelope's sequence number, which its archive row records.
    /// A message that changes nothing, such as a `bbo` repeating the top,
    /// still joins it with no updates.
    fn publish_live_event(&mut self, event: &HyperliquidEvent) -> i64 {
        let updates = self.live_updates(event);
        self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            None,
            updates,
        )
    }

    /// The updates replay builds from `event`, through the same normalizer
    /// and on the same clock (receive time), so a live book changes on every
    /// `bbo` a replayed one does.
    fn live_updates(&mut self, event: &HyperliquidEvent) -> Vec<LiveMarketDataUpdate> {
        let venue_timestamp_ns =
            crate::replay::venue_time(event.timestamp_ns, event.received_timestamp_ns);
        match &event.payload {
            HyperliquidPayload::L2Book { bids, asks } => vec![self.book.apply_l2_book_live(
                venue_timestamp_ns,
                bids,
                asks,
                self.instrument.as_str(),
            )],
            HyperliquidPayload::Bbo { bid, ask } => {
                self.book
                    .apply_bbo_live(venue_timestamp_ns, *bid, *ask, self.instrument.as_str())
            }
            HyperliquidPayload::Trade {
                side,
                price,
                size,
                hash,
                users,
                ..
            } => {
                let ts = monte_core::Timestamp::try_from(event.received_timestamp_ns).unwrap_or(0);
                let tx_hash = crate::replay::parse_hex_bytes::<32>(hash);
                let buyer = users
                    .first()
                    .and_then(|s| crate::replay::parse_hex_bytes::<20>(s));
                let seller = users
                    .get(1)
                    .and_then(|s| crate::replay::parse_hex_bytes::<20>(s));
                let mut updates = vec![monte_engine::MarketDataUpdate::public_trade_update(
                    self.instrument.clone(),
                    monte_feed::PublicTradeUpdate::Hyperliquid(
                        monte_feed::HyperliquidTradeUpdate {
                            trade_update: monte_feed::TradeUpdate::new(
                                ts,
                                side.core(),
                                *price,
                                *size,
                            ),
                            tx_hash,
                            buyer,
                            seller,
                        },
                    ),
                )];
                crate::replay::mark_venue_time(&mut updates, venue_timestamp_ns);
                updates
                    .into_iter()
                    .map(|u| LiveMarketDataUpdate::Update(Box::new(u)))
                    .collect()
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
    fn min_trade_timestamp_ns(&self, recording_start_ns: i64) -> i64 {
        let lookback_ns = self.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        recording_start_ns.saturating_sub(lookback_ns)
    }

    /// The recorder's settings, with the definition of every coin its recorded
    /// instruments file lists, looked up on the info API. The config watcher
    /// re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let coins = recorded_coins()?;
        let ws_url = env_var_any(&["HYPERLIQUID_WS_URL", "WS_URL"])
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let info_url = env_var_any(&["HYPERLIQUID_INFO_URL"])
            .unwrap_or_else(|| hyperliquid::DEFAULT_INFO_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(HYPERLIQUID_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let http = rest_client("the Hyperliquid info client")?;
        let markets = hyperliquid::fetch_definitions(&http, &info_url, &coins)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Hyperliquid coins")?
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

/// One entry of the recorded instruments file: a coin as Hyperliquid spells
/// it, `MON`, `xyz:ANT`, `@107`, or `#538920` (HIP-4 outcome). The instrument
/// ID comes from the naming rule in `monte_venues::hyperliquid`, never from
/// the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedCoin {
    coin: String,
}

fn recorded_coins() -> Result<Vec<String>> {
    let mut coins = Vec::new();
    for RecordedCoin { coin } in load_recorded::<RecordedCoin>()? {
        ensure!(
            !coin.is_empty() && coin.trim() == coin,
            "invalid Hyperliquid coin {coin:?}"
        );
        ensure!(
            !coins.contains(&coin),
            "Hyperliquid coin {coin} is listed twice"
        );
        coins.push(coin);
    }
    Ok(coins)
}

#[derive(Clone)]
struct MarketConfig {
    coin: String,
    symbol: String,
    kind: hyperliquid::MarketKind,
    /// `HYPERLIQUID.<symbol>`, as the market's definition names it.
    instrument: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            coin: definition.coin.clone(),
            symbol: definition.symbol().to_owned(),
            kind: definition.kind,
            instrument: definition.instrument.clone(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Hyperliquid market definition")?,
        })
    }

    fn instrument(&self) -> InstrumentId {
        InstrumentId::from(self.instrument.as_str())
    }
}

#[derive(Clone)]
struct HyperliquidEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    payload: HyperliquidPayload,
}

impl HyperliquidEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            HyperliquidPayload::L2Book { .. } => Value::Enum(1, "L2Book".to_string()),
            HyperliquidPayload::Bbo { .. } => Value::Enum(2, "Bbo".to_string()),
            HyperliquidPayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        };
        let payload = match self.payload {
            HyperliquidPayload::L2Book { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            HyperliquidPayload::Bbo { bid, ask } => Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("bid".to_string(), optional_level_value(bid)),
                    ("ask".to_string(), optional_level_value(ask)),
                ])),
            ),
            HyperliquidPayload::Trade {
                side,
                price,
                size,
                hash,
                trade_id,
                users,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), side.avro_enum()),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("hash".to_string(), Value::String(hash)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                    (
                        "users".to_string(),
                        Value::Array(users.into_iter().map(Value::String).collect()),
                    ),
                ])),
            ),
        };
        Value::Record(vec![
            ("eventType".to_string(), event_type),
            ("sequenceNumber".to_string(), Value::Long(sequence_number)),
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum HyperliquidPayload {
    L2Book {
        bids: Vec<HyperliquidLevel>,
        asks: Vec<HyperliquidLevel>,
    },
    Bbo {
        bid: Option<HyperliquidLevel>,
        ask: Option<HyperliquidLevel>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        hash: String,
        trade_id: String,
        users: Vec<String>,
    },
}

fn level_from_ws(value: &WsLevel<'_>) -> Result<HyperliquidLevel> {
    Ok(HyperliquidLevel {
        price: parse_decimal_f64(VENUE, &value.price, "level px")?,
        size: parse_decimal_f64(VENUE, &value.size, "level sz")?,
        num_orders: value.num_orders,
    })
}

#[derive(Clone, Copy)]
enum Side {
    Buy,
    Sell,
}

impl Side {
    fn from_hyperliquid_code(value: &str) -> Result<Self> {
        match value {
            "B" | "Buy" => Ok(Self::Buy),
            "A" | "Sell" => Ok(Self::Sell),
            other => bail!("unsupported Hyperliquid trade side {other}"),
        }
    }

    fn avro_enum(self) -> Value {
        match self {
            Self::Buy => Value::Enum(1, "Buy".to_string()),
            Self::Sell => Value::Enum(2, "Sell".to_string()),
        }
    }

    fn core(self) -> monte_core::Side {
        match self {
            Self::Buy => monte_core::Side::Buy,
            Self::Sell => monte_core::Side::Sell,
        }
    }
}

#[derive(Deserialize)]
struct WsEnvelope<'a> {
    #[serde(borrow)]
    channel: WsStr<'a>,
    /// Decoded once the channel says what it holds.
    #[serde(default, borrow)]
    data: Option<&'a RawValue>,
}

impl WsEnvelope<'_> {
    /// The data's text, `null` when absent.
    fn data(&self) -> &str {
        self.data.map_or("null", RawValue::get)
    }
}

#[derive(Deserialize)]
struct WsL2Book<'a> {
    #[serde(borrow)]
    coin: WsStr<'a>,
    time: i64,
    #[serde(borrow)]
    levels: [Vec<WsLevel<'a>>; 2],
}

#[derive(Deserialize)]
struct WsBbo<'a> {
    #[serde(borrow)]
    coin: WsStr<'a>,
    time: i64,
    #[serde(borrow)]
    bbo: [Option<WsLevel<'a>>; 2],
}

#[derive(Deserialize)]
struct WsLevel<'a> {
    #[serde(rename = "px", borrow)]
    price: WsStr<'a>,
    #[serde(rename = "sz", borrow)]
    size: WsStr<'a>,
    #[serde(rename = "n")]
    num_orders: i64,
}

#[derive(Deserialize)]
struct WsTrade<'a> {
    #[serde(borrow)]
    coin: WsStr<'a>,
    #[serde(borrow)]
    side: WsStr<'a>,
    #[serde(rename = "px", borrow)]
    price: WsStr<'a>,
    #[serde(rename = "sz", borrow)]
    size: WsStr<'a>,
    time: i64,
    hash: String,
    #[serde(rename = "tid")]
    trade_id: JsonValue,
    #[serde(default)]
    users: Vec<String>,
}

/// One background rotating writer for a Hyperliquid market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "hyperliquid-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.coin.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "hyperliquid".to_string()),
                ("coin".to_string(), market.coin.clone()),
                ("market_symbol".to_string(), market.symbol.clone()),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Hyperliquid",
        },
    )
}

fn level_values(levels: Vec<HyperliquidLevel>) -> Vec<Value> {
    levels
        .into_iter()
        .map(|level| {
            Value::Record(vec![
                ("price".to_string(), Value::Double(level.price)),
                ("size".to_string(), Value::Double(level.size)),
                ("numOrders".to_string(), Value::Long(level.num_orders)),
            ])
        })
        .collect()
}

fn optional_level_value(level: Option<HyperliquidLevel>) -> Value {
    match level {
        Some(level) => Value::Union(
            1,
            Box::new(Value::Record(vec![
                ("price".to_string(), Value::Double(level.price)),
                ("size".to_string(), Value::Double(level.size)),
                ("numOrders".to_string(), Value::Long(level.num_orders)),
            ])),
        ),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

#[cfg(test)]
#[path = "hyperliquid_tests.rs"]
mod tests;
