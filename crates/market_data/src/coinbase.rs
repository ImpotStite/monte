use crate::background_avro_writer::{BackgroundAvroWriter, WriterQueue};
use crate::config_refresh::{ConfigRefresh, recv_refresh, spawn_config_watcher};
use crate::events::{ConnectionLog, Retry};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, WsStr, env_var_any, initial_lookback_env, market_data_root_env,
    now_timestamp_ns, optional_long_value, optional_string_value, parse_buy_sell_side,
    parse_decimal_f64, parse_segment_duration_env, raw_field, raw_str, rest_client,
    run_seconds_env,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    Connection, DEFAULT_SILENCE_LIMIT, Handled, ReceiveClock, RecorderWebSocket, Session,
    bail_lost, connect_websocket, drain_ready_frames, reconnect_after, record_connections_with,
    skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use chrono::DateTime;
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::Side;
use monte_venues::coinbase::{self, MarketDefinition};
use serde::{Deserialize, Deserializer, de};
#[cfg(test)]
use serde_json::Value as JsonValue;
use serde_json::{json, value::RawValue};
use std::{
    collections::HashMap,
    fmt::{self, Display},
    path::PathBuf,
};
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant, sleep_until, timeout};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, client::IntoClientRequest};

/// The venue as error messages name it.
const VENUE: &str = "Coinbase";
/// The connection for trades and other Exchange messages, replaced on its own.
const EXCHANGE_CONNECTION: ConnectionLog<'_> = ConnectionLog::named("coinbase", "exchange");
const COINBASE_DATA_DIR_NAME: &str = "coinbase";
const DEFAULT_WS_URL: &str = "wss://advanced-trade-ws.coinbase.com";
const DEFAULT_EXCHANGE_WS_URL: &str = "wss://ws-feed.exchange.coinbase.com";
const EXCHANGE_CONNECT_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 15 });
const EXCHANGE_RECONNECT_INITIAL_DELAY: Duration =
    Duration::from_millis(if cfg!(test) { 50 } else { 250 });
const EXCHANGE_RECONNECT_MAX_DELAY: Duration = Duration::from_secs(10);
const EXCHANGE_RECONNECT_STABLE_AFTER: Duration =
    Duration::from_secs(if cfg!(test) { 1 } else { 10 });
/// Both Advanced Trade `market_trades` and Exchange `matches` report `side` as
/// the maker/resting side; replay and the live stream invert it to the
/// aggressor side.
pub(crate) const TRADE_SIDE: ArchivedTradeSide = ArchivedTradeSide::Maker;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc"))
            .context("failed to parse Coinbase Avro schema")?,
    ));
    App::new(config, schema)?.run().await
}

struct ExchangeConnection {
    ws: RecorderWebSocket,
    receive_clock: ReceiveClock,
    last_message: Instant,
    connected_at: Instant,
    next_backoff: Duration,
}

impl ExchangeConnection {
    fn new(ws: RecorderWebSocket, receive_clock: ReceiveClock, next_backoff: Duration) -> Self {
        let now = Instant::now();
        Self {
            ws,
            receive_clock,
            last_message: now,
            connected_at: now,
            next_backoff,
        }
    }
}

enum ExchangeState {
    Connected(ExchangeConnection),
    Reconnecting {
        retry_at: Instant,
        backoff: Duration,
    },
    Connecting {
        task: JoinHandle<Result<(RecorderWebSocket, ReceiveClock)>>,
        subscribed_products: Vec<String>,
        backoff: Duration,
    },
}

impl ExchangeState {
    fn reconnecting_with(delay: Duration) -> Self {
        Self::Reconnecting {
            retry_at: Instant::now() + delay,
            backoff: (delay * 2).min(EXCHANGE_RECONNECT_MAX_DELAY),
        }
    }

    /// `conn` was lost to `cause`: log it, and wait to replace it.
    fn lost(conn: &ExchangeConnection, cause: &dyn Display) -> Self {
        let delay = if conn.connected_at.elapsed() >= EXCHANGE_RECONNECT_STABLE_AFTER {
            EXCHANGE_RECONNECT_INITIAL_DELAY
        } else {
            conn.next_backoff
        };
        let retry = Retry {
            delay,
            attempt: None,
        };
        EXCHANGE_CONNECTION.dropped(cause, retry);
        Self::reconnecting_with(delay)
    }

    /// An attempt to connect failed: log it, and wait `delay`. The `first` one
    /// since the recorder started begins an outage, so that every outage starts
    /// with a `dropped` and ends with a `restored`.
    fn connect_failed(first: bool, delay: Duration, cause: &dyn Display) -> Self {
        let retry = Retry {
            delay,
            attempt: None,
        };
        if first {
            EXCHANGE_CONNECTION.dropped(cause, retry);
        } else {
            EXCHANGE_CONNECTION.reconnect_failed(cause, retry);
        }
        Self::reconnecting_with(delay)
    }

    /// Replace a connection that has sent nothing for [`DEFAULT_SILENCE_LIMIT`].
    fn reconnect_if_silent(&mut self) {
        if let Self::Connected(conn) = self
            && conn.last_message.elapsed() > DEFAULT_SILENCE_LIMIT
        {
            let silent = format!("websocket silent for {}s", DEFAULT_SILENCE_LIMIT.as_secs());
            *self = Self::lost(conn, &silent);
        }
    }

    fn abort_connecting(&mut self) {
        if let Self::Connecting { task, .. } = self {
            task.abort();
        }
    }
}

impl Drop for ExchangeState {
    fn drop(&mut self) {
        self.abort_connecting();
    }
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Whether an attempt to open the Exchange connection has ended, well or
    /// not. Any later attempt is to end an outage already logged.
    exchange_attempted: bool,
}

impl App {
    fn new(config: Config, schema: &'static Schema) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("coinbase-market-data-writer");
        let publisher_session_id = new_publisher_session_id("coinbase");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.product_id.clone(),
                    MarketRuntime {
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                "COINBASE",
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
                        has_book: false,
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
            exchange_attempted: false,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    fn current_product_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.markets.keys().cloned().collect();
        ids.sort();
        ids
    }

    async fn run_loop(&mut self) -> Result<()> {
        validate_ws_url(&self.config.exchange_ws_url)?;
        // Editing the recorded instruments file adds its new products.
        let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        // Kept, and still read, while the book connection is replaced. It first
        // connects once the book connection has.
        let exchange = ExchangeState::Reconnecting {
            retry_at: Instant::now(),
            backoff: EXCHANGE_RECONNECT_INITIAL_DELAY,
        };
        let steps = (Self::connect, Self::record, Self::forget_books);
        record_connections_with(
            ConnectionLog::new("coinbase"),
            self.config.run_seconds,
            self,
            (refresh, exchange),
            steps,
        )
        .await
    }

    /// Connect to Advanced Trade, and subscribe the book of every product
    /// recorded, hot-added ones included. While a reconnect waits and connects,
    /// the Exchange connection's trades are still recorded and published. They
    /// follow the empty `Snapshot` of [`Self::forget_books`], and a trade never
    /// makes a book feed valid, so consumers hold until the new book arrives.
    async fn connect(
        &mut self,
        (_, exchange): &mut (ConfigRefresh<Config>, ExchangeState),
        delay: Option<Duration>,
    ) -> Result<Connection> {
        let book =
            connect_and_subscribe_book(self.config.ws_url.clone(), self.current_product_ids());
        let Some(delay) = delay else {
            return book.await;
        };
        let book = reconnect_after(delay, book);
        tokio::pin!(book);
        let mut silence_tick = skip_interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                connection = &mut book => return connection,
                _ = silence_tick.tick() => exchange.reconnect_if_silent(),
                event = exchange.next_event() => {
                    self.handle_exchange_event(exchange, event).await;
                    self.flush_live()?;
                }
            }
        }
    }

    /// Record until the book connection is lost or the recorder stops. The
    /// Exchange connection reconnects on its own, within `exchange`.
    async fn record(
        &mut self,
        (mut ws, receive_clock): Connection,
        (config_refresh, exchange): &mut (ConfigRefresh<Config>, ExchangeState),
        (shutdown, stop_at, health): Session<'_>,
    ) -> Result<()> {
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail_lost!(
                            "Coinbase websocket silent for {}s",
                            DEFAULT_SILENCE_LIMIT.as_secs()
                        );
                    }
                    exchange.reconnect_if_silent();
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                refresh = recv_refresh(config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, exchange, new_config).await?;
                    } else {
                        *config_refresh = None;
                    }
                }
                _ = shutdown.recv() => return Ok(()),
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => return Ok(()),
                message = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(
                        &mut ws,
                        &receive_clock,
                        message,
                        "Coinbase",
                        |text, received_timestamp_ns| {
                            health.note(self.handle_advanced_text(text, received_timestamp_ns)?);
                            Ok(())
                        },
                    )
                    .await?;
                }
                event = exchange.next_event() => self.handle_exchange_event(exchange, event).await,
            }
            // Publish what the frames, timers and snapshots just handled gathered.
            self.flush_live()?;
        }
    }

    /// Record what the Exchange connection sent, or move it along its reconnect.
    /// Losing it never ends the book connection.
    async fn handle_exchange_event(&mut self, exchange: &mut ExchangeState, event: ExchangeEvent) {
        match event {
            ExchangeEvent::Message(message) => {
                let ExchangeState::Connected(conn) = exchange else {
                    unreachable!();
                };
                conn.last_message = Instant::now();
                if let Err(err) = drain_ready_frames(
                    &mut conn.ws,
                    &conn.receive_clock,
                    message,
                    "Coinbase Exchange",
                    |text, received_timestamp_ns| {
                        self.handle_exchange_text(text, received_timestamp_ns)
                    },
                )
                .await
                {
                    *exchange = ExchangeState::lost(conn, &err);
                }
            }
            ExchangeEvent::RetryDue => {
                let ExchangeState::Reconnecting { backoff, .. } = *exchange else {
                    unreachable!();
                };
                let url = self.config.exchange_ws_url.clone();
                let subscribed_products = self.current_product_ids();
                let task = tokio::spawn(connect_and_subscribe_exchange(
                    url,
                    subscribed_products.clone(),
                ));
                *exchange = ExchangeState::Connecting {
                    task,
                    subscribed_products,
                    backoff,
                };
            }
            ExchangeEvent::Connected(connect_result) => {
                let ExchangeState::Connecting {
                    ref subscribed_products,
                    backoff,
                    ..
                } = std::mem::replace(
                    exchange,
                    ExchangeState::reconnecting_with(EXCHANGE_RECONNECT_INITIAL_DELAY),
                )
                else {
                    unreachable!();
                };
                let first = !std::mem::replace(&mut self.exchange_attempted, true);
                match connect_result {
                    Ok(Ok((mut exchange_ws, exchange_clock))) => {
                        let missing: Vec<String> = self
                            .current_product_ids()
                            .into_iter()
                            .filter(|id| !subscribed_products.contains(id))
                            .collect();
                        if !missing.is_empty()
                            && let Err(err) =
                                subscribe_exchange_product_ids(&mut exchange_ws, &missing).await
                        {
                            *exchange = ExchangeState::connect_failed(
                                first,
                                backoff,
                                &err.context("failed to subscribe the markets added since"),
                            );
                        } else {
                            if !first {
                                EXCHANGE_CONNECTION.restored();
                            }
                            *exchange = ExchangeState::Connected(ExchangeConnection::new(
                                exchange_ws,
                                exchange_clock,
                                backoff,
                            ));
                        }
                    }
                    Ok(Err(err)) => {
                        *exchange = ExchangeState::connect_failed(first, backoff, &err);
                    }
                    Err(err) => {
                        *exchange = ExchangeState::connect_failed(first, backoff, &err);
                    }
                }
            }
        }
    }

    /// Forget the lost connection's books: an empty `Snapshot`, published at
    /// once, for each market that had one, until the new connection seeds it.
    fn forget_books(&mut self) -> Result<Vec<WriterQueue>> {
        let now_ns = now_timestamp_ns()?;
        for (product_id, market) in &mut self.markets {
            if !market.has_book {
                continue;
            }
            market.append_event(CoinbaseEvent {
                timestamp_ns: now_ns,
                received_timestamp_ns: now_ns,
                product_id: product_id.clone(),
                source_sequence: None,
                payload: CoinbasePayload::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                },
            })?;
            market.has_book = false;
        }
        self.flush_live()?;
        Ok(self
            .markets
            .values()
            .map(|market| market.writer.rotation_queue())
            .collect())
    }

    async fn refresh_config<S>(
        &mut self,
        ws: &mut S,
        exchange: &mut ExchangeState,
        new_config: Config,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.config.ws_url
            || new_config.exchange_ws_url != self.config.exchange_ws_url
        {
            crate::events::restart_required(
                "coinbase",
                crate::events::RestartSetting::Connection,
                "websocket URL",
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets.contains_key(&market.product_id))
            .cloned()
            .collect::<Vec<_>>();
        if !new_markets.is_empty() {
            let new_product_ids = new_markets
                .iter()
                .map(|market| market.product_id.clone())
                .collect::<Vec<_>>();
            // Added first, so a reconnect subscribes them even if this fails to.
            for market in new_markets {
                self.add_market(&new_config, market)?;
            }
            // The Exchange connection outlives the book's, so subscribe it
            // before a failed book subscribe can return.
            if let ExchangeState::Connected(conn) = exchange
                && let Err(err) =
                    subscribe_exchange_product_ids(&mut conn.ws, &new_product_ids).await
            {
                *exchange =
                    ExchangeState::lost(conn, &err.context("failed to subscribe added markets"));
            }
            subscribe_l2_product_ids(ws, &new_product_ids).await?;
            for product_id in new_product_ids {
                crate::events::market_added("coinbase", None, &product_id);
            }
        }
        self.config = new_config;
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.product_id.clone(),
            MarketRuntime {
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        "COINBASE",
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
                has_book: false,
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

    fn handle_advanced_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        // Fast path: Coinbase Advanced Trade frames lead with `{"channel":"..."`.
        // Going straight to the typed decoder avoids scanning the entire JSON
        // payload multiple times (WsRoute -> WsEnvelope -> WsL2Event).
        if let Some(rest) = text.strip_prefix(r#"{"channel":""#) {
            if rest.starts_with(r#"l2_data""#) || rest.starts_with(r#"level2""#) {
                return self.handle_l2_text(text, received_timestamp_ns);
            }
            if rest.starts_with(r#"heartbeats""#) || rest.starts_with(r#"subscriptions""#) {
                return Ok(Handled::Control);
            }
        }
        // Fallback for non-canonical key order or error envelopes.
        let route: WsRoute =
            serde_json::from_str(text).with_context(|| format!("bad Coinbase message {text}"))?;
        if route.message_type.and_then(raw_str).as_deref() == Some("error") {
            bail!("Coinbase websocket error: {text}");
        }
        match route.channel.and_then(raw_str).as_deref() {
            Some("l2_data") | Some("level2") => self.handle_l2_text(text, received_timestamp_ns),
            _ => Ok(Handled::Control),
        }
    }

    fn handle_exchange_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        // Fast path: Coinbase Exchange frames lead with `{"type":"..."`.
        if let Some(rest) = text.strip_prefix(r#"{"type":""#) {
            if rest.starts_with(r#"match""#) {
                return self.handle_exchange_match_text(text, received_timestamp_ns);
            }
            // Skip `last_match` (initial pre-subscribe snapshot of the last
            // trade) so startup and reconnects never duplicate historical fills.
            if rest.starts_with(r#"heartbeat""#)
                || rest.starts_with(r#"last_match""#)
                || rest.starts_with(r#"subscriptions""#)
            {
                return Ok(());
            }
            if rest.starts_with(r#"error""#) {
                bail!("Coinbase Exchange websocket error: {text}");
            }
        }
        let route: WsRoute = serde_json::from_str(text)
            .with_context(|| format!("bad Coinbase Exchange message {text}"))?;
        match route.message_type.and_then(raw_str).as_deref() {
            Some("error") => bail!("Coinbase Exchange websocket error: {text}"),
            Some("subscriptions") | Some("heartbeat") | Some("last_match") => Ok(()),
            Some("match") => self.handle_exchange_match_text(text, received_timestamp_ns),
            _ => Ok(()),
        }
    }

    fn handle_l2_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        let envelope: WsL2Envelope = serde_json::from_str(text)
            .with_context(|| format!("failed to decode Coinbase level2 envelope {text}"))?;
        let envelope_timestamp_ns = envelope
            .timestamp
            .as_deref()
            .map(parse_coinbase_time_ns)
            .transpose()?;
        let handled = Handled::batch_of(&envelope.events);
        for l2_event in envelope.events {
            let product_id = normalize_product_id(&l2_event.product_id);
            let Some(market) = self.markets.get_mut(&product_id) else {
                continue;
            };
            // Unlike trades, book snapshots and updates are not dropped as
            // older than the lookback: a consumer applies each update to the
            // book the records before it built.
            match l2_event.event_type.as_str() {
                "snapshot" => {
                    market.has_book = true;
                    let timestamp_ns = envelope_timestamp_ns.unwrap_or(received_timestamp_ns);
                    let (bids, asks) = coinbase_snapshot_levels(l2_event.updates)?;
                    market.append_event(CoinbaseEvent {
                        timestamp_ns,
                        received_timestamp_ns,
                        product_id,
                        source_sequence: envelope.sequence_num,
                        payload: CoinbasePayload::Snapshot { bids, asks },
                    })?;
                }
                "update" => {
                    market.has_book = true;
                    let timestamp_ns = coinbase_l2_update_timestamp_ns(
                        &l2_event.updates,
                        envelope_timestamp_ns.unwrap_or(received_timestamp_ns),
                    )?;
                    market.append_event(CoinbaseEvent {
                        timestamp_ns,
                        received_timestamp_ns,
                        product_id,
                        source_sequence: envelope.sequence_num,
                        payload: CoinbasePayload::L2Update {
                            changes: l2_event
                                .updates
                                .into_iter()
                                .map(level_change_from_l2_update)
                                .collect::<Result<Vec<_>>>()?,
                        },
                    })?;
                }
                _ => {}
            }
        }
        Ok(handled)
    }

    fn handle_exchange_match_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let trade: WsExchangeMatch = serde_json::from_str(text)
            .with_context(|| format!("failed to decode Coinbase Exchange match {text}"))?;
        let product_id = normalize_product_id(&trade.product_id);
        let Some(market) = self.markets.get_mut(&product_id) else {
            return Ok(());
        };
        let timestamp_ns = parse_coinbase_time_ns(&trade.time)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        market.append_event(CoinbaseEvent {
            timestamp_ns,
            received_timestamp_ns,
            product_id,
            source_sequence: trade.sequence,
            payload: CoinbasePayload::Trade {
                // Coinbase Exchange `matches.side` is the maker/resting side,
                // matching Advanced Trade `market_trades.side`. Replay and the
                // live stream invert it to the aggressor side.
                side: parse_buy_sell_side(VENUE, &trade.side)?,
                price: parse_decimal_f64(VENUE, &trade.price, "exchange match price")?,
                size: parse_decimal_f64(VENUE, &trade.size, "exchange match size")?,
                trade_id: trade.trade_id,
                extra: CoinbaseTradeExtra {
                    taker_order_id: normalize_optional_order_id(trade.taker_order_id),
                    maker_order_id: normalize_optional_order_id(trade.maker_order_id),
                },
            },
        })
    }
}

enum ExchangeEvent {
    Message(Option<Result<Message, WsError>>),
    RetryDue,
    Connected(
        std::result::Result<Result<(RecorderWebSocket, ReceiveClock)>, tokio::task::JoinError>,
    ),
}

impl ExchangeState {
    async fn next_event(&mut self) -> ExchangeEvent {
        match self {
            Self::Connected(conn) => ExchangeEvent::Message(conn.ws.next().await),
            Self::Reconnecting { retry_at, .. } => {
                sleep_until(*retry_at).await;
                ExchangeEvent::RetryDue
            }
            Self::Connecting { task, .. } => ExchangeEvent::Connected(task.await),
        }
    }
}

fn validate_ws_url(url: &str) -> Result<()> {
    let request = url
        .into_client_request()
        .with_context(|| format!("invalid Coinbase Exchange websocket URL {url}"))?;
    let uri = request.uri();
    ensure!(
        uri.host().is_some(),
        "Coinbase Exchange websocket URL {url} has no host"
    );
    ensure!(
        matches!(uri.scheme_str(), Some("ws" | "wss")),
        "Coinbase Exchange websocket URL {url} must use ws:// or wss://"
    );
    Ok(())
}

async fn connect_and_subscribe_book(url: String, product_ids: Vec<String>) -> Result<Connection> {
    let (mut ws, receive_clock) = connect_websocket(&url)
        .await
        .with_context(|| format!("failed to connect {url}"))?;
    subscribe_l2_product_ids(&mut ws, &product_ids).await?;
    ws.send(Message::Text(
        json!({
            "type": "subscribe",
            "channel": "heartbeats",
        })
        .to_string()
        .into(),
    ))
    .await
    .context("failed to subscribe Coinbase heartbeats")?;
    Ok((ws, receive_clock))
}

async fn connect_and_subscribe_exchange(
    url: String,
    product_ids: Vec<String>,
) -> Result<(RecorderWebSocket, ReceiveClock)> {
    timeout(EXCHANGE_CONNECT_TIMEOUT, async {
        let (mut ws, receive_clock) = connect_websocket(&url)
            .await
            .with_context(|| format!("failed to connect {url}"))?;
        subscribe_exchange_product_ids(&mut ws, &product_ids).await?;
        Ok((ws, receive_clock))
    })
    .await
    .map_err(|_| {
        anyhow!(
            "timed out connecting Coinbase Exchange websocket {url} after {}s",
            EXCHANGE_CONNECT_TIMEOUT.as_secs()
        )
    })?
}

async fn subscribe_l2_product_ids<S>(ws: &mut S, product_ids: &[String]) -> Result<()>
where
    S: Sink<Message, Error = WsError> + Unpin,
{
    ws.send(Message::Text(
        json!({
            "type": "subscribe",
            "product_ids": product_ids,
            "channel": "level2",
        })
        .to_string()
        .into(),
    ))
    .await
    .context("failed to subscribe Coinbase level2")
}

async fn subscribe_exchange_product_ids<S>(ws: &mut S, product_ids: &[String]) -> Result<()>
where
    S: Sink<Message, Error = WsError> + Unpin,
{
    ws.send(Message::Text(
        json!({
            "type": "subscribe",
            "product_ids": product_ids,
            "channels": ["matches", "heartbeat"],
        })
        .to_string()
        .into(),
    ))
    .await
    .context("failed to subscribe Coinbase Exchange matches and heartbeat")
}

struct MarketRuntime {
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    /// Whether the current connection has sent any of its book.
    has_book: bool,
}

impl MarketRuntime {
    fn append_event(&mut self, event: CoinbaseEvent) -> Result<()> {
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
    fn publish_live_event(&mut self, event: &CoinbaseEvent) -> i64 {
        let venue_ts = crate::replay::venue_time(event.timestamp_ns, event.received_timestamp_ns);
        let updates = event.payload.live_updates_for(
            TRADE_SIDE,
            self.live.instrument_id(),
            event.received_timestamp_ns,
            venue_ts,
        );
        self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
        )
    }
}

#[derive(Clone)]
struct Config {
    ws_url: String,
    exchange_ws_url: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every product its
    /// recorded instruments file lists, looked up on the products API. The
    /// config watcher re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let product_ids = recorded_product_ids()?;
        let ws_url = env_var_any(&["COINBASE_WS_URL", "WS_URL"])
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let exchange_ws_url = env_var_any(&["COINBASE_EXCHANGE_WS_URL"])
            .unwrap_or_else(|| DEFAULT_EXCHANGE_WS_URL.to_string());
        let rest_url = env_var_any(&["COINBASE_REST_URL"])
            .unwrap_or_else(|| coinbase::DEFAULT_REST_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(COINBASE_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let http = rest_client("the Coinbase REST client")?;
        let markets = coinbase::fetch_definitions(&http, &rest_url, &product_ids)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Coinbase products")?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            ws_url,
            exchange_ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            markets,
        })
    }
}

/// One entry of the recorded instruments file: a Coinbase product ID,
/// `MON-USD`. The instrument ID comes from the naming rule in
/// `monte_venues::coinbase`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedProduct {
    product_id: String,
}

fn recorded_product_ids() -> Result<Vec<String>> {
    let mut product_ids = Vec::new();
    for RecordedProduct { product_id } in load_recorded::<RecordedProduct>()? {
        ensure!(
            !product_id.is_empty() && product_id.trim() == product_id,
            "invalid Coinbase product ID {product_id:?}"
        );
        ensure!(
            !product_ids.contains(&product_id),
            "Coinbase product {product_id} is listed twice"
        );
        product_ids.push(product_id);
    }
    Ok(product_ids)
}

#[derive(Clone)]
struct MarketConfig {
    product_id: String,
    symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            product_id: definition.product_id.clone(),
            symbol: definition.symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Coinbase market definition")?,
        })
    }
}

#[derive(Clone)]
struct CoinbaseEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    product_id: String,
    source_sequence: Option<i64>,
    payload: CoinbasePayload,
}

impl CoinbaseEvent {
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
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            ("productId".to_string(), Value::String(self.product_id)),
            ("payload".to_string(), payload),
        ])
    }
}

type CoinbasePayload = LevelPayload<CoinbaseTradeExtra>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CoinbaseTradeExtra {
    taker_order_id: Option<String>,
    maker_order_id: Option<String>,
}

impl TradeExtra for CoinbaseTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            (
                "takerOrderId".to_string(),
                optional_string_value(self.taker_order_id),
            ),
            (
                "makerOrderId".to_string(),
                optional_string_value(self.maker_order_id),
            ),
        ]
    }

    fn live_public_trade(
        &self,
        trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        Some(monte_feed::PublicTradeUpdate::Coinbase(
            monte_feed::CoinbaseTradeUpdate {
                trade_update: trade,
                taker_order_id: self
                    .taker_order_id
                    .as_deref()
                    .and_then(crate::replay::parse_uuid_u128),
                maker_order_id: self
                    .maker_order_id
                    .as_deref()
                    .and_then(crate::replay::parse_uuid_u128),
            },
        ))
    }
}

fn level_from_l2_update(value: WsL2LevelUpdate<'_>) -> Result<Level> {
    Ok(Level {
        price: parse_decimal_f64(VENUE, &value.price_level, "level2 price_level")?,
        size: parse_decimal_f64(VENUE, &value.new_quantity, "level2 new_quantity")?,
    })
}

fn level_change_from_l2_update(value: WsL2LevelUpdate<'_>) -> Result<LevelChange> {
    Ok(LevelChange {
        side: side_from_coinbase_l2_code(&value.side)?,
        price: parse_decimal_f64(VENUE, &value.price_level, "level2 price_level")?,
        size: parse_decimal_f64(VENUE, &value.new_quantity, "level2 new_quantity")?,
    })
}

/// Fallback routing fields when a message does not match the fast-path prefix.
#[derive(Deserialize)]
struct WsRoute<'a> {
    #[serde(rename = "type", default, borrow, deserialize_with = "raw_field")]
    message_type: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    channel: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsL2Envelope<'a> {
    #[serde(default, borrow)]
    timestamp: Option<WsStr<'a>>,
    #[serde(default)]
    sequence_num: Option<i64>,
    #[serde(default, borrow)]
    events: Vec<WsL2Event<'a>>,
}

#[derive(Deserialize)]
struct WsL2Event<'a> {
    #[serde(rename = "type")]
    event_type: String,
    product_id: String,
    #[serde(default, borrow)]
    updates: Vec<WsL2LevelUpdate<'a>>,
}

#[derive(Clone, Deserialize)]
struct WsL2LevelUpdate<'a> {
    #[serde(borrow)]
    side: WsStr<'a>,
    #[serde(default, borrow)]
    event_time: Option<WsStr<'a>>,
    #[serde(borrow)]
    price_level: WsStr<'a>,
    #[serde(borrow)]
    new_quantity: WsStr<'a>,
}

#[derive(Deserialize)]
struct WsExchangeMatch<'a> {
    #[serde(deserialize_with = "deserialize_trade_id")]
    trade_id: String,
    #[serde(borrow)]
    product_id: WsStr<'a>,
    #[serde(borrow)]
    price: WsStr<'a>,
    #[serde(borrow)]
    size: WsStr<'a>,
    #[serde(borrow)]
    side: WsStr<'a>,
    #[serde(borrow)]
    time: WsStr<'a>,
    #[serde(default)]
    sequence: Option<i64>,
    #[serde(default)]
    taker_order_id: Option<String>,
    #[serde(default)]
    maker_order_id: Option<String>,
}

fn deserialize_trade_id<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    struct TradeIdVisitor;

    impl de::Visitor<'_> for TradeIdVisitor {
        type Value = String;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a string or integer trade_id")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Self::Value, E> {
            Ok(value.to_owned())
        }

        fn visit_string<E: de::Error>(self, value: String) -> std::result::Result<Self::Value, E> {
            Ok(value)
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<Self::Value, E> {
            Ok(value.to_string())
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<Self::Value, E> {
            Ok(value.to_string())
        }
    }

    deserializer.deserialize_any(TradeIdVisitor)
}

fn normalize_optional_order_id(value: Option<String>) -> Option<String> {
    value.and_then(|id| {
        let trimmed = id.trim();
        if trimmed.is_empty() {
            None
        } else if trimmed.len() == id.len() {
            Some(id)
        } else {
            Some(trimmed.to_owned())
        }
    })
}

/// One background rotating writer for a Coinbase market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "coinbase-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.product_id.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "coinbase".to_string()),
                ("product_id".to_string(), market.product_id.clone()),
                ("market_symbol".to_string(), market.symbol.clone()),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Coinbase",
        },
    )
}

fn side_from_coinbase_l2_code(value: &str) -> Result<Side> {
    match value.trim().to_ascii_lowercase().as_str() {
        "bid" | "buy" => Ok(Side::Buy),
        "ask" | "offer" | "sell" => Ok(Side::Sell),
        other => bail!("unsupported Coinbase level2 side {other}"),
    }
}

fn coinbase_snapshot_levels(updates: Vec<WsL2LevelUpdate<'_>>) -> Result<(Vec<Level>, Vec<Level>)> {
    let mut bids = Vec::new();
    let mut asks = Vec::new();
    for update in updates {
        let side = side_from_coinbase_l2_code(&update.side)?;
        let level = level_from_l2_update(update)?;
        match side {
            Side::Buy => bids.push(level),
            Side::Sell => asks.push(level),
        }
    }
    Ok((bids, asks))
}

fn coinbase_l2_update_timestamp_ns(
    updates: &[WsL2LevelUpdate<'_>],
    fallback_ns: i64,
) -> Result<i64> {
    let mut timestamp_ns = fallback_ns;
    for update in updates {
        let Some(event_time) = update.event_time.as_deref() else {
            continue;
        };
        let update_timestamp_ns = parse_coinbase_time_ns(event_time)?;
        if update_timestamp_ns > timestamp_ns {
            timestamp_ns = update_timestamp_ns;
        }
    }
    Ok(timestamp_ns)
}

fn parse_coinbase_time_ns(value: &str) -> Result<i64> {
    DateTime::parse_from_rfc3339(value)
        .with_context(|| format!("invalid Coinbase timestamp {value}"))?
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("Coinbase timestamp out of range: {value}"))
}

fn normalize_product_id(value: &str) -> String {
    value.trim().replace('/', "-").to_ascii_uppercase()
}

#[cfg(test)]
#[path = "coinbase_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "coinbase_latency_bench.rs"]
mod latency_bench;
