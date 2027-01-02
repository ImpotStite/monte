use crate::background_avro_writer::{BackgroundAvroWriter, WriterQueue};
use crate::config_refresh::{ConfigRefresh, recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload, TradeExtra};
use crate::lighter_merger::LighterBookMerger;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, WsStr, env_var_any, initial_lookback_env, market_data_root_env,
    now_timestamp_ns, optional_long_value, parse_decimal_f64, parse_segment_duration_env,
    raw_field, raw_str, rest_client, run_seconds_env, timestamp_ms_to_ns, timestamp_us_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    Connection, DEFAULT_SILENCE_LIMIT, Handled, RateLimited, Session, bail_lost, connect_websocket,
    drain_ready_frames, record_connections, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{SinkExt, StreamExt};
use monte_core::Side;
use monte_venues::lighter::{self, MarketDefinition, MarketKind};
use serde::Deserialize;
#[cfg(test)]
use serde_json::Value as JsonValue;
use serde_json::{json, value::RawValue};
use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
};
use tokio::time::{Duration, Instant, Interval, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "Lighter";
const LIGHTER_DATA_DIR_NAME: &str = "lighter";
const DEFAULT_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream?readonly=true";
/// Lighter allows 200 client messages per rolling minute from one address, not
/// counting websocket ping frames. Sending 150 leaves room for other clients on
/// the address.
const WS_REQUEST_INTERVAL: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 400 });
/// Consecutive book sequence gaps on one market before exiting with an error
/// rather than resubscribing forever.
const MAX_CONSECUTIVE_GAPS: u32 = 3;

struct OutboundRequest {
    message: Message,
    error_context: String,
}

impl OutboundRequest {
    fn new(body: serde_json::Value, error_context: String) -> Self {
        Self {
            message: Message::Text(body.to_string().into()),
            error_context,
        }
    }
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/lighter_market_event.avsc"))
            .context("failed to parse Lighter Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

struct App {
    ws_url: String,
    ws_auth_token: Option<String>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets_by_index: HashMap<i64, MarketRuntime>,
    /// Market indexes whose order book hit a nonce gap, to unsubscribe and
    /// resubscribe for a fresh `subscribed/order_book` snapshot.
    resubscribe: Vec<i64>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("lighter-market-data-writer");
        let publisher_session_id = new_publisher_session_id("lighter");
        let markets_by_index = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.market_index,
                    MarketRuntime {
                        config: market.clone(),
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                "LIGHTER",
                                &market.market_type.instrument_symbol(&market.symbol),
                                Some(market.market_type.as_str()),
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
                        last_nonce: None,
                        consecutive_gaps: 0,
                        min_trade_timestamp_ns: config.min_trade_timestamp_ns(recording_start_ns),
                        last_trade_id: None,
                        resume_after_trade_id: None,
                        book_merger: LighterBookMerger::new(),
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        if markets_by_index.is_empty() {
            bail!("Lighter config must contain at least one market");
        }
        Ok(Self {
            ws_url: config.ws_url,
            ws_auth_token: config.ws_auth_token,
            run_seconds: config.run_seconds,
            schema,
            markets_by_index,
            resubscribe: Vec::new(),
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
        // Editing the recorded instruments file adds its new markets.
        let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        // One timer paces every connection's requests: Lighter limits them
        // per address, so a reconnect must not start a new allowance. `Delay`
        // keeps a late request from being followed early by the next.
        let mut request_tick = interval(WS_REQUEST_INTERVAL);
        request_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let steps = (Self::connect, Self::record, Self::forget_books);
        record_connections(
            crate::events::ConnectionLog::new("lighter"),
            self.run_seconds,
            self,
            (refresh, request_tick),
            steps,
        )
        .await
    }

    /// Connect only: `record` sends the subscriptions, paced.
    async fn connect(&mut self) -> Result<Connection> {
        match connect_websocket(&self.ws_url).await {
            // Wait out the rate-limit window here: a restart would forget
            // `last_trade_id`, and with it the trades to recover.
            Err(WsError::Http(response)) if response.status().as_u16() == 429 => {
                Err(anyhow::Error::new(RateLimited(format!(
                    "Lighter refused {}: too many requests (HTTP 429)",
                    self.ws_url
                ))))
            }
            result => result.with_context(|| format!("failed to connect {}", self.ws_url)),
        }
    }

    /// Record from a connection until it is lost or the recorder stops.
    async fn record(
        &mut self,
        (mut ws, receive_clock): Connection,
        (config_refresh, request_tick): &mut (ConfigRefresh<Config>, Interval),
        (shutdown, stop_at, health): Session<'_>,
    ) -> Result<()> {
        let mut outbound = self.initial_requests();
        let mut heartbeat = skip_interval(Duration::from_secs(20));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail_lost!("Lighter websocket silent for {}s", DEFAULT_SILENCE_LIMIT.as_secs());
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                refresh = recv_refresh(config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(new_config, &mut outbound)?;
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
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .context("failed to send Lighter ping")?;
                }
                _ = request_tick.tick(), if !outbound.is_empty() => {
                    let request = outbound
                        .pop_front()
                        .expect("the select guard checked the outbound queue");
                    ws.send(request.message)
                        .await
                        .with_context(|| request.error_context)?;
                }
                message = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(
                        &mut ws,
                        &receive_clock,
                        message,
                        "Lighter",
                        |text, ts| self.handle_text(text, ts).map(|handled| health.note(handled)),
                    )
                    .await?;
                }
            }
            // Publish what the frames, timers and snapshots just handled gathered
            // before queuing any outbound resubscribe frames.
            self.flush_live()?;
            self.queue_lost_book_resubscriptions(&mut outbound);
        }

        Ok(())
    }

    /// Forget the lost connection's books: an empty `Snapshot`, published at
    /// once, for each market that had one, until the new connection seeds it.
    fn forget_books(&mut self) -> Result<Vec<WriterQueue>> {
        self.resubscribe.clear();
        let now_ns = now_timestamp_ns()?;
        for (&market_index, market) in &mut self.markets_by_index {
            market.consecutive_gaps = 0;
            market.resume_after_trade_id = market.last_trade_id;
            market.book_merger.reset();
            if market.last_nonce.take().is_none() {
                continue;
            }
            market.append_event(LighterEvent {
                timestamp_ns: now_ns,
                received_timestamp_ns: now_ns,
                market_type: market.config.market_type,
                symbol: market.config.symbol.clone(),
                market_index,
                source_sequence: None,
                offset: None,
                begin_nonce: None,
                payload: LighterPayload::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                },
            })?;
        }
        self.flush_live()?;
        Ok(self
            .markets_by_index
            .values()
            .map(|market| market.writer.rotation_queue())
            .collect())
    }

    fn initial_requests(&self) -> VecDeque<OutboundRequest> {
        let mut outbound = VecDeque::new();
        if let Some(auth_token) = &self.ws_auth_token {
            outbound.push_back(OutboundRequest::new(
                json!({"type": "auth", "auth": auth_token}),
                "failed to send Lighter websocket auth".to_string(),
            ));
        }
        let mut market_indexes = self.markets_by_index.keys().copied().collect::<Vec<_>>();
        market_indexes.sort_unstable();
        Self::queue_subscriptions(&mut outbound, &market_indexes);
        outbound
    }

    fn queue_lost_book_resubscriptions(&mut self, outbound: &mut VecDeque<OutboundRequest>) {
        if self.resubscribe.is_empty() {
            return;
        }
        let market_indexes = std::mem::take(&mut self.resubscribe);
        for market_index in market_indexes {
            outbound.push_back(OutboundRequest::new(
                json!({"type": "unsubscribe", "channel": format!("order_book/{market_index}")}),
                format!("failed to unsubscribe Lighter order_book/{market_index}"),
            ));
            outbound.push_back(Self::subscription_request("order_book", market_index));
        }
    }

    fn refresh_config(
        &mut self,
        new_config: Config,
        outbound: &mut VecDeque<OutboundRequest>,
    ) -> Result<()> {
        if new_config.ws_url != self.ws_url {
            crate::events::restart_required(
                "lighter",
                crate::events::RestartSetting::Connection,
                "websocket URL",
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets_by_index.contains_key(&market.market_index))
            .cloned()
            .collect::<Vec<_>>();
        let added: Vec<i64> = new_markets
            .iter()
            .map(|market| market.market_index)
            .collect();
        Self::queue_subscriptions(outbound, &added);
        for market in new_markets {
            self.add_market(&new_config, market.clone())?;
            crate::events::market_added("lighter", None, &market.symbol);
        }
        Ok(())
    }

    /// Every market's book and trades before any `ticker`: requests are paced,
    /// a market has no valid book until its own is sent, and the few recent
    /// trades a subscribe brings cover a gap only if it is sent soon. `ticker`
    /// only refreshes the top of a book already seeded.
    fn queue_subscriptions(outbound: &mut VecDeque<OutboundRequest>, market_indexes: &[i64]) {
        for &market_index in market_indexes {
            for channel in ["order_book", "trade"] {
                outbound.push_back(Self::subscription_request(channel, market_index));
            }
        }
        for &market_index in market_indexes {
            outbound.push_back(Self::subscription_request("ticker", market_index));
        }
    }

    fn subscription_request(channel: &str, market_index: i64) -> OutboundRequest {
        OutboundRequest::new(
            json!({"type": "subscribe", "channel": format!("{channel}/{market_index}")}),
            format!("failed to subscribe Lighter {channel}/{market_index}"),
        )
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        self.markets_by_index.insert(
            market.market_index,
            MarketRuntime {
                config: market.clone(),
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        "LIGHTER",
                        &market.market_type.instrument_symbol(&market.symbol),
                        Some(market.market_type.as_str()),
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
                last_nonce: None,
                consecutive_gaps: 0,
                min_trade_timestamp_ns: config.min_trade_timestamp_ns(recording_start_ns),
                last_trade_id: None,
                resume_after_trade_id: None,
                book_merger: LighterBookMerger::new(),
            },
        );
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        recorder_output::close_expired(
            self.markets_by_index.values_mut().map(|m| &mut m.writer),
            now_ns,
        )
    }

    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_all(&mut self.markets_by_index, |m| (&mut m.live, &mut m.writer))
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets_by_index.values_mut().map(|m| &mut m.writer))
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        // Fast path: Lighter mainnet frames lead with `{"channel":"<kind>:<idx>",...}`.
        // Routing by prefix avoids scanning the entire JSON payload twice; frames
        // with whitespace, reordered keys, or control frames (e.g. `unsubscribed/`,
        // `connected`, `authenticated`) fall through to the general `WsRoute` path.
        if let Some(rest) = text.strip_prefix(r#"{"channel":""#) {
            if rest.starts_with("order_book:") {
                if let Ok(message) = serde_json::from_str::<WsOrderBookMessage<'_>>(text) {
                    return self.apply_order_book(message, received_timestamp_ns);
                }
            } else if rest.starts_with("ticker:") {
                if let Ok(message) = serde_json::from_str::<WsTickerMessage<'_>>(text) {
                    return self.apply_ticker(message, received_timestamp_ns);
                }
            } else if rest.starts_with("trade:")
                && let Ok(message) = serde_json::from_str::<WsTradeMessage<'_>>(text)
                && message.error.is_none_or(|raw| raw.get() == "null")
                && message.message_type.as_deref() != Some("error")
            {
                return self.apply_trades(message, received_timestamp_ns);
            }
        }
        let route: WsRoute =
            serde_json::from_str(text).with_context(|| format!("bad Lighter message {text}"))?;
        let message_type = route.message_type.and_then(raw_str);
        let message_type = message_type.as_deref();
        if route.error.is_some_and(|raw| raw.get() != "null") || message_type == Some("error") {
            bail!("Lighter websocket error: {text}");
        }
        if message_type.is_some_and(|kind| kind.starts_with("unsubscribed/")) {
            return Ok(Handled::Control);
        }
        let Some(channel) = route.channel.and_then(raw_str) else {
            return Ok(Handled::Control);
        };
        if channel.starts_with("order_book:") {
            if is_order_book_snapshot(message_type) || message_type == Some("update/order_book") {
                let message: WsOrderBookMessage<'_> = serde_json::from_str(text)
                    .context("failed to decode Lighter order_book message")?;
                self.apply_order_book(message, received_timestamp_ns)
            } else {
                Ok(Handled::Control)
            }
        } else if channel.starts_with("ticker:") {
            if is_ticker_message(message_type) {
                let message: WsTickerMessage<'_> = serde_json::from_str(text)
                    .context("failed to decode Lighter ticker message")?;
                self.apply_ticker(message, received_timestamp_ns)
            } else {
                Ok(Handled::Control)
            }
        } else if channel.starts_with("trade:") {
            let message: WsTradeMessage =
                serde_json::from_str(text).context("failed to decode Lighter trade message")?;
            self.apply_trades(message, received_timestamp_ns)
        } else {
            Ok(Handled::Control)
        }
    }

    fn apply_order_book(
        &mut self,
        message: WsOrderBookMessage<'_>,
        received_timestamp_ns: i64,
    ) -> Result<Handled> {
        let market_index = parse_channel_market_index(&message.channel, "order_book")?;
        let Some(market) = self.markets_by_index.get_mut(&market_index) else {
            return Ok(Handled::Control);
        };
        let timestamp_ns = message
            .order_book
            .last_updated_at
            .or(message.last_updated_at)
            .map(|value| timestamp_us_to_ns(VENUE, value))
            .transpose()?
            .or(message
                .timestamp
                .map(|value| timestamp_ms_to_ns(VENUE, value))
                .transpose()?)
            .unwrap_or(received_timestamp_ns);
        // Unlike trades, book snapshots and updates are not dropped as older
        // than the lookback: a consumer applies each update to the book the
        // records before it built, and dropping the initial snapshot would
        // leave the book unsynced.
        let source_sequence = message.order_book.nonce;
        let offset = message.order_book.offset.or(message.offset);
        let begin_nonce = message.order_book.begin_nonce;
        let message_type = message.message_type.as_deref();
        let payload = if is_order_book_snapshot(message_type) {
            let Some(nonce) = source_sequence else {
                bail!(
                    "Lighter {} (market {}) order_book snapshot missing nonce",
                    market.config.symbol,
                    market_index,
                );
            };
            market.last_nonce = Some(nonce);
            self.resubscribe.retain(|&idx| idx != market_index);
            let bids = levels_from_ws(message.order_book.bids, "order_book bid")?;
            let asks = levels_from_ws(message.order_book.asks, "order_book ask")?;
            market.book_merger.apply_snapshot(nonce, &bids, &asks);
            LighterPayload::Snapshot { bids, asks }
        } else if message_type == Some("update/order_book") {
            match check_order_book_nonce(market.last_nonce, begin_nonce, source_sequence) {
                None | Some(NonceCheck::Stale) => return Ok(Handled::MarketData),
                Some(NonceCheck::Gap {
                    expected_begin_nonce,
                    got_begin_nonce,
                }) => {
                    market.consecutive_gaps += 1;
                    if market.consecutive_gaps >= MAX_CONSECUTIVE_GAPS {
                        bail!(
                            "Lighter {} (market {}) order_book hit {} consecutive sequence gaps (expected begin_nonce={expected_begin_nonce}, got begin_nonce={got_begin_nonce:?}, nonce={source_sequence:?})",
                            market.config.symbol,
                            market_index,
                            market.consecutive_gaps,
                        );
                    }
                    crate::events::BookGap {
                        venue: "lighter",
                        symbol: Some(&market.config.symbol),
                        expected: Some(expected_begin_nonce),
                        got: got_begin_nonce,
                        gaps_in_a_row: Some(market.consecutive_gaps),
                        ..Default::default()
                    }
                    .log();
                    market.last_nonce = None;
                    market.book_merger.reset();
                    // Emit an empty snapshot marker so live and replay consumers
                    // unseed the book until the resubscribe snapshot arrives.
                    market.append_event(LighterEvent {
                        timestamp_ns,
                        received_timestamp_ns,
                        market_type: market.config.market_type,
                        symbol: market.config.symbol.clone(),
                        market_index,
                        source_sequence: None,
                        offset: None,
                        begin_nonce: None,
                        payload: LighterPayload::Snapshot {
                            bids: Vec::new(),
                            asks: Vec::new(),
                        },
                    })?;
                    if !self.resubscribe.contains(&market_index) {
                        self.resubscribe.push(market_index);
                    }
                    return Ok(Handled::MarketData);
                }
                Some(NonceCheck::Apply) => {
                    market.consecutive_gaps = 0;
                    market.last_nonce = source_sequence;
                    let raw_changes =
                        level_changes_from_ws(message.order_book.bids, message.order_book.asks)?;
                    let nonce = source_sequence.expect("NonceCheck::Apply requires nonce");
                    let changes = market.book_merger.apply_book_delta(nonce, &raw_changes);
                    if changes.is_empty() {
                        return Ok(Handled::MarketData);
                    }
                    LighterPayload::L2Update { changes }
                }
            }
        } else {
            return Ok(Handled::Control);
        };

        market.append_event(LighterEvent {
            timestamp_ns,
            received_timestamp_ns,
            market_type: market.config.market_type,
            symbol: market.config.symbol.clone(),
            market_index,
            source_sequence,
            offset,
            begin_nonce,
            payload,
        })?;
        Ok(Handled::MarketData)
    }

    fn apply_ticker(
        &mut self,
        message: WsTickerMessage<'_>,
        received_timestamp_ns: i64,
    ) -> Result<Handled> {
        if !is_ticker_message(message.message_type.as_deref()) {
            return Ok(Handled::Control);
        }
        let market_index = parse_channel_market_index(&message.channel, "ticker")?;
        let Some(market) = self.markets_by_index.get_mut(&market_index) else {
            return Ok(Handled::Control);
        };
        let Some(nonce) = message.nonce else {
            return Ok(Handled::Control);
        };
        let timestamp_ns = message
            .ticker
            .last_updated_at
            .or(message.last_updated_at)
            .map(|value| timestamp_us_to_ns(VENUE, value))
            .transpose()?
            .or(message
                .timestamp
                .map(|value| timestamp_ms_to_ns(VENUE, value))
                .transpose()?)
            .unwrap_or(received_timestamp_ns);
        let best_bid = message
            .ticker
            .b
            .map(|level| {
                Ok::<_, anyhow::Error>(Level {
                    price: parse_decimal_f64(VENUE, &level.price, "ticker bid price")?,
                    size: parse_decimal_f64(VENUE, &level.size, "ticker bid size")?,
                })
            })
            .transpose()?;
        let best_ask = message
            .ticker
            .a
            .map(|level| {
                Ok::<_, anyhow::Error>(Level {
                    price: parse_decimal_f64(VENUE, &level.price, "ticker ask price")?,
                    size: parse_decimal_f64(VENUE, &level.size, "ticker ask size")?,
                })
            })
            .transpose()?;
        let changes = market.book_merger.apply_bbo(nonce, best_bid, best_ask);
        if changes.is_empty() {
            return Ok(Handled::MarketData);
        }
        market.append_event(LighterEvent {
            timestamp_ns,
            received_timestamp_ns,
            market_type: market.config.market_type,
            symbol: market.config.symbol.clone(),
            market_index,
            source_sequence: Some(nonce),
            offset: None,
            begin_nonce: None,
            payload: LighterPayload::L2Update { changes },
        })?;
        Ok(Handled::MarketData)
    }

    fn apply_trades(
        &mut self,
        message: WsTradeMessage<'_>,
        received_timestamp_ns: i64,
    ) -> Result<Handled> {
        let market_index = parse_channel_market_index(&message.channel, "trade")?;
        let Some(market) = self.markets_by_index.get_mut(&market_index) else {
            return Ok(Handled::Control);
        };
        let mut handled = Handled::Control;
        let mut first = true;
        for trade in message.trades.into_iter().chain(message.liquidation_trades) {
            handled = Handled::MarketData;
            market.last_trade_id = market.last_trade_id.max(Some(trade.trade_id));
            if Some(trade.trade_id) <= market.resume_after_trade_id {
                continue;
            }
            let timestamp_ns = trade
                .transaction_time
                .map(|value| timestamp_us_to_ns(VENUE, value))
                .transpose()?
                .unwrap_or(timestamp_ms_to_ns(VENUE, trade.timestamp)?);
            if timestamp_ns < market.min_trade_timestamp_ns {
                continue;
            }
            if first {
                market.live.start_trade_batch(received_timestamp_ns);
            }
            market.append_event(LighterEvent {
                timestamp_ns,
                received_timestamp_ns,
                market_type: market.config.market_type,
                symbol: market.config.symbol.clone(),
                market_index,
                source_sequence: Some(trade.trade_id),
                offset: None,
                begin_nonce: None,
                payload: LighterPayload::Trade {
                    side: side_from_maker_ask(trade.is_maker_ask),
                    price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                    size: parse_decimal_f64(VENUE, &trade.size, "trade size")?,
                    trade_id: trade
                        .trade_id_str
                        .unwrap_or_else(|| trade.trade_id.to_string()),
                    extra: LighterTradeExtra {
                        batch_start: std::mem::take(&mut first),
                        trade_id: u64::try_from(trade.trade_id).ok(),
                        trade_type: trade.trade_type,
                        tx_hash: trade.tx_hash,
                        is_maker_ask: trade.is_maker_ask,
                        ask_account_id: trade.ask_account_id,
                        bid_account_id: trade.bid_account_id,
                        ask_order_id: trade.ask_id,
                        bid_order_id: trade.bid_id,
                    },
                },
            })?;
        }
        Ok(handled)
    }
}

struct MarketRuntime {
    config: MarketConfig,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    /// Last applied order-book `nonce`, or `None` while waiting for a snapshot.
    last_nonce: Option<i64>,
    consecutive_gaps: u32,
    /// Older trades, sent on subscribing, are from before this market was recorded.
    min_trade_timestamp_ns: i64,
    /// Highest trade ID received. Lighter's IDs increase from message to message.
    last_trade_id: Option<i64>,
    /// `last_trade_id` when the last connection was lost. Subscribing brings
    /// the latest trades again: those up to this one are already recorded,
    /// and later ones were missed while disconnected.
    resume_after_trade_id: Option<i64>,
    /// Merges per-nonce `ticker` BBO updates with 50 ms batched `order_book` deltas.
    book_merger: LighterBookMerger,
}

impl MarketRuntime {
    fn append_event(&mut self, event: LighterEvent) -> Result<()> {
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
    fn publish_live_event(&mut self, event: &LighterEvent) -> i64 {
        let venue_ts = crate::replay::venue_time(event.timestamp_ns, event.received_timestamp_ns);
        let updates = event.payload.live_updates_for(
            ArchivedTradeSide::Aggressor,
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
    ws_auth_token: Option<String>,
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

    /// The recorder's settings, with the definition of every market its
    /// recorded instruments file lists, looked up on `orderBooks`. The config
    /// watcher re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let market_indexes = recorded_market_indexes()?;
        let ws_url = env_var_any(&["LIGHTER_WS_URL", "WS_URL"])
            .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let ws_auth_token = env_var_any(&["LIGHTER_WS_AUTH_TOKEN"])
            .map(|token| token.trim().to_string())
            .filter(|token| !token.is_empty());
        let rest_url = env_var_any(&["LIGHTER_REST_URL"])
            .unwrap_or_else(|| lighter::DEFAULT_REST_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(LIGHTER_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let http = rest_client("the Lighter REST client")?;
        let markets = lighter::fetch_definitions(&http, &rest_url, &market_indexes)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Lighter markets")?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            ws_url,
            ws_auth_token,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            markets,
        })
    }
}

/// One entry of the recorded instruments file: a Lighter market index, `91`.
/// The instrument ID comes from the naming rule in `monte_venues::lighter`,
/// never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_index: i64,
}

fn recorded_market_indexes() -> Result<Vec<i64>> {
    let mut indexes = Vec::new();
    for RecordedMarket { market_index } in load_recorded::<RecordedMarket>()? {
        ensure!(
            market_index >= 0,
            "invalid Lighter market index {market_index}"
        );
        ensure!(
            !indexes.contains(&market_index),
            "Lighter market {market_index} is listed twice"
        );
        indexes.push(market_index);
    }
    Ok(indexes)
}

#[derive(Clone)]
struct MarketConfig {
    market_type: LighterMarketType,
    /// The market's directory and the `symbol` its rows carry: `MON`.
    symbol: String,
    market_index: i64,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        let market_type = match definition.kind {
            MarketKind::Perp => LighterMarketType::Perp,
            MarketKind::Spot => LighterMarketType::Spot,
        };
        let symbol = definition.market_dir();
        ensure!(
            market_type.instrument_symbol(&symbol) == definition.symbol(),
            "Lighter market {} is named {}, which its directory {symbol} does not give",
            definition.market_index,
            definition.instrument
        );
        Ok(Self {
            market_type,
            symbol,
            market_index: definition.market_index,
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Lighter market definition")?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LighterMarketType {
    Perp,
    Spot,
}

impl LighterMarketType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Perp => "perp",
            Self::Spot => "spot",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Perp => format!("{symbol}USDCP"),
            Self::Spot => symbol.to_string(),
        }
    }
}

#[derive(Clone)]
struct LighterEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    market_type: LighterMarketType,
    symbol: String,
    market_index: i64,
    source_sequence: Option<i64>,
    offset: Option<i64>,
    begin_nonce: Option<i64>,
    payload: LighterPayload,
}

impl LighterEvent {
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
            ("offset".to_string(), optional_long_value(self.offset)),
            (
                "beginNonce".to_string(),
                optional_long_value(self.begin_nonce),
            ),
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            (
                "marketType".to_string(),
                Value::String(self.market_type.as_str().to_string()),
            ),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("marketIndex".to_string(), Value::Long(self.market_index)),
            ("payload".to_string(), payload),
        ])
    }
}

type LighterPayload = LevelPayload<LighterTradeExtra>;

#[derive(Clone)]
struct LighterTradeExtra {
    batch_start: bool,
    trade_id: Option<u64>,
    trade_type: String,
    tx_hash: String,
    is_maker_ask: bool,
    ask_account_id: Option<i64>,
    bid_account_id: Option<i64>,
    ask_order_id: Option<i64>,
    bid_order_id: Option<i64>,
}

impl TradeExtra for LighterTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            ("tradeType".to_string(), Value::String(self.trade_type)),
            ("txHash".to_string(), Value::String(self.tx_hash)),
            ("isMakerAsk".to_string(), Value::Boolean(self.is_maker_ask)),
            (
                "askAccountId".to_string(),
                optional_long_value(self.ask_account_id),
            ),
            (
                "bidAccountId".to_string(),
                optional_long_value(self.bid_account_id),
            ),
            (
                "askOrderId".to_string(),
                optional_long_value(self.ask_order_id),
            ),
            (
                "bidOrderId".to_string(),
                optional_long_value(self.bid_order_id),
            ),
            ("batchStart".to_string(), Value::Boolean(self.batch_start)),
        ]
    }

    fn live_public_trade(
        &self,
        trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        Some(monte_feed::PublicTradeUpdate::Lighter(
            monte_feed::LighterTradeUpdate {
                trade_id: self.trade_id,
                trade_type: Some(self.trade_type.clone()),
                trade_update: trade,
                tx_hash: crate::replay::parse_hex_bytes::<40>(&self.tx_hash),
                is_maker_ask: Some(self.is_maker_ask),
                ask_account_id: self.ask_account_id.and_then(|v| u64::try_from(v).ok()),
                bid_account_id: self.bid_account_id.and_then(|v| u64::try_from(v).ok()),
                ask_order_id: self.ask_order_id.and_then(|v| u64::try_from(v).ok()),
                bid_order_id: self.bid_order_id.and_then(|v| u64::try_from(v).ok()),
            },
        ))
    }
}

/// The fields a message is routed on, `Some` when present.
#[derive(Deserialize)]
struct WsRoute<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    channel: Option<&'a RawValue>,
    #[serde(rename = "type", default, borrow, deserialize_with = "raw_field")]
    message_type: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsOrderBookMessage<'a> {
    #[serde(borrow)]
    channel: WsStr<'a>,
    #[serde(default)]
    last_updated_at: Option<i64>,
    #[serde(default)]
    offset: Option<i64>,
    #[serde(borrow)]
    order_book: WsOrderBook<'a>,
    #[serde(default)]
    timestamp: Option<i64>,
    #[serde(rename = "type", default, borrow)]
    message_type: Option<WsStr<'a>>,
}

#[derive(Deserialize)]
struct WsOrderBook<'a> {
    #[serde(default, borrow)]
    asks: Vec<WsLevel<'a>>,
    #[serde(default, borrow)]
    bids: Vec<WsLevel<'a>>,
    #[serde(default)]
    offset: Option<i64>,
    #[serde(default)]
    nonce: Option<i64>,
    #[serde(default)]
    begin_nonce: Option<i64>,
    #[serde(default)]
    last_updated_at: Option<i64>,
}

#[derive(Deserialize)]
struct WsLevel<'a> {
    #[serde(borrow)]
    price: WsStr<'a>,
    #[serde(borrow)]
    size: WsStr<'a>,
}

#[derive(Deserialize)]
struct WsTickerMessage<'a> {
    #[serde(borrow)]
    channel: WsStr<'a>,
    #[serde(default)]
    last_updated_at: Option<i64>,
    #[serde(default)]
    nonce: Option<i64>,
    #[serde(borrow)]
    ticker: WsTicker<'a>,
    #[serde(default)]
    timestamp: Option<i64>,
    #[serde(rename = "type", default, borrow)]
    message_type: Option<WsStr<'a>>,
}

#[derive(Deserialize)]
struct WsTicker<'a> {
    #[serde(default, borrow)]
    a: Option<WsLevel<'a>>,
    #[serde(default, borrow)]
    b: Option<WsLevel<'a>>,
    #[serde(default)]
    last_updated_at: Option<i64>,
}

#[derive(Deserialize)]
struct WsTradeMessage<'a> {
    #[serde(borrow)]
    channel: WsStr<'a>,
    #[serde(rename = "type", default, borrow)]
    message_type: Option<WsStr<'a>>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    error: Option<&'a RawValue>,
    #[serde(default)]
    trades: Vec<WsTrade>,
    #[serde(default)]
    liquidation_trades: Vec<WsTrade>,
}

#[derive(Deserialize)]
struct WsTrade {
    trade_id: i64,
    #[serde(default)]
    trade_id_str: Option<String>,
    tx_hash: String,
    #[serde(rename = "type")]
    trade_type: String,
    size: String,
    price: String,
    is_maker_ask: bool,
    timestamp: i64,
    #[serde(default)]
    transaction_time: Option<i64>,
    #[serde(default)]
    ask_account_id: Option<i64>,
    #[serde(default)]
    bid_account_id: Option<i64>,
    #[serde(default)]
    ask_id: Option<i64>,
    #[serde(default)]
    bid_id: Option<i64>,
}

/// One background rotating writer for a Lighter market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "lighter-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.market_type.as_str()).join("events"),
            market_dir: market.symbol.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "lighter".to_string()),
                (
                    "market_type".to_string(),
                    market.market_type.as_str().to_string(),
                ),
                ("symbol".to_string(), market.symbol.clone()),
                ("market_index".to_string(), market.market_index.to_string()),
                (
                    "instrument".to_string(),
                    format!(
                        "LIGHTER.{}",
                        market.market_type.instrument_symbol(&market.symbol)
                    ),
                ),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Lighter",
        },
    )
}

fn levels_from_ws(values: Vec<WsLevel<'_>>, field: &str) -> Result<Vec<Level>> {
    values
        .into_iter()
        .map(|level| {
            Ok(Level {
                price: parse_decimal_f64(VENUE, &level.price, field)?,
                size: parse_decimal_f64(VENUE, &level.size, field)?,
            })
        })
        .collect()
}

fn level_changes_from_ws(
    bids: Vec<WsLevel<'_>>,
    asks: Vec<WsLevel<'_>>,
) -> Result<Vec<LevelChange>> {
    let mut changes = Vec::with_capacity(bids.len() + asks.len());
    for level in bids {
        changes.push(LevelChange {
            side: Side::Buy,
            price: parse_decimal_f64(VENUE, &level.price, "order_book bid price")?,
            size: parse_decimal_f64(VENUE, &level.size, "order_book bid size")?,
        });
    }
    for level in asks {
        changes.push(LevelChange {
            side: Side::Sell,
            price: parse_decimal_f64(VENUE, &level.price, "order_book ask price")?,
            size: parse_decimal_f64(VENUE, &level.size, "order_book ask size")?,
        });
    }
    Ok(changes)
}

fn side_from_maker_ask(is_maker_ask: bool) -> Side {
    if is_maker_ask { Side::Buy } else { Side::Sell }
}

fn is_order_book_snapshot(message_type: Option<&str>) -> bool {
    matches!(message_type, Some("subscribed/order_book") | None)
}

fn is_ticker_message(message_type: Option<&str>) -> bool {
    matches!(
        message_type,
        Some("subscribed/ticker") | Some("update/ticker") | None
    )
}

/// Outcome of checking a Lighter `update/order_book` message's `(begin_nonce, nonce)`
/// against the last applied order-book `nonce`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NonceCheck {
    /// Update connects cleanly to the previous `nonce` (`begin_nonce == prev_nonce`).
    Apply,
    /// Stale or duplicate update (`nonce <= prev_nonce`); ignore without resyncing.
    Stale,
    /// Sequence gap (`begin_nonce != Some(prev_nonce)` or missing `nonce`);
    /// caller must unseed, invalidate, and resubscribe.
    Gap {
        expected_begin_nonce: i64,
        got_begin_nonce: Option<i64>,
    },
}

fn check_order_book_nonce(
    last_nonce: Option<i64>,
    begin_nonce: Option<i64>,
    nonce: Option<i64>,
) -> Option<NonceCheck> {
    let prev = last_nonce?;
    let Some(nonce) = nonce else {
        return Some(NonceCheck::Gap {
            expected_begin_nonce: prev,
            got_begin_nonce: begin_nonce,
        });
    };
    if nonce <= prev {
        return Some(NonceCheck::Stale);
    }
    if begin_nonce == Some(prev) {
        Some(NonceCheck::Apply)
    } else {
        Some(NonceCheck::Gap {
            expected_begin_nonce: prev,
            got_begin_nonce: begin_nonce,
        })
    }
}

fn parse_channel_market_index(channel: &str, prefix: &str) -> Result<i64> {
    let expected_prefix = format!("{prefix}:");
    let value = channel.strip_prefix(&expected_prefix).ok_or_else(|| {
        anyhow!("Lighter channel {channel} does not start with {expected_prefix}")
    })?;
    value
        .parse::<i64>()
        .with_context(|| format!("invalid Lighter channel market index: {channel}"))
}

#[cfg(test)]
#[path = "lighter_tests.rs"]
mod tests;
