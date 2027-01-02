//! Travix public WebSocket market data recorder.
//!
//! Subscribes to `v1_orderbook/<pair_id>` (initial snapshot + strictly
//! sequenced incremental diffs with `book_epoch` and `fnv1a64` checksums) and
//! `v1_trades/<pair_id>` on a single WebSocket connection. Maintains a local
//! book per market, archives minute book images for fast replay seeding, and
//! emits an empty-snapshot unseed marker on any sequence gap, epoch change,
//! checksum mismatch, or crossed book before resubscribing.

mod wire;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::events::{BookLoss, LostReason};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, is_print};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::local_book::SequencedLocalBook;
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, IMAGE_TICK, ShutdownSignal, env_var_any, initial_lookback_env,
    market_data_root_env, next_image_ns, now_timestamp_ns, parse_decimal_f64,
    parse_segment_duration_env, periodic_images_enabled, rest_client, run_seconds_env,
    timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::{Codec, Schema};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::Side;
use monte_venues::travix;
use serde::Deserialize;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use wire::{
    DEFAULT_CHECKSUM_DEPTH, OrderbookContents, TradeItem, TravixPayload, TravixTradeExtra, VENUE,
    WsEnvelope, compute_fnv1a64_checksum, encode_avro_event, parse_raw_levels,
};

const TRAVIX_DATA_DIR_NAME: &str = "travix";
/// Consecutive orderbook resyncs on one market before exiting with an error.
const MAX_CONSECUTIVE_GAPS: u32 = 3;
/// Heartbeat interval matching Travix's frontend WebSocket client (25s).
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/travix_market_event.avsc"))
            .context("failed to parse Travix Avro schema")?,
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
    pair_id: i64,
    venue_symbol: String,
    instrument_symbol: String,
    market_dir: String,
    definition_json: String,
}

impl Config {
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(TRAVIX_DATA_DIR_NAME);
        let ws_url = env_var_any(&["TRAVIX_WS_URL", "TRAVIX_PUBLIC_WS_URL"])
            .unwrap_or_else(|| travix::DEFAULT_WS_URL.to_string());
        let rest_url = env_var_any(&["TRAVIX_REST_URL", "TRAVIX_API_URL"])
            .unwrap_or_else(|| travix::DEFAULT_REST_URL.to_string());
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
            "Travix recorded instruments must contain at least one symbol"
        );
        let http = rest_client("Travix")?;
        let definitions = travix::fetch_definitions(&http, &rest_url, &symbols)
            .await
            .map_err(|err| anyhow::anyhow!(err))?;
        let markets = definitions
            .into_iter()
            .map(|def| {
                let definition_json = serde_json::to_string(&def)
                    .context("failed to serialize Travix MarketDefinition")?;
                Ok(MarketConfig {
                    pair_id: def.pair_id,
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

struct MarketRuntime {
    config: MarketConfig,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    book: SequencedLocalBook,
    /// Exact wire decimal strings keyed by price bits for FNV-1a64 checksums.
    raw_bids: BTreeMap<u64, (String, String)>,
    raw_asks: BTreeMap<u64, (String, String)>,
    book_epoch: Option<String>,
    last_checksum: Option<String>,
    consecutive_gaps: u32,
    next_image_ns: i64,
}

impl MarketRuntime {
    fn invalidate_book(&mut self) {
        self.book.invalidate();
        self.raw_bids.clear();
        self.raw_asks.clear();
        self.book_epoch = None;
        self.last_checksum = None;
    }

    fn reset_raw_book(
        &mut self,
        bids: &[(String, String, f64, f64)],
        asks: &[(String, String, f64, f64)],
    ) {
        self.raw_bids.clear();
        self.raw_asks.clear();
        for (raw_p, raw_q, p, q) in bids {
            if *q > 0.0 {
                self.raw_bids
                    .insert(p.to_bits(), (raw_p.clone(), raw_q.clone()));
            }
        }
        for (raw_p, raw_q, p, q) in asks {
            if *q > 0.0 {
                self.raw_asks
                    .insert(p.to_bits(), (raw_p.clone(), raw_q.clone()));
            }
        }
    }

    fn apply_raw_changes(&mut self, changes: &[(Side, String, String, f64, f64)]) {
        for (side, raw_p, raw_q, p, q) in changes {
            let map = match side {
                Side::Buy => &mut self.raw_bids,
                Side::Sell => &mut self.raw_asks,
            };
            if *q > 0.0 {
                map.insert(p.to_bits(), (raw_p.clone(), raw_q.clone()));
            } else {
                map.remove(&p.to_bits());
            }
        }
    }

    fn is_crossed(&self) -> bool {
        match (
            self.raw_bids.keys().next_back(),
            self.raw_asks.keys().next(),
        ) {
            (Some(&best_bid), Some(&best_ask)) => {
                f64::from_bits(best_bid) >= f64::from_bits(best_ask)
            }
            _ => false,
        }
    }

    fn compute_checksum(&self, depth: usize) -> String {
        compute_fnv1a64_checksum(&self.raw_bids, &self.raw_asks, depth)
    }
}

struct App {
    ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets_by_pair_id: HashMap<i64, MarketRuntime>,
    resubscribe: Vec<i64>,
    min_event_timestamp_ns: i64,
    periodic_images: bool,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("travix-market-data-writer");
        let publisher_session_id = new_publisher_session_id("travix");
        let markets_by_pair_id = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.pair_id,
                    MarketRuntime {
                        config: market.clone(),
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                travix::VENUE,
                                &market.instrument_symbol,
                                None,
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
                        book: SequencedLocalBook::default(),
                        raw_bids: BTreeMap::new(),
                        raw_asks: BTreeMap::new(),
                        book_epoch: None,
                        last_checksum: None,
                        consecutive_gaps: 0,
                        next_image_ns: next_image_ns(recording_start_ns),
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        if markets_by_pair_id.is_empty() {
            bail!("Travix config must contain at least one market");
        }
        Ok(Self {
            ws_url: config.ws_url,
            run_seconds: config.run_seconds,
            schema,
            markets_by_pair_id,
            resubscribe: Vec::new(),
            min_event_timestamp_ns,
            periodic_images: periodic_images_enabled(),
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
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        let pair_ids: Vec<i64> = self.markets_by_pair_id.keys().copied().collect();
        for pair_id in pair_ids {
            subscribe_pair(&mut ws, pair_id).await?;
        }

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut heartbeat = skip_interval(HEARTBEAT_INTERVAL);
        let mut rotate_tick = interval(IMAGE_TICK);
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!("Travix websocket silent for {}s", DEFAULT_SILENCE_LIMIT.as_secs());
                    }
                    let now_ns = now_timestamp_ns()?;
                    self.write_due_images(now_ns)?;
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
                    ws.send(Message::Text(json!({ "type": "ping" }).to_string().into()))
                        .await
                        .context("failed to send Travix ping")?;
                }
                message = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(
                        &mut ws,
                        &receive_clock,
                        message,
                        VENUE,
                        |text, received_timestamp_ns| self.handle_text(text, received_timestamp_ns),
                    )
                    .await?;
                }
            }
            self.flush_live()?;
            self.resubscribe_lost_books(&mut ws).await?;
        }

        Ok(())
    }

    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        if !self.periodic_images {
            return Ok(());
        }
        for market in self.markets_by_pair_id.values_mut() {
            if !market.book.is_synced() || now_ns < market.next_image_ns {
                continue;
            }
            let (bids, asks) = market.book.image();
            let seq = market.book.last_update_id();
            let epoch = market.book_epoch.clone();
            let checksum = market.last_checksum.clone();
            let payload = TravixPayload::Snapshot { bids, asks };
            record_market_event(market, now_ns, now_ns, seq, epoch, checksum, payload)?;
            market.next_image_ns = next_image_ns(now_ns);
        }
        Ok(())
    }

    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let pair_ids = std::mem::take(&mut self.resubscribe);
        for pair_id in pair_ids {
            ws.send(Message::Text(
                json!({
                    "type": "unsubscribe",
                    "channel": format!("v1_orderbook/{pair_id}"),
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to unsubscribe Travix v1_orderbook/{pair_id}"))?;
            ws.send(Message::Text(
                json!({
                    "type": "subscribe",
                    "channel": format!("v1_orderbook/{pair_id}"),
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe Travix v1_orderbook/{pair_id}"))?;
        }
        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.ws_url {
            crate::events::restart_required(
                "travix",
                crate::events::RestartSetting::Connection,
                "websocket URL",
            );
            return Ok(());
        }
        let new_markets: Vec<MarketConfig> = new_config
            .markets
            .iter()
            .filter(|m| !self.markets_by_pair_id.contains_key(&m.pair_id))
            .cloned()
            .collect();
        for market in new_markets {
            let recording_start_ns = now_timestamp_ns()?;
            let pair_id = market.pair_id;
            let venue_symbol = market.venue_symbol.clone();
            self.markets_by_pair_id.insert(
                pair_id,
                MarketRuntime {
                    config: market.clone(),
                    live: LiveBatcher::new(
                        self.publisher.clone(),
                        LiveEnvelopeHeader::for_market(
                            travix::VENUE,
                            &market.instrument_symbol,
                            None,
                            &self.publisher_session_id,
                        ),
                    ),
                    writer: new_background(
                        self.schema,
                        new_config.avro_codec.codec(),
                        new_config.data_dir.clone(),
                        &market,
                        recording_start_ns,
                        new_config.segment_duration,
                    )?,
                    book: SequencedLocalBook::default(),
                    raw_bids: BTreeMap::new(),
                    raw_asks: BTreeMap::new(),
                    book_epoch: None,
                    last_checksum: None,
                    consecutive_gaps: 0,
                    next_image_ns: next_image_ns(recording_start_ns),
                },
            );
            subscribe_pair(ws, pair_id).await?;
            crate::events::market_added("travix", None, &venue_symbol);
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        recorder_output::close_expired(
            self.markets_by_pair_id.values_mut().map(|m| &mut m.writer),
            now_ns,
        )
    }

    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_all(&mut self.markets_by_pair_id, |m| {
            (&mut m.live, &mut m.writer)
        })
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets_by_pair_id.values_mut().map(|m| &mut m.writer))
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let envelope: WsEnvelope =
            serde_json::from_str(text).with_context(|| format!("bad Travix message: {text}"))?;
        match envelope.msg_type.as_str() {
            "welcome" | "subscribed" | "unsubscribed" | "pong" | "authenticated" => return Ok(()),
            "error" => {
                let code = envelope.code.unwrap_or(-1);
                let message = envelope.message.as_deref().unwrap_or("unknown");
                bail!("Travix websocket error {code}: {message}");
            }
            "channel_data" => {}
            _ => return Ok(()),
        }
        let Some(channel) = envelope.channel.as_deref() else {
            return Ok(());
        };
        if let Some(pair_id) = parse_channel_pair_id(channel, "v1_orderbook/") {
            self.handle_orderbook(pair_id, envelope, received_timestamp_ns)
        } else if let Some(pair_id) = parse_channel_pair_id(channel, "v1_trades/") {
            self.handle_trade(pair_id, envelope, received_timestamp_ns)
        } else {
            Ok(())
        }
    }

    fn handle_orderbook(
        &mut self,
        pair_id: i64,
        envelope: WsEnvelope,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let Some(market) = self.markets_by_pair_id.get_mut(&pair_id) else {
            return Ok(());
        };
        let Some(contents_value) = envelope.contents else {
            return Ok(());
        };
        let contents: OrderbookContents = serde_json::from_value(contents_value)
            .with_context(|| format!("bad Travix orderbook contents for pair {pair_id}"))?;

        let is_snapshot = envelope.event.as_deref() == Some("snapshot")
            || envelope.is_snapshot == Some(true)
            || contents.is_snapshot == Some(true);
        let sequence = envelope
            .sequence_raw
            .as_deref()
            .or(contents.sequence_raw.as_deref())
            .and_then(|s| s.parse::<i64>().ok())
            .or(envelope.sequence)
            .or(contents.sequence);
        let book_epoch = envelope.book_epoch.or(contents.book_epoch);
        let checksum = envelope.checksum.or(contents.checksum);
        let checksum_depth = envelope
            .checksum_depth
            .or(contents.checksum_depth)
            .unwrap_or(DEFAULT_CHECKSUM_DEPTH);
        let checksum_algorithm = envelope.checksum_algorithm.or(contents.checksum_algorithm);

        if is_snapshot {
            let Some(seq) = sequence else {
                self.trigger_resync(
                    pair_id,
                    received_timestamp_ns,
                    &BookLoss::other(LostReason::MissingSequence, "snapshot missing sequence"),
                )?;
                return Ok(());
            };
            let raw_bids = parse_raw_levels(&contents.bids)?;
            let raw_asks = parse_raw_levels(&contents.asks)?;
            let bids: Vec<Level> = raw_bids
                .iter()
                .filter(|(_, _, _, q)| *q > 0.0)
                .map(|(_, _, p, q)| Level {
                    price: *p,
                    size: *q,
                })
                .collect();
            let asks: Vec<Level> = raw_asks
                .iter()
                .filter(|(_, _, _, q)| *q > 0.0)
                .map(|(_, _, p, q)| Level {
                    price: *p,
                    size: *q,
                })
                .collect();

            let was_synced = market.book.is_synced();
            market.book.reset(&bids, &asks, seq);
            market.reset_raw_book(&raw_bids, &raw_asks);
            market.book_epoch = book_epoch.clone();
            market.last_checksum = checksum.clone();

            if let Some(loss) = validate_book_state(
                market,
                checksum.as_deref(),
                checksum_algorithm.as_deref(),
                checksum_depth,
            ) {
                self.trigger_resync_with_sync_state(
                    pair_id,
                    received_timestamp_ns,
                    &loss,
                    was_synced,
                )?;
                return Ok(());
            }

            let market = self.markets_by_pair_id.get_mut(&pair_id).unwrap();
            market.consecutive_gaps = 0;
            market.next_image_ns = next_image_ns(received_timestamp_ns);
            record_market_event(
                market,
                received_timestamp_ns,
                received_timestamp_ns,
                Some(seq),
                book_epoch,
                checksum,
                TravixPayload::Snapshot { bids, asks },
            )?;
            return Ok(());
        }

        // Incremental delta
        if !market.book.is_synced() {
            return Ok(());
        }
        let Some(seq) = sequence else {
            self.trigger_resync(
                pair_id,
                received_timestamp_ns,
                &BookLoss::other(LostReason::MissingSequence, "delta missing sequence"),
            )?;
            return Ok(());
        };
        if let (Some(expected_epoch), Some(got_epoch)) =
            (market.book_epoch.as_deref(), book_epoch.as_deref())
            && expected_epoch != got_epoch
        {
            let detail = format!("book_epoch changed from {expected_epoch} to {got_epoch}");
            self.trigger_resync(
                pair_id,
                received_timestamp_ns,
                &BookLoss::other(LostReason::EpochChanged, detail),
            )?;
            return Ok(());
        }
        let last_seq = market.book.last_update_id().unwrap();
        if seq <= last_seq {
            if seq == last_seq
                && let (Some(expected), Some(got)) =
                    (market.last_checksum.as_deref(), checksum.as_deref())
                && expected != got
            {
                self.trigger_resync(
                    pair_id,
                    received_timestamp_ns,
                    &BookLoss::other(
                        LostReason::ChecksumMismatch,
                        "duplicate sequence with mismatched checksum",
                    ),
                )?;
            }
            return Ok(());
        }
        let expected_seq = last_seq.saturating_add(1);
        if seq != expected_seq {
            self.trigger_resync(
                pair_id,
                received_timestamp_ns,
                &BookLoss::gap(
                    expected_seq,
                    Some(seq),
                    format!("sequence gap: expected {expected_seq}, got {seq}"),
                ),
            )?;
            return Ok(());
        }

        let raw_bids = parse_raw_levels(&contents.bids)?;
        let raw_asks = parse_raw_levels(&contents.asks)?;
        let mut raw_changes = Vec::with_capacity(raw_bids.len() + raw_asks.len());
        let mut changes = Vec::with_capacity(raw_bids.len() + raw_asks.len());
        for (raw_p, raw_q, price, size) in raw_bids {
            raw_changes.push((Side::Buy, raw_p, raw_q, price, size));
            changes.push(LevelChange {
                side: Side::Buy,
                price,
                size,
            });
        }
        for (raw_p, raw_q, price, size) in raw_asks {
            raw_changes.push((Side::Sell, raw_p, raw_q, price, size));
            changes.push(LevelChange {
                side: Side::Sell,
                price,
                size,
            });
        }

        market.book.apply(&changes, seq);
        market.apply_raw_changes(&raw_changes);
        market.last_checksum = checksum.clone();

        if let Some(loss) = validate_book_state(
            market,
            checksum.as_deref(),
            checksum_algorithm.as_deref(),
            checksum_depth,
        ) {
            self.trigger_resync(pair_id, received_timestamp_ns, &loss)?;
            return Ok(());
        }

        let market = self.markets_by_pair_id.get_mut(&pair_id).unwrap();
        market.consecutive_gaps = 0;
        if !changes.is_empty() {
            record_market_event(
                market,
                received_timestamp_ns,
                received_timestamp_ns,
                Some(seq),
                book_epoch,
                checksum,
                TravixPayload::L2Update { changes },
            )?;
        }
        Ok(())
    }

    fn trigger_resync(
        &mut self,
        pair_id: i64,
        received_timestamp_ns: i64,
        loss: &BookLoss,
    ) -> Result<()> {
        let was_synced = self
            .markets_by_pair_id
            .get(&pair_id)
            .is_some_and(|m| m.book.is_synced());
        self.trigger_resync_with_sync_state(pair_id, received_timestamp_ns, loss, was_synced)
    }

    fn trigger_resync_with_sync_state(
        &mut self,
        pair_id: i64,
        received_timestamp_ns: i64,
        loss: &BookLoss,
        was_synced: bool,
    ) -> Result<()> {
        let Some(market) = self.markets_by_pair_id.get_mut(&pair_id) else {
            return Ok(());
        };
        market.invalidate_book();
        market.consecutive_gaps = market.consecutive_gaps.saturating_add(1);
        loss.log(
            "travix",
            None,
            &market.config.venue_symbol,
            Some(market.consecutive_gaps),
        );
        if was_synced {
            // Emit empty-snapshot unseed marker so live and replay consumers
            // hold the feed invalid until the resubscribe snapshot arrives.
            record_market_event(
                market,
                received_timestamp_ns,
                received_timestamp_ns,
                None,
                None,
                None,
                TravixPayload::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                },
            )?;
        }
        if market.consecutive_gaps >= MAX_CONSECUTIVE_GAPS {
            bail!(
                "Travix {} hit {} consecutive book resyncs ({})",
                market.config.venue_symbol,
                market.consecutive_gaps,
                loss.detail
            );
        }
        if !self.resubscribe.contains(&pair_id) {
            self.resubscribe.push(pair_id);
        }
        Ok(())
    }

    fn handle_trade(
        &mut self,
        pair_id: i64,
        envelope: WsEnvelope,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let Some(market) = self.markets_by_pair_id.get_mut(&pair_id) else {
            return Ok(());
        };
        let Some(contents_value) = envelope.contents else {
            return Ok(());
        };
        let trades: Vec<TradeItem> = if contents_value.is_array() {
            serde_json::from_value(contents_value)
                .with_context(|| format!("bad Travix trade array for pair {pair_id}"))?
        } else {
            vec![
                serde_json::from_value(contents_value)
                    .with_context(|| format!("bad Travix trade object for pair {pair_id}"))?,
            ]
        };

        for trade in trades {
            let price = parse_decimal_f64(VENUE, &trade.price, "trade price")?;
            let size = parse_decimal_f64(VENUE, &trade.quantity, "trade quantity")?;
            if !is_print(price, size) {
                continue;
            }
            let timestamp_ns = trade
                .timestamp_ms()
                .map(|ms| timestamp_ms_to_ns(VENUE, ms))
                .transpose()?
                .unwrap_or(received_timestamp_ns);
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let taker_is_long = trade.taker_is_long.with_context(|| {
                format!("Travix trade for pair {pair_id} missing taker_is_long")
            })?;
            let side = if taker_is_long { Side::Buy } else { Side::Sell };
            let trade_id = trade.trade_id_str();
            record_market_event(
                market,
                timestamp_ns,
                received_timestamp_ns,
                None,
                None,
                None,
                TravixPayload::Trade {
                    side,
                    price,
                    size,
                    trade_id,
                    extra: TravixTradeExtra { taker_is_long },
                },
            )?;
        }
        Ok(())
    }
}

fn validate_book_state(
    market: &MarketRuntime,
    expected_checksum: Option<&str>,
    checksum_algorithm: Option<&str>,
    checksum_depth: usize,
) -> Option<BookLoss> {
    if market.is_crossed() {
        return Some(BookLoss::other(LostReason::Crossed, "crossed book"));
    }
    if let Some(expected) = expected_checksum {
        let algo = checksum_algorithm.unwrap_or("fnv1a64");
        if algo.eq_ignore_ascii_case("fnv1a64") {
            let computed = market.compute_checksum(checksum_depth);
            if !computed.eq_ignore_ascii_case(expected) {
                return Some(BookLoss::other(
                    LostReason::ChecksumMismatch,
                    format!("checksum mismatch: expected {expected}, computed {computed}"),
                ));
            }
        }
    }
    None
}

async fn subscribe_pair<S>(ws: &mut S, pair_id: i64) -> Result<()>
where
    S: Sink<Message, Error = WsError> + Unpin,
{
    for channel in [
        format!("v1_orderbook/{pair_id}"),
        format!("v1_trades/{pair_id}"),
    ] {
        ws.send(Message::Text(
            json!({ "type": "subscribe", "channel": channel })
                .to_string()
                .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe Travix {channel}"))?;
    }
    Ok(())
}

fn parse_channel_pair_id(channel: &str, prefix: &str) -> Option<i64> {
    channel.strip_prefix(prefix)?.parse::<i64>().ok()
}

fn record_market_event(
    market: &mut MarketRuntime,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    source_sequence: Option<i64>,
    book_epoch: Option<String>,
    checksum: Option<String>,
    payload: TravixPayload,
) -> Result<()> {
    let updates = payload.live_updates_for(
        ArchivedTradeSide::Aggressor,
        market.live.instrument_id(),
        received_timestamp_ns,
        crate::replay::venue_time(timestamp_ns, received_timestamp_ns),
    );
    let venue_symbol = market.config.venue_symbol.clone();
    let pair_id = market.config.pair_id;
    let sequence_number = market.live.add(
        timestamp_ns,
        received_timestamp_ns,
        source_sequence,
        updates,
    );
    market.writer.hold_with(received_timestamp_ns, move || {
        encode_avro_event(
            sequence_number,
            source_sequence,
            book_epoch,
            checksum,
            timestamp_ns,
            received_timestamp_ns,
            &venue_symbol,
            pair_id,
            payload,
        )
    });
    Ok(())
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
            ("dataset_kind".to_string(), "events".to_string()),
            ("exchange".to_string(), "travix".to_string()),
            ("venue_symbol".to_string(), market.venue_symbol.clone()),
            (
                "market_symbol".to_string(),
                market.instrument_symbol.clone(),
            ),
            ("pair_id".to_string(), market.pair_id.to_string()),
            (
                "market_definition".to_string(),
                market.definition_json.clone(),
            ),
            ("schema_version".to_string(), "v1".to_string()),
        ],
        recording_start_ns,
        segment_duration,
        label: VENUE,
    });
    BackgroundAvroWriter::spawn(VENUE, format!("travix-avro-{}", market.market_dir), writer)
}

#[cfg(test)]
#[path = "../travix_tests.rs"]
mod tests;
