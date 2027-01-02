//! Polymarket CLOB (`POLYMARKET`) public market-data recorder.
//!
//! Connects to the public CLOB market WebSocket
//! (`wss://ws-subscriptions-clob.polymarket.com/ws/market`), subscribing to the
//! configured outcome token IDs (`assets_ids`).
//!
//! A local order book per token maintains canonical level state from `book`
//! snapshots and `price_change` absolute level updates, verifies local BBO
//! against each `price_change`'s reported `best_bid` / `best_ask`, resubscribes
//! with an empty-snapshot unseed marker on a mismatch, and writes a periodic
//! minute book image so replay can seed close to any start time.

mod config;
mod parse;
#[cfg(test)]
mod tests;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::events::{BookLoss, LostReason};
use crate::level_events::{ArchivedTradeSide, LevelChange};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::local_book::LocalBook;
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns, optional_string_value,
    periodic_images_enabled,
};
use crate::recorder_output;
use crate::recorder_websocket::{connect_websocket, drain_ready_frames, skip_interval};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use config::{Config, MarketConfig};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_venues::polymarket;
use parse::{
    AssetPriceChanges, BookSnapshotMsg, FeedSequence, ParsedEvent, ParsedTrade, PolymarketPayload,
    PolymarketTradeExtra, ReportedBbo, parse_message,
};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// Polymarket requires a text `"PING"` every 10 seconds to keep the socket alive.
const PING_INTERVAL: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });
/// Exit if no inbound frame (including `"PONG"`) arrives within 3x the ping
/// cadence so the service supervisor restarts a silently half-open socket.
const SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });
/// Consecutive BBO mismatches on one token before exiting with an error rather
/// than resubscribing forever.
const MAX_CONSECUTIVE_MISMATCHES: u32 = 3;
/// Maximum assets per WebSocket subscribe/unsubscribe message.
const SUBSCRIBE_CHUNK_SIZE: usize = 100;
/// Tolerance for comparing local book BBO floats against `price_change` BBO.
const BBO_EPSILON: f64 = 1e-9;
/// Maximum time a half-applied multi-frame atomic match may remain open before
/// being treated as a lost message and triggering a resubscribe.
const PENDING_BATCH_TIMEOUT_NS: i64 = 500_000_000;
/// Maximum buffered level changes in one pending atomic match before bailing to
/// a resubscribe.
const MAX_PENDING_CHANGES: usize = 512;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/polymarket_market_event.avsc"))
            .context("failed to parse Polymarket Avro schema")?,
    ));
    let app = App::from_config(config, schema)?;
    app.run().await
}

struct App {
    ws_url: String,
    data_dir: PathBuf,
    avro_codec: Codec,
    segment_duration: Option<Duration>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    resubscribe: Vec<String>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let publisher = BestEffortNatsPublisher::from_env("polymarket-market-data-writer");
        Self::from_config_with_publisher(config, schema, publisher)
    }

    fn from_config_with_publisher(
        config: Config,
        schema: &'static Schema,
        publisher: BestEffortNatsPublisher,
    ) -> Result<Self> {
        if config.markets.is_empty() {
            bail!("the recorded instruments list no Polymarket token");
        }
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher_session_id = new_publisher_session_id("polymarket");
        let markets = config
            .markets
            .into_iter()
            .map(|market| {
                Ok((
                    market.token_id.clone(),
                    MarketRuntime::new(
                        market,
                        schema,
                        config.avro_codec.codec(),
                        config.data_dir.clone(),
                        recording_start_ns,
                        config.segment_duration,
                        publisher.clone(),
                        &publisher_session_id,
                    )?,
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self {
            ws_url: config.ws_url,
            data_dir: config.data_dir,
            avro_codec: config.avro_codec.codec(),
            segment_duration: config.segment_duration,
            run_seconds: config.run_seconds,
            schema,
            markets,
            resubscribe: Vec::new(),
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
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        let mut token_ids: Vec<String> = self.markets.keys().cloned().collect();
        token_ids.sort();
        self.subscribe_initial(&mut ws, &token_ids).await?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut last_message = Instant::now();
        let mut ping_tick = skip_interval(PING_INTERVAL);
        let mut image_tick = skip_interval(IMAGE_TICK);
        let mut rotate_tick = skip_interval(Duration::from_secs(1));
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;

        loop {
            tokio::select! {
                _ = ping_tick.tick() => {
                    ws.send(Message::Text("PING".into()))
                        .await
                        .context("failed to send Polymarket PING")?;
                }
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail!(
                            "Polymarket websocket silent for {:?}",
                            last_message.elapsed()
                        );
                    }
                    let now_ns = now_timestamp_ns()?;
                    self.close_expired_writers(now_ns)?;
                    self.expire_stale_pending_batches(now_ns)?;
                    self.resubscribe_lost_books(&mut ws).await?;
                }
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    self.write_due_images(now_timestamp_ns()?);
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
                    last_message = Instant::now();
                    drain_ready_frames(&mut ws, &receive_clock, message, "Polymarket", |text, ts| {
                        self.handle_text(text, ts)
                    })
                    .await?;
                    self.resubscribe_lost_books(&mut ws).await?;
                }
            }
            self.flush_live()?;
        }

        Ok(())
    }

    async fn subscribe_initial<S>(&self, ws: &mut S, token_ids: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for (idx, chunk) in token_ids.chunks(SUBSCRIBE_CHUNK_SIZE).enumerate() {
            if idx == 0 {
                self.send_ws(
                    ws,
                    json!({
                        "assets_ids": chunk,
                        "type": "market",
                    }),
                )
                .await?;
            } else {
                self.send_asset_op(ws, chunk, "subscribe").await?;
            }
        }
        Ok(())
    }

    async fn subscribe_dynamic<S>(&self, ws: &mut S, token_ids: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.send_asset_op(ws, token_ids, "subscribe").await
    }

    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let token_ids = std::mem::take(&mut self.resubscribe);
        for chunk in token_ids.chunks(SUBSCRIBE_CHUNK_SIZE) {
            self.send_asset_op(ws, chunk, "unsubscribe").await?;
            self.send_asset_op(ws, chunk, "subscribe").await?;
            for id in chunk {
                if let Some(market) = self.markets.get_mut(id) {
                    market.sequence_resubscribe_pending = false;
                }
            }
        }
        Ok(())
    }

    async fn send_asset_op<S>(
        &self,
        ws: &mut S,
        token_ids: &[String],
        operation: &str,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for chunk in token_ids.chunks(SUBSCRIBE_CHUNK_SIZE) {
            self.send_ws(
                ws,
                json!({
                    "assets_ids": chunk,
                    "operation": operation,
                }),
            )
            .await?;
        }
        Ok(())
    }

    async fn send_ws<S>(&self, ws: &mut S, body: serde_json::Value) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        ws.send(Message::Text(body.to_string().into()))
            .await
            .context("failed to send Polymarket websocket request")
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.ws_url {
            crate::events::restart_required(
                "polymarket",
                crate::events::RestartSetting::Connection,
                "websocket URL",
            );
            return Ok(());
        }
        let new_markets: Vec<MarketConfig> = new_config
            .markets
            .into_iter()
            .filter(|m| !self.markets.contains_key(&m.token_id))
            .collect();
        if new_markets.is_empty() {
            return Ok(());
        }
        let recording_start_ns = now_timestamp_ns()?;
        let mut added = Vec::with_capacity(new_markets.len());
        let mut labels = Vec::with_capacity(new_markets.len());
        for market in new_markets {
            let token_id = market.token_id.clone();
            labels.push(market.instrument_symbol.clone());
            let runtime = MarketRuntime::new(
                market,
                self.schema,
                self.avro_codec,
                self.data_dir.clone(),
                recording_start_ns,
                self.segment_duration,
                self.publisher.clone(),
                &self.publisher_session_id,
            )?;
            self.markets.insert(token_id.clone(), runtime);
            added.push(token_id);
        }
        self.subscribe_dynamic(ws, &added).await?;
        for label in &labels {
            crate::events::market_added("polymarket", None, label);
        }
        Ok(())
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        for event in parse_message(text)? {
            match event {
                ParsedEvent::BookSnapshot(snap) => {
                    self.handle_book_snapshot(snap, received_timestamp_ns);
                }
                ParsedEvent::PriceChanges(changes) => {
                    for asset_changes in changes {
                        self.handle_price_changes(asset_changes, received_timestamp_ns)?;
                    }
                }
                ParsedEvent::Trade(trade) => {
                    self.handle_trade(trade, received_timestamp_ns);
                }
                ParsedEvent::TickSizeChange {
                    asset_id,
                    old_tick_size,
                    new_tick_size,
                } => {
                    if let Some(market) = self.markets.get_mut(&asset_id) {
                        if let Some(ref tick) = new_tick_size
                            && !tick.trim().is_empty()
                        {
                            market.current_tick_size = Some(tick.trim().to_string());
                        }
                        eprintln!(
                            "Polymarket {} tick size changed: {:?} -> {:?}",
                            market.config.instrument, old_tick_size, new_tick_size
                        );
                    }
                }
                ParsedEvent::Ignored => {}
            }
        }
        Ok(())
    }

    fn handle_book_snapshot(&mut self, snap: BookSnapshotMsg, received_timestamp_ns: i64) {
        let Some(market) = self.markets.get_mut(&snap.asset_id) else {
            return;
        };
        // Frames drained before sending a required sequence resubscription
        // can predate the missed change, even if newer than our last cursor.
        if market.sequence_resubscribe_pending {
            return;
        }
        // Ignore stale book snapshots from the same NEX publisher epoch, even
        // while `market.synced == false` (resyncing), so an already-in-flight
        // stale snapshot cannot rewind the cursor or cancel the queued resubscribe.
        if let (
            BookCursor::Sequenced {
                epoch: cur_epoch,
                seq: cur_seq,
            },
            Some(snap_seq),
        ) = (&market.cursor, &snap.sequence)
            && cur_epoch == &snap_seq.epoch
            && snap_seq.seq < *cur_seq
        {
            return;
        }
        // A full venue snapshot supersedes any half-applied sweep and cancels a
        // queued mismatch resubscribe if an authoritative snapshot was already in
        // flight. `consecutive_mismatches` is intentionally left intact here so
        // three failed resyncs in a row still bail; only a verified `price_change`
        // resets it.
        market.pending = None;
        market.book.reset(&snap.bids, &snap.asks);
        market.synced = true;
        market.cursor = match snap.sequence {
            Some(FeedSequence { epoch, seq }) => BookCursor::Sequenced { epoch, seq },
            None => BookCursor::Unsequenced,
        };
        market.last_book_received_ns = Some(received_timestamp_ns);
        market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
        if let Some(tick_size) = snap.tick_size {
            market.current_tick_size = Some(tick_size);
        }
        let (bids, asks) = market.book.image();
        market.append_event(
            snap.timestamp_ns,
            received_timestamp_ns,
            snap.hash,
            PolymarketPayload::Snapshot { bids, asks },
        );
        self.resubscribe.retain(|id| id != &snap.asset_id);
    }

    fn handle_price_changes(
        &mut self,
        delta: AssetPriceChanges,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let Some(market) = self.markets.get_mut(&delta.asset_id) else {
            return Ok(());
        };
        // Apply NEX `(epoch, seq)` cursor validation to each change in order:
        // drop duplicates (`seq <= cur_seq`), adopt the first sequenced entry
        // after an unsequenced cached snapshot, and resync on epoch change,
        // sequence gap, or unsequenced entry after a sequenced cursor.
        // Derive batch BBO/hash strictly from accepted entries so dropped
        // duplicates never pollute BBO verification.
        let mut accepted = Vec::with_capacity(delta.changes.len());
        let mut accepted_hash: Option<String> = None;
        let mut accepted_best_bid = ReportedBbo::Absent;
        let mut accepted_best_ask = ReportedBbo::Absent;
        let mut resync: Option<(BookLoss, bool)> = None;
        for change in delta.changes {
            if !market.synced || resync.is_some() {
                // Drop the rest of a gapped batch and subsequent updates, but
                // remember how fresh a same-epoch recovery snapshot must be.
                if let (BookCursor::Sequenced { epoch, seq }, Some(observed)) =
                    (&mut market.cursor, change.sequence)
                    && *epoch == observed.epoch
                {
                    *seq = (*seq).max(observed.seq);
                }
                continue;
            }
            let keep = match (&mut market.cursor, change.sequence) {
                (BookCursor::Unsequenced, None) => true,
                (BookCursor::Unsequenced, Some(FeedSequence { epoch, seq })) => {
                    market.cursor = BookCursor::Sequenced { epoch, seq };
                    true
                }
                (
                    BookCursor::Sequenced {
                        epoch: cur_epoch,
                        seq: cur_seq,
                    },
                    None,
                ) => {
                    resync = Some((
                        BookLoss::other(
                            LostReason::MissingSequence,
                            format!(
                                "unsequenced price_change after sequenced cursor ({cur_epoch}:{cur_seq})"
                            ),
                        ),
                        true,
                    ));
                    continue;
                }
                (
                    BookCursor::Sequenced {
                        epoch: cur_epoch,
                        seq: cur_seq,
                    },
                    Some(FeedSequence { epoch, seq }),
                ) => {
                    if epoch != *cur_epoch {
                        // Expected publisher restart: resync without counting a mismatch strike.
                        resync = Some((
                            BookLoss::other(
                                LostReason::EpochChanged,
                                format!(
                                    "NEX publisher epoch changed ({cur_epoch}:{cur_seq} -> {epoch}:{seq})"
                                ),
                            ),
                            false,
                        ));
                        // A recovery snapshot from the new publisher must
                        // cover the update that exposed the restart.
                        *cur_epoch = epoch;
                        *cur_seq = seq;
                        continue;
                    }
                    if seq <= *cur_seq {
                        false
                    } else if seq == cur_seq.saturating_add(1) {
                        *cur_seq = seq;
                        true
                    } else {
                        let expected = cur_seq.saturating_add(1);
                        resync = Some((
                            BookLoss::gap(
                                expected as i64,
                                Some(seq as i64),
                                format!(
                                    "NEX sequence gap on epoch {cur_epoch}: expected {expected}, got {seq}"
                                ),
                            ),
                            true,
                        ));
                        // While unseeded, use the observed gap as a lower
                        // bound for delayed same-epoch recovery snapshots.
                        *cur_seq = seq;
                        continue;
                    }
                }
                (BookCursor::None, _) => {
                    return Ok(());
                }
            };
            if keep {
                if change.hash.is_some() {
                    accepted_hash = change.hash;
                }
                if !matches!(change.reported_best_bid, ReportedBbo::Absent) {
                    accepted_best_bid = change.reported_best_bid;
                }
                if !matches!(change.reported_best_ask, ReportedBbo::Absent) {
                    accepted_best_ask = change.reported_best_ask;
                }
                accepted.push(change.level);
            }
        }
        if let Some((loss, count_strike)) = resync {
            market.sequence_resubscribe_pending = true;
            return self.trigger_resync(
                &delta.asset_id,
                delta.timestamp_ns,
                received_timestamp_ns,
                &loss,
                count_strike,
            );
        }
        if accepted.is_empty() {
            return Ok(());
        }

        // Polymarket emits multi-level sweeps and crossing matches as several
        // consecutive `price_change` frames carrying the same venue `timestamp`
        // and final post-match `best_bid`/`best_ask` (immediately followed by a
        // full `book` snapshot). If an earlier timestamp's batch still has not
        // reconciled when a newer timestamp arrives, treat it as a real gap.
        if let Some(pending) = market.pending.as_ref()
            && pending.timestamp_ns != delta.timestamp_ns
        {
            let reported_bid = pending.reported_best_bid;
            let reported_ask = pending.reported_best_ask;
            return self.trigger_bbo_mismatch(
                &delta.asset_id,
                delta.timestamp_ns,
                received_timestamp_ns,
                reported_bid,
                reported_ask,
            );
        }

        market.book.apply(&accepted);
        let matched = bbo_matches(
            market.book.best_bid(),
            market.book.best_ask(),
            accepted_best_bid,
            accepted_best_ask,
        );
        if matched {
            let (changes, book_hash) = match market.pending.take() {
                Some(mut pending) => {
                    pending.changes.extend(accepted);
                    (pending.changes, accepted_hash.or(pending.book_hash))
                }
                None => (accepted, accepted_hash),
            };
            market.consecutive_mismatches = 0;
            market.last_book_received_ns = Some(received_timestamp_ns);
            market.append_event(
                delta.timestamp_ns,
                received_timestamp_ns,
                book_hash,
                PolymarketPayload::L2Update { changes },
            );
            return Ok(());
        }

        let overflowed = match market.pending.as_mut() {
            Some(pending) => {
                pending.changes.extend(accepted);
                pending.reported_best_bid = accepted_best_bid;
                pending.reported_best_ask = accepted_best_ask;
                if accepted_hash.is_some() {
                    pending.book_hash = accepted_hash;
                }
                pending.changes.len() > MAX_PENDING_CHANGES
            }
            None => {
                let overflow = accepted.len() > MAX_PENDING_CHANGES;
                market.pending = Some(PendingBatch {
                    timestamp_ns: delta.timestamp_ns,
                    received_timestamp_ns,
                    book_hash: accepted_hash,
                    reported_best_bid: accepted_best_bid,
                    reported_best_ask: accepted_best_ask,
                    changes: accepted,
                });
                overflow
            }
        };
        if overflowed {
            let (reported_bid, reported_ask) = market
                .pending
                .as_ref()
                .map_or((ReportedBbo::Absent, ReportedBbo::Absent), |p| {
                    (p.reported_best_bid, p.reported_best_ask)
                });
            return self.trigger_bbo_mismatch(
                &delta.asset_id,
                delta.timestamp_ns,
                received_timestamp_ns,
                reported_bid,
                reported_ask,
            );
        }
        Ok(())
    }

    fn expire_stale_pending_batches(&mut self, now_ns: i64) -> Result<()> {
        let stale: Vec<(String, ReportedBbo, ReportedBbo)> = self
            .markets
            .iter()
            .filter_map(|(asset_id, market)| {
                let pending = market.pending.as_ref()?;
                if now_ns.saturating_sub(pending.received_timestamp_ns) > PENDING_BATCH_TIMEOUT_NS {
                    Some((
                        asset_id.clone(),
                        pending.reported_best_bid,
                        pending.reported_best_ask,
                    ))
                } else {
                    None
                }
            })
            .collect();
        for (asset_id, reported_bid, reported_ask) in stale {
            // Stamp the synthetic timeout unseed marker with `now_ns` for both
            // timestamps so `replay::venue_time` returns `None` rather than a
            // stale venue timestamp from the timed-out batch.
            self.trigger_bbo_mismatch(&asset_id, now_ns, now_ns, reported_bid, reported_ask)?;
        }
        Ok(())
    }

    fn trigger_bbo_mismatch(
        &mut self,
        asset_id: &str,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        reported_best_bid: ReportedBbo,
        reported_best_ask: ReportedBbo,
    ) -> Result<()> {
        let Some(market) = self.markets.get(asset_id) else {
            return Ok(());
        };
        let loss = BookLoss::other(
            LostReason::BboMismatch,
            format!(
                "BBO mismatch (local=({:?}, {:?}), reported=({reported_best_bid:?}, {reported_best_ask:?}))",
                market.book.best_bid(),
                market.book.best_ask(),
            ),
        );
        self.trigger_resync(asset_id, timestamp_ns, received_timestamp_ns, &loss, true)
    }

    fn trigger_resync(
        &mut self,
        asset_id: &str,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        loss: &BookLoss,
        count_strike: bool,
    ) -> Result<()> {
        let Some(market) = self.markets.get_mut(asset_id) else {
            return Ok(());
        };
        if count_strike {
            market.consecutive_mismatches += 1;
            if market.consecutive_mismatches >= MAX_CONSECUTIVE_MISMATCHES {
                bail!(
                    "Polymarket {} book hit {} consecutive resync failures ({})",
                    market.config.instrument,
                    market.consecutive_mismatches,
                    loss.detail,
                );
            }
        }
        loss.log(
            "polymarket",
            None,
            &market.config.instrument_symbol,
            count_strike.then_some(market.consecutive_mismatches),
        );
        market.book.clear();
        market.pending = None;
        market.synced = false;
        // Preserve `market.cursor` while resyncing so `handle_book_snapshot`
        // still rejects stale in-flight snapshots from the same epoch.
        market.next_image_ns = None;
        market.last_book_received_ns = None;
        // Emit an empty snapshot marker so live and replay consumers unseed
        // the book until the resubscribe snapshot arrives.
        market.append_event(
            timestamp_ns,
            received_timestamp_ns,
            None,
            PolymarketPayload::Snapshot {
                bids: Vec::new(),
                asks: Vec::new(),
            },
        );
        if !self.resubscribe.iter().any(|id| id == asset_id) {
            self.resubscribe.push(asset_id.to_string());
        }
        Ok(())
    }

    fn handle_trade(&mut self, trade: ParsedTrade, received_timestamp_ns: i64) {
        if trade.timestamp_ns < self.min_event_timestamp_ns {
            return;
        }
        let Some(market) = self.markets.get_mut(&trade.asset_id) else {
            return;
        };
        market.append_event(
            trade.timestamp_ns,
            received_timestamp_ns,
            None,
            PolymarketPayload::Trade {
                side: trade.side,
                price: trade.price,
                size: trade.size,
                trade_id: trade.trade_id,
                extra: PolymarketTradeExtra {
                    fee_rate_bps: trade.fee_rate_bps,
                },
            },
        );
    }

    fn write_due_images(&mut self, now_ns: i64) {
        for market in self.markets.values_mut() {
            if !market.synced
                || market.pending.is_some()
                || market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns)
            {
                continue;
            }
            let Some(last_received_ns) = market.last_book_received_ns else {
                continue;
            };
            market.next_image_ns = Some(next_image_ns(now_ns));
            let (bids, asks) = market.book.image();
            // Synthetic minute image: timestamp_ns == received_timestamp_ns so
            // replay::venue_time returns None, and live envelope keeps the last
            // real book update's receive time so a frozen book never re-freshens.
            market.append_minute_image(
                now_ns,
                last_received_ns,
                PolymarketPayload::Snapshot { bids, asks },
            );
        }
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
}

/// Compare one side of `LocalBook` against the BBO reported on `price_change`.
/// `ReportedBbo::Absent` always matches because the venue omitted that side's
/// check; an empty local ask also accepts `Price(1.0)` because Polymarket
/// occasionally reports `"1"` when no asks rest on the book.
fn bbo_side_matches(local: Option<f64>, reported: ReportedBbo, is_ask: bool) -> bool {
    match (local, reported) {
        (_, ReportedBbo::Absent) => true,
        (Some(a), ReportedBbo::Price(b)) => (a - b).abs() <= BBO_EPSILON,
        (None, ReportedBbo::Empty) => true,
        (None, ReportedBbo::Price(b)) if is_ask && (b - 1.0).abs() <= BBO_EPSILON => true,
        _ => false,
    }
}

fn bbo_matches(
    local_bid: Option<f64>,
    local_ask: Option<f64>,
    reported_bid: ReportedBbo,
    reported_ask: ReportedBbo,
) -> bool {
    // Never treat a locked or crossed local book as reconciled, even if one
    // reported BBO side was omitted or transiently locked.
    if matches!((local_bid, local_ask), (Some(bid), Some(ask)) if bid + BBO_EPSILON >= ask) {
        return false;
    }
    bbo_side_matches(local_bid, reported_bid, false)
        && bbo_side_matches(local_ask, reported_ask, true)
}

/// Level updates buffered across consecutive same-timestamp `price_change`
/// frames of one atomic match until `LocalBook` reconciles with the venue's
/// final post-match BBO (or a `book` snapshot supersedes them).
struct PendingBatch {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    book_hash: Option<String>,
    reported_best_bid: ReportedBbo,
    reported_best_ask: ReportedBbo,
    changes: Vec<LevelChange>,
}

/// Per-asset NEX market-feed sequence cursor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum BookCursor {
    /// No book snapshot yet (or currently resyncing).
    #[default]
    None,
    /// Snapshot received without `epoch`/`seq` (cached snapshot or legacy feed);
    /// adopts the first sequenced `price_change` entry's `(epoch, seq)`.
    Unsequenced,
    /// Latest observed counter, also the snapshot floor during resync.
    Sequenced { epoch: String, seq: u64 },
}

struct MarketRuntime {
    config: MarketConfig,
    book: LocalBook,
    synced: bool,
    cursor: BookCursor,
    sequence_resubscribe_pending: bool,
    pending: Option<PendingBatch>,
    consecutive_mismatches: u32,
    next_image_ns: Option<i64>,
    last_book_received_ns: Option<i64>,
    current_tick_size: Option<String>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    #[allow(clippy::too_many_arguments)]
    fn new(
        config: MarketConfig,
        schema: &'static Schema,
        codec: Codec,
        data_dir: PathBuf,
        recording_start_ns: i64,
        segment_duration: Option<Duration>,
        publisher: BestEffortNatsPublisher,
        publisher_session_id: &str,
    ) -> Result<Self> {
        let live = LiveBatcher::new(
            publisher,
            LiveEnvelopeHeader::for_market(
                polymarket::VENUE,
                &config.instrument_symbol,
                Some("prediction"),
                publisher_session_id,
            ),
        );
        let writer = RotatingAvroWriter::spawn(
            "polymarket-avro-writer",
            RotatingWriterSpec {
                schema,
                codec,
                dataset_dir: data_dir.join("events"),
                market_dir: config.token_id.clone(),
                metadata: vec![
                    ("dataset_kind".to_string(), "events".to_string()),
                    ("exchange".to_string(), "polymarket".to_string()),
                    ("token_id".to_string(), config.token_id.clone()),
                    ("symbol".to_string(), config.instrument_symbol.clone()),
                    ("instrument".to_string(), config.instrument.clone()),
                    (
                        "market_definition".to_string(),
                        config.definition_json.clone(),
                    ),
                    ("schema_version".to_string(), "v1".to_string()),
                ],
                recording_start_ns,
                segment_duration,
                label: "Polymarket",
            },
        )?;
        let current_tick_size = Some(config.tick_size.clone());
        Ok(Self {
            config,
            book: LocalBook::default(),
            synced: false,
            cursor: BookCursor::None,
            sequence_resubscribe_pending: false,
            pending: None,
            consecutive_mismatches: 0,
            next_image_ns: None,
            last_book_received_ns: None,
            current_tick_size,
            live,
            writer,
        })
    }

    fn append_event(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        book_hash: Option<String>,
        payload: PolymarketPayload,
    ) {
        self.append_event_with_live_time(
            timestamp_ns,
            received_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            book_hash,
            payload,
        );
    }

    fn append_minute_image(
        &mut self,
        now_ns: i64,
        live_received_ns: i64,
        payload: PolymarketPayload,
    ) {
        self.append_event_with_live_time(
            now_ns,
            now_ns,
            live_received_ns,
            live_received_ns,
            None,
            payload,
        );
    }

    fn append_event_with_live_time(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        live_timestamp_ns: i64,
        live_received_timestamp_ns: i64,
        book_hash: Option<String>,
        payload: PolymarketPayload,
    ) {
        let updates = payload.live_updates_for(
            ArchivedTradeSide::Aggressor,
            self.live.instrument_id(),
            live_received_timestamp_ns,
            crate::replay::venue_time(live_timestamp_ns, live_received_timestamp_ns),
        );
        let sequence_number =
            self.live
                .add(live_timestamp_ns, live_received_timestamp_ns, None, updates);
        let token_id = self.config.token_id.clone();
        let symbol = self.config.instrument_symbol.clone();
        let tick_size = self.current_tick_size.clone();
        self.writer.hold_with(received_timestamp_ns, move || {
            let event_type = payload.event_type();
            let payload_value = payload.to_avro();
            Value::Record(vec![
                ("eventType".to_string(), event_type),
                ("sequenceNumber".to_string(), Value::Long(sequence_number)),
                ("timestampNs".to_string(), Value::Long(timestamp_ns)),
                (
                    "receivedTimestampNs".to_string(),
                    Value::Long(received_timestamp_ns),
                ),
                ("tokenId".to_string(), Value::String(token_id)),
                ("symbol".to_string(), Value::String(symbol)),
                ("bookHash".to_string(), optional_string_value(book_hash)),
                ("tickSize".to_string(), optional_string_value(tick_size)),
                ("payload".to_string(), payload_value),
            ])
        });
    }
}
