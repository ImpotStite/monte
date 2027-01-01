//! Pendle Limit Order Book (`PENDLELOB`) Socket.IO market data recorder.
//!
//! Connects to Pendle's Engine.IO v4 / Socket.IO v4 WebSocket
//! (`wss://api-v2.pendle.finance/socket.io/?EIO=4&transport=websocket`,
//! namespace `/pendle-v2`) with one dedicated connection per unique
//! `(chain_id, market_address, precision_decimal)` room (because Pendle's
//! `"order-book"` payload omits market identifiers).
//!
//! Each pushed venue snapshot is normalized into paired `PT` and/or `YT` level books quoted in the
//! SY's `accountingAsset`, archived under
//! `pendlelob/events/<chain_id>_<market_address>_{pt,yt}/` as standard
//! `LevelPayload::Snapshot` rows and published on NATS via `LiveBatcher` so
//! live updates match `LevelArchive` replay byte for byte. The archive also
//! keeps each level's `impliedApy` and `incentiveQualifiedSize`, which
//! neither of them reads yet.

pub(crate) mod config;
pub(crate) mod fills;
mod parse;
mod ws;

#[cfg(test)]
mod tests;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns};
use crate::recorder_websocket::drain_ready_frames;
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use config::{Config, InstrumentConfig};
use dotenvy::dotenv;
use futures_util::{Stream, StreamExt, stream};
use monte_venues::pendle_lob::VENUE;
use parse::{
    NormalizedBook, PendleLevel, WireFrame, namespace_connect_packet, normalize_book,
    parse_wire_frame, subscribe_packet,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use tokio::time::{Duration, Instant, interval, sleep_until};
use ws::{AnyConnection, HANDSHAKE_TIMEOUT, HandshakeState, MarketConnection};

type PendleLobPayload = LevelPayload<()>;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/pendle_lob_event.avsc"))
            .context("failed to parse PENDLELOB Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

struct InstrumentRuntime {
    config: InstrumentConfig,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    receive_floor_ns: i64,
    crossed: bool,
}

impl InstrumentRuntime {
    fn flush(&mut self) -> Result<()> {
        self.live.flush();
        // Replay groups rows by receive time. Preserve ties within a batch,
        // but never merge an older queued fill into a published envelope.
        self.receive_floor_ns = self.receive_floor_ns.saturating_add(1);
        self.writer.release()
    }
}

fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    instrument: &InstrumentConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    let writer = RotatingAvroWriter::new(RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join("events"),
        market_dir: instrument.market_dir.clone(),
        metadata: vec![
            ("exchange".to_owned(), VENUE.to_owned()),
            ("stream".to_owned(), "events".to_owned()),
            ("symbol".to_owned(), instrument.instrument_symbol.clone()),
            (
                "market_definition".to_owned(),
                instrument.definition_json.clone(),
            ),
        ],
        recording_start_ns,
        segment_duration,
        label: VENUE,
    });
    BackgroundAvroWriter::spawn(
        VENUE,
        format!("pendlelob-avro-{}", instrument.instrument_symbol),
        writer,
    )
}

struct App {
    config: Config,
    instruments: Vec<InstrumentRuntime>,
    /// Lower bound enforced on every dispatched snapshot/fill timestamp so a
    /// fill delayed across a segment rotation tick can never reopen a finalized
    /// Avro segment.
    last_rotation_ns: i64,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let publisher = BestEffortNatsPublisher::from_env("pendle-lob-market-data-writer");
        Self::from_config_with_publisher(config, schema, publisher)
    }

    fn from_config_with_publisher(
        config: Config,
        schema: &'static Schema,
        publisher: BestEffortNatsPublisher,
    ) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher_session_id = new_publisher_session_id("pendlelob");
        let mut instruments = Vec::with_capacity(config.instruments.len());
        for inst in &config.instruments {
            let live = LiveBatcher::new(
                publisher.clone(),
                LiveEnvelopeHeader::for_market(
                    VENUE,
                    &inst.instrument_symbol,
                    Some("spot"),
                    &publisher_session_id,
                ),
            );
            let writer = new_background(
                schema,
                config.avro_codec.codec(),
                config.data_dir.clone(),
                inst,
                recording_start_ns,
                config.segment_duration,
            )?;
            instruments.push(InstrumentRuntime {
                config: inst.clone(),
                live,
                writer,
                receive_floor_ns: 0,
                crossed: false,
            });
        }
        Ok(Self {
            config,
            instruments,
            last_rotation_ns: recording_start_ns,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_all();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let mut opening = self.open_connections(now_timestamp_ns()?).fuse();
        let mut connections = Vec::new();
        let mut fill_rx = fills::spawn_fill_watchers(self.config.fill_chains.clone());
        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut poll_start = 0usize;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    let now_ns = now_timestamp_ns()?;
                    // A matured market goes quiet for good. Keep the others.
                    connections.retain(|conn: &MarketConnection| !self.matured(&conn.targets, now_ns));
                    check_liveness(&connections)?;
                    self.close_expired_writers(now_ns)?;
                }
                _ = shutdown.recv() => break,
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                fill_msg = async {
                    match fill_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let batch = fill_msg
                        .ok_or_else(|| anyhow::anyhow!("{VENUE} on-chain fill watcher stopped unexpectedly"))??;
                    let mut touched = Vec::new();
                    let min_received_ns = self.last_rotation_ns;
                    for item in batch {
                        let inst = &mut self.instruments[item.target_index];
                        record_trade(inst, item.received_ns, min_received_ns, item.block_ns, item.fill);
                        if !touched.contains(&item.target_index) {
                            touched.push(item.target_index);
                        }
                    }
                    flush_targets(&touched, &mut self.instruments)?;
                }
                // Service completed rooms while other upgrades are in flight.
                Some(result) = opening.next() => connections.push(result?),
                (conn_idx, first_msg) = AnyConnection {
                    connections: &mut connections,
                    start: poll_start,
                } => {
                    if self.matured(&connections[conn_idx].targets, now_timestamp_ns()?) {
                        connections.remove(conn_idx);
                        continue;
                    }
                    poll_start = (conn_idx + 1) % connections.len();
                    let conn = &mut connections[conn_idx];
                    conn.last_inbound = Instant::now();
                    // Bound the whole batch, including WebSocket pongs inside
                    // drain_ready_frames and Socket.IO writes after the drain.
                    let deadline = match conn.state {
                        HandshakeState::Subscribed { .. } => conn.last_inbound + HANDSHAKE_TIMEOUT,
                        _ => conn.connected_at + HANDSHAKE_TIMEOUT,
                    };
                    tokio::time::timeout_at(deadline, async {
                        let mut outbound: Vec<String> = Vec::new();
                        let label = conn.label.clone();
                        let room = conn.room.clone();
                        let targets = conn.targets.clone();
                        let min_received_ns = self.last_rotation_ns;
                        let instruments = &mut self.instruments;
                        let mut state = conn.state;
                        let mut silence_update: Option<(u64, u64)> = None;

                        drain_ready_frames(
                            &mut conn.ws,
                            &conn.clock,
                            first_msg,
                            VENUE,
                            |text, received_ns| {
                                handle_text(
                                    &label,
                                    &room,
                                    &targets,
                                    instruments,
                                    &mut state,
                                    conn.last_inbound,
                                    min_received_ns,
                                    &mut silence_update,
                                    &mut outbound,
                                    text,
                                    received_ns,
                                )
                            },
                        )
                        .await?;

                        conn.state = state;
                        if let Some((ping_interval_ms, ping_timeout_ms)) = silence_update {
                            conn.update_silence_from_open(ping_interval_ms, ping_timeout_ms);
                        }
                        // Publish live envelopes before releasing held Avro rows so
                        // waking the writer thread never delays live publication.
                        flush_targets(&targets, &mut self.instruments)?;
                        for reply in outbound {
                            conn.send_text(reply).await?;
                        }
                        Ok::<_, anyhow::Error>(())
                    }).await.with_context(|| format!("{VENUE} ({}) control write timed out", conn.label))??;
                }
            }
        }
        Ok(())
    }

    fn matured(&self, targets: &[usize], now_ns: i64) -> bool {
        targets
            .iter()
            .all(|&idx| self.instruments[idx].config.expiry_ns <= now_ns)
    }

    fn open_connections(
        &self,
        now_ns: i64,
    ) -> impl Stream<Item = Result<MarketConnection>> + use<> {
        // Group instruments by unique `(chain_id, market_address, precision_decimal)`
        // room so paired PT/YT share one Socket.IO connection while separate
        // markets stay isolated.
        let mut by_room: BTreeMap<(u64, String, i8), (String, Vec<usize>)> = BTreeMap::new();
        for (idx, inst) in self.instruments.iter().enumerate() {
            if inst.config.expiry_ns <= now_ns {
                eprintln!(
                    "{VENUE} {}: matured, not recording its book",
                    inst.config.instrument_symbol
                );
                continue;
            }
            let key = (
                inst.config.chain_id,
                inst.config.market_address.clone(),
                inst.config.precision_decimal,
            );
            by_room
                .entry(key)
                .or_insert_with(|| (inst.config.room.clone(), Vec::new()))
                .1
                .push(idx);
        }
        const MAX_CONNECTING: usize = 16;
        let ws_url = self.config.ws_url.clone();
        let silence_limit = self.config.silence_limit;
        stream::iter(by_room)
            .map(move |((chain_id, address, precision), (room, targets))| {
                let label = format!("{chain_id}:{address}:p{precision}");
                let url = ws_url.clone();
                async move { ws::connect(&url, label, room, targets, silence_limit).await }
            })
            .buffer_unordered(MAX_CONNECTING)
    }

    fn flush_all(&mut self) -> Result<()> {
        for inst in &mut self.instruments {
            inst.flush()?;
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        self.last_rotation_ns = self.last_rotation_ns.max(now_ns);
        for inst in &mut self.instruments {
            inst.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        let mut first_error = None;
        for inst in &mut self.instruments {
            if let Err(err) = inst.writer.close()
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

fn check_liveness(connections: &[MarketConnection]) -> Result<()> {
    for conn in connections {
        if let HandshakeState::Subscribed { last_book } = conn.state {
            if last_book.elapsed() > conn.max_silence {
                bail!(
                    "{VENUE} ({}) no order-book snapshot for {:?}",
                    conn.label,
                    last_book.elapsed()
                );
            }
        } else if conn.connected_at.elapsed() > HANDSHAKE_TIMEOUT {
            bail!(
                "{VENUE} ({}) Socket.IO handshake did not complete within {}s",
                conn.label,
                HANDSHAKE_TIMEOUT.as_secs()
            );
        }
        if conn.last_inbound.elapsed() > conn.silence_limit {
            bail!(
                "{VENUE} ({}) Socket.IO silent for {}s",
                conn.label,
                conn.silence_limit.as_secs()
            );
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn handle_text(
    label: &str,
    room: &str,
    targets: &[usize],
    instruments: &mut [InstrumentRuntime],
    state: &mut HandshakeState,
    inbound: Instant,
    min_received_ns: i64,
    silence_update: &mut Option<(u64, u64)>,
    outbound: &mut Vec<String>,
    text: &str,
    received_ns: i64,
) -> Result<()> {
    match parse_wire_frame(text)? {
        WireFrame::Open {
            ping_interval_ms,
            ping_timeout_ms,
        } => {
            *silence_update = Some((ping_interval_ms, ping_timeout_ms));
            if *state == HandshakeState::WaitingOpen {
                *state = HandshakeState::WaitingNamespace;
                outbound.push(namespace_connect_packet());
            }
        }
        WireFrame::NamespaceConnected => {
            if *state == HandshakeState::WaitingNamespace {
                *state = HandshakeState::Subscribed { last_book: inbound };
                outbound.push(subscribe_packet(room));
            }
        }
        WireFrame::Ping => {
            outbound.push("3".to_owned());
        }
        WireFrame::Close => {
            bail!("{VENUE} ({label}) server sent Engine.IO close");
        }
        WireFrame::NamespaceDisconnected => {
            bail!("{VENUE} ({label}) server disconnected Socket.IO namespace");
        }
        WireFrame::NamespaceError(msg) => {
            bail!("{VENUE} ({label}) Socket.IO namespace error: {msg}");
        }
        WireFrame::Ignored => {}
        WireFrame::OrderBook(payload) => {
            let HandshakeState::Subscribed { last_book } = state else {
                bail!("{VENUE} ({label}) order-book before subscription");
            };
            *last_book = inbound;
            for &idx in targets {
                let inst = &mut instruments[idx];
                let book =
                    normalize_book(&payload, inst.config.pt_decimals, inst.config.token_kind)?;
                // Some markets stay crossed for days. Report only the change.
                let crossed = matches!(book, NormalizedBook::Crossed { .. });
                if crossed && !inst.crossed {
                    eprintln!(
                        "{VENUE} {}: the book is crossed; the Feed holds strategies until it uncrosses",
                        inst.config.instrument_symbol
                    );
                }
                inst.crossed = crossed;
                let (NormalizedBook::Valid { bids, asks } | NormalizedBook::Crossed { bids, asks }) =
                    book;
                record_snapshot(inst, received_ns, min_received_ns, bids, asks);
            }
        }
    }
    Ok(())
}

fn record_snapshot(
    inst: &mut InstrumentRuntime,
    raw_received_ns: i64,
    min_received_ns: i64,
    bids: Vec<PendleLevel>,
    asks: Vec<PendleLevel>,
) {
    let received_ns = raw_received_ns
        .max(min_received_ns)
        .max(inst.receive_floor_ns);
    inst.receive_floor_ns = received_ns;
    let levels = |side: &[PendleLevel]| {
        side.iter()
            .map(|level| Level {
                price: level.price,
                size: level.size,
            })
            .collect()
    };
    let payload: PendleLobPayload = LevelPayload::Snapshot {
        bids: levels(&bids),
        asks: levels(&asks),
    };
    let updates = payload.live_updates(ArchivedTradeSide::Aggressor);
    let sequence_number = inst.live.add(received_ns, received_ns, None, updates);
    let symbol = inst.config.instrument_symbol.clone();
    let precision = i32::from(inst.config.precision_decimal);
    inst.writer.hold_with(received_ns, move || {
        encode_avro_row(
            sequence_number,
            received_ns,
            received_ns,
            &symbol,
            precision,
            payload.event_type(),
            snapshot_avro(bids, asks),
        )
    });
}

fn record_trade(
    inst: &mut InstrumentRuntime,
    raw_received_ns: i64,
    min_received_ns: i64,
    block_ns: i64,
    fill: fills::NormalizedFill,
) {
    let received_ns = raw_received_ns
        .max(min_received_ns)
        .max(inst.receive_floor_ns);
    inst.receive_floor_ns = received_ns;
    let payload: PendleLobPayload = LevelPayload::Trade {
        side: fill.side,
        price: fill.price,
        size: fill.size,
        trade_id: fill.trade_id,
        extra: (),
    };
    // One envelope can hold fills from several blocks. Preserve each
    // trade's own pricing time even when they share a receive timestamp.
    let mut update = monte_engine::MarketDataUpdate::trade_update(
        inst.live.instrument_id().clone(),
        monte_feed::TradeUpdate::new(received_ns as u64, fill.side, fill.price, fill.size),
    );
    update.header.venue_timestamp_ns = (block_ns != received_ns).then_some(block_ns as u64);
    let updates = crate::live_publish::live_updates_from_market_data_updates(vec![update]);
    let sequence_number = inst.live.add(block_ns, received_ns, None, updates);
    let symbol = inst.config.instrument_symbol.clone();
    let precision = i32::from(inst.config.precision_decimal);
    inst.writer.hold_with(received_ns, move || {
        encode_avro_event(
            sequence_number,
            block_ns,
            received_ns,
            &symbol,
            precision,
            payload,
        )
    });
}

fn flush_targets(targets: &[usize], instruments: &mut [InstrumentRuntime]) -> Result<()> {
    for &idx in targets {
        let inst = &mut instruments[idx];
        inst.flush()?;
    }
    Ok(())
}

fn encode_avro_event(
    sequence_number: i64,
    event_ns: i64,
    received_ns: i64,
    symbol: &str,
    precision_decimal: i32,
    payload: PendleLobPayload,
) -> Value {
    encode_avro_row(
        sequence_number,
        event_ns,
        received_ns,
        symbol,
        precision_decimal,
        payload.event_type(),
        payload.to_avro(),
    )
}

/// The `SnapshotPayload` branch, with what Pendle says about each level.
fn snapshot_avro(bids: Vec<PendleLevel>, asks: Vec<PendleLevel>) -> Value {
    let nullable = |value: Option<f64>| match value {
        Some(value) => Value::Union(1, Box::new(Value::Double(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    };
    let levels = |side: Vec<PendleLevel>| {
        Value::Array(
            side.into_iter()
                .map(|level| {
                    Value::Record(vec![
                        ("price".to_owned(), Value::Double(level.price)),
                        ("size".to_owned(), Value::Double(level.size)),
                        ("impliedApy".to_owned(), nullable(level.implied_apy)),
                        (
                            "incentiveQualifiedSize".to_owned(),
                            nullable(level.incentive_qualified_size),
                        ),
                    ])
                })
                .collect(),
        )
    };
    Value::Union(
        0,
        Box::new(Value::Record(vec![
            ("bids".to_owned(), levels(bids)),
            ("asks".to_owned(), levels(asks)),
        ])),
    )
}

fn encode_avro_row(
    sequence_number: i64,
    event_ns: i64,
    received_ns: i64,
    symbol: &str,
    precision_decimal: i32,
    event_type: Value,
    payload: Value,
) -> Value {
    Value::Record(vec![
        ("eventType".to_owned(), event_type),
        ("sequenceNumber".to_owned(), Value::Long(sequence_number)),
        ("timestampNs".to_owned(), Value::Long(event_ns)),
        ("receivedTimestampNs".to_owned(), Value::Long(received_ns)),
        ("symbol".to_owned(), Value::String(symbol.to_owned())),
        ("precisionDecimal".to_owned(), Value::Int(precision_decimal)),
        ("payload".to_owned(), payload),
    ])
}
