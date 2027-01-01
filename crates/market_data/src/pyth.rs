//! The Pyth Pro recorder (`pyth_recorder`): every tick of the recorded feeds
//! on one channel, from Pyth Pro's websocket, into one Avro segment per feed
//! per window and onto the live stream. History: `pyth_backfill`.
//!
//! Pyth Pro publishes an aggregated quote per feed per tick (best bid, best
//! ask, median price), no sizes and no trades; see `monte_venues::pyth`.
//! Every tick is archived; a tick carrying its price forward normalizes to no
//! update but still goes out as an envelope, so `publisher_sequence` has no
//! holes.

use crate::avro_files::live_segment_start_for;
use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader,
    live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns};
use crate::recorder_output;
use crate::recorder_websocket::ReadyFrames;
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema as AvroSchema};
use config::{Config, MarketConfig};
use dotenvy::dotenv;
pub(crate) use events::{ArchivedTick, PythQuoteNormalizer, PythTick};
use futures_util::SinkExt;
use monte_core::InstrumentId;
use monte_venues::pyth as definitions;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};
use stream::{AnyConnection, Connection, Dedupe, ServerMessage};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

mod backfill;
mod config;
mod events;
mod stream;

/// How long each connection has to open, and then to confirm its
/// subscription.
#[cfg(not(test))]
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(15);
/// Short in tests: a test waiting it out holds the shared environment lock,
/// and other recorders' tests time their fake venues from before they take it.
#[cfg(test)]
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_millis(500);

/// How long after a window ends its segments are closed. Windows are closed
/// by the local clock but ticks are filed by Pyth's timestamp, so a tick
/// stamped just before a boundary may arrive after it; the grace keeps such
/// a tick in its window. A tick later than that is dropped and counted,
/// because its window's segment is already finalized.
const LATE_TICK_GRACE: Duration = Duration::from_secs(2);

/// The least silence that ends the recorder, whatever the channel.
#[cfg_attr(test, allow(dead_code))]
const SILENCE_FLOOR: Duration = Duration::from_secs(10);

/// How long a subscribed connection may deliver nothing before the recorder
/// fails: ten channel intervals, and at least `floor`. Pyth sends every
/// fixed-rate tick even when no price moved, so a connection that stays open
/// but goes quiet has stalled, and the recorder must not carry on with less
/// than it subscribed to, nor hang when every connection stalls.
pub(crate) fn silence_limit(channel: definitions::Channel, floor: Duration) -> Duration {
    let interval = match channel {
        definitions::Channel::RealTime | definitions::Channel::FixedRate1000Ms => {
            Duration::from_secs(1)
        }
        definitions::Channel::FixedRate200Ms => Duration::from_millis(200),
        definitions::Channel::FixedRate50Ms => Duration::from_millis(50),
    };
    (interval * 10).max(floor)
}

#[cfg(not(test))]
fn recorder_silence_limit(channel: definitions::Channel) -> Duration {
    silence_limit(channel, SILENCE_FLOOR)
}

/// Short in tests, for the same reason as `SUBSCRIBE_TIMEOUT`, and well over
/// the longest gap between a fake endpoint's frames (20 ms).
#[cfg(test)]
fn recorder_silence_limit(_channel: definitions::Channel) -> Duration {
    Duration::from_millis(500)
}

fn parse_event_schema() -> Result<&'static AvroSchema> {
    Ok(Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/pyth_market_event.avsc"))
            .context("failed to parse Pyth Avro schema")?,
    )))
}

/// Refuse to archive `definition` under `data_dir` when another feed is
/// already archived there under the same instrument ID. The naming rule drops
/// `/` and `-` (`Equity.US.BRK-B/USD` is `PYTH.EQUITY.US.BRKBUSD`), so a feed
/// Pyth lists later could take a name already in use; replay finds a market
/// by its name, and would read whichever feed it met first.
pub(crate) fn refuse_a_name_another_feed_holds(
    data_dir: &Path,
    definition: &definitions::MarketDefinition,
) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Named {
        instrument: String,
    }
    let events = data_dir.join(definitions::EVENTS_STREAM);
    let Ok(entries) = std::fs::read_dir(&events) else {
        return Ok(());
    };
    let own_dir = definition.market_dir();
    for dir in entries.flatten().map(|entry| entry.path()) {
        let Some(name) = dir.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name == own_dir || !dir.is_dir() {
            continue;
        }
        let Some(raw) = crate::replay::recorded_markets::newest_definition_json(&dir) else {
            continue;
        };
        let Ok(named) = serde_json::from_slice::<Named>(&raw) else {
            continue;
        };
        if named.instrument == definition.instrument {
            bail!(
                "Pyth Pro feed {} ({}) would be {}, but feed {name} is already archived \
                 under that name in {}; the naming rule must tell them apart before either \
                 is recorded again",
                definition.pyth_lazer_id,
                definition.symbol,
                definition.instrument,
                events.display()
            );
        }
    }
    Ok(())
}

/// Refuse to write `definition`'s feed under `data_dir` when it would mix
/// with what is already archived there: a name another feed holds, or a
/// channel other than the one the feed is recorded on. Segments on two
/// channels in one market directory would replay as one series at two tick
/// rates. `doing` names the writer for the message: `record` or `backfill`.
pub(crate) fn refuse_to_mix_archives(
    data_dir: &Path,
    definition: &definitions::MarketDefinition,
    doing: &str,
) -> Result<()> {
    refuse_a_name_another_feed_holds(data_dir, definition)?;
    // Read the feed's own directory, not `recorded_market`: that lookup is
    // remembered for the life of the process, so a miss here would hide the
    // segments a backfill is about to write.
    let market_dir = data_dir
        .join(definitions::EVENTS_STREAM)
        .join(definition.market_dir());
    let Some(raw) = crate::replay::recorded_markets::newest_definition_json(&market_dir) else {
        return Ok(());
    };
    let recorded: definitions::MarketDefinition =
        serde_json::from_slice(&raw).with_context(|| {
            format!(
                "the market_definition in {}'s newest segment does not parse",
                market_dir.display()
            )
        })?;
    if recorded.channel != definition.channel {
        bail!(
            "{} is recorded on {} under {}; refusing to {doing} it on {}",
            definition.instrument,
            recorded.channel,
            market_dir.display(),
            definition.channel
        );
    }
    Ok(())
}

pub async fn run_from_env() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenv().ok();
    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = parse_event_schema()?;
    App::new(config, schema)?.run().await
}

pub async fn run_backfill_from_env() -> Result<()> {
    dotenv().ok();
    let config = config::BackfillConfig::from_env().await?;
    crate::archive_lock::claim(&config.base.data_dir)?;
    let schema = parse_event_schema()?;
    backfill::BackfillApp::new(config, schema)?.run().await
}

struct App {
    config: Config,
    markets: HashMap<u32, MarketRuntime>,
    dedupe: Dedupe,
    recording_start_ns: i64,
    /// Ticks stamped before this fall in a window whose segments are closed.
    closed_before_ns: i64,
    /// Ticks dropped because their window was already closed.
    late_ticks: u64,
}

impl App {
    fn new(config: Config, schema: &'static AvroSchema) -> Result<Self> {
        for market in &config.markets {
            refuse_to_mix_archives(&config.data_dir, &market.definition, "record")?;
        }
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("pyth-market-data-writer");
        let publisher_session_id = new_publisher_session_id("pyth");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.id(),
                    MarketRuntime::new(
                        market,
                        &config,
                        schema,
                        recording_start_ns,
                        LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                definitions::VENUE,
                                market.definition.instrument_symbol(),
                                Some(&market.definition.asset_type),
                                &publisher_session_id,
                            ),
                        ),
                    )?,
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let closed_before_ns = config
            .segment_duration
            .map(|duration| {
                let width_ns = duration.as_nanos().min(i64::MAX as u128) as i64;
                recording_start_ns.div_euclid(width_ns) * width_ns
            })
            .unwrap_or(i64::MIN);
        Ok(Self {
            config,
            markets,
            dedupe: Dedupe::default(),
            recording_start_ns,
            closed_before_ns,
            late_ticks: 0,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        if self.dedupe.duplicates > 0 {
            eprintln!(
                "Pyth Pro: dropped {} ticks another connection delivered first",
                self.dedupe.duplicates
            );
        }
        if self.late_ticks > 0 {
            eprintln!(
                "Pyth Pro: dropped {} ticks that arrived after their window closed",
                self.late_ticks
            );
        }
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let ids: Vec<u32> = self.config.markets.iter().map(MarketConfig::id).collect();
        let subscribe = stream::subscribe_request(&ids, self.config.channel);
        // Open every endpoint at once and record from those that open: one
        // endpoint down (a Pyth deploy rolls them one at a time) must not
        // keep the recorder from starting. One that opens and later fails
        // still ends it, and a restart tries every endpoint again.
        let opening = self.config.ws_urls.iter().map(|url| {
            let connect = stream::connect(url, &self.config.api_key);
            async move {
                tokio::time::timeout(SUBSCRIBE_TIMEOUT, connect)
                    .await
                    .map_err(|_| {
                        anyhow!("Pyth Pro {url} did not open within {SUBSCRIBE_TIMEOUT:?}")
                    })?
            }
        });
        let mut opened_connections = Vec::new();
        let mut failures = Vec::new();
        for opened in futures_util::future::join_all(opening).await {
            match opened {
                Ok(connection) => opened_connections.push(connection),
                Err(error) => failures.push(format!("{error:#}")),
            }
        }
        // Subscribe only once every handshake attempt has finished, so healthy
        // endpoints do not stream unread ticks while a slow one times out.
        let mut connections = Vec::with_capacity(opened_connections.len());
        for mut connection in opened_connections {
            match tokio::time::timeout(SUBSCRIBE_TIMEOUT, connection.subscribe(&subscribe)).await {
                Ok(Ok(())) => connections.push(connection),
                Ok(Err(error)) => failures.push(format!("{error:#}")),
                Err(_) => failures.push(format!(
                    "Pyth Pro {} did not accept subscribe within {SUBSCRIBE_TIMEOUT:?}",
                    connection.url
                )),
            }
        }
        if connections.is_empty() {
            bail!("no Pyth Pro endpoint opened: {}", failures.join("; "));
        }
        for failure in &failures {
            eprintln!("Pyth Pro: {failure}; recording from the endpoints that opened");
        }
        eprintln!(
            "Pyth Pro: subscribed {} feeds on {} over {} of {} connections",
            ids.len(),
            self.config.channel,
            connections.len(),
            self.config.ws_urls.len()
        );
        let subscribe_due = Instant::now() + SUBSCRIBE_TIMEOUT;
        let silence = recorder_silence_limit(self.config.channel);
        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut start = 0;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.close_expired_writers(now_timestamp_ns()?)?;
                    if Instant::now() >= subscribe_due
                        && let Some(late) = connections.iter().find(|c| !c.subscribed)
                    {
                        bail!(
                            "Pyth Pro {} did not confirm the subscription within {:?}",
                            late.url,
                            SUBSCRIBE_TIMEOUT
                        );
                    }
                    if let Some(stalled) = connections
                        .iter()
                        .find(|c| c.subscribed && c.last_text.elapsed() > silence)
                    {
                        bail!(
                            "Pyth Pro {} delivered nothing for {:.1}s after subscribing",
                            stalled.url,
                            stalled.last_text.elapsed().as_secs_f64()
                        );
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
                (index, message) = AnyConnection { connections: &mut connections, start } => {
                    start = (index + 1) % connections.len();
                    // Take the rest of the read that completed this frame, so
                    // its ticks go out as one envelope per market.
                    let connection = &mut connections[index];
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, connection.clock.last_read_ns());
                    loop {
                        let (message, received_ns) = frame;
                        self.handle_frame(connection, message, received_ns).await?;
                        let Some(next) = ready.next(&mut connection.ws, &connection.clock) else {
                            break;
                        };
                        frame = (next.message, next.received_ns);
                    }
                }
            }
            // Publish what the frames just handled gathered.
            self.flush_live()?;
        }
        Ok(())
    }

    async fn handle_frame(
        &mut self,
        connection: &mut Connection,
        message: Option<Result<Message, WsError>>,
        received_ns: i64,
    ) -> Result<()> {
        let Some(message) = message else {
            bail!("Pyth Pro {} closed", connection.url);
        };
        let text = match message.with_context(|| format!("Pyth Pro {} failed", connection.url))? {
            Message::Text(text) => text.to_string(),
            Message::Binary(bytes) => String::from_utf8(bytes.to_vec()).with_context(|| {
                format!(
                    "Pyth Pro {} sent a binary frame that is not UTF-8",
                    connection.url
                )
            })?,
            Message::Ping(payload) => {
                connection
                    .ws
                    .send(Message::Pong(payload))
                    .await
                    .context("failed to send pong")?;
                return Ok(());
            }
            // Pyth closes every connection after 24 hours; the recorder exits
            // so the restart shows in the segment names.
            Message::Close(frame) => bail!(
                "Pyth Pro {} closed the connection: {frame:?}",
                connection.url
            ),
            Message::Pong(_) | Message::Frame(_) => return Ok(()),
        };
        connection.last_text = Instant::now();
        match stream::parse_server_message(&text)
            .with_context(|| format!("from {}", connection.url))?
        {
            ServerMessage::Subscribed { ignored } => {
                connection.subscribed = true;
                if let Some(ignored) = ignored {
                    eprintln!(
                        "Pyth Pro {}: refused feeds {ignored}; recording the rest",
                        connection.url
                    );
                }
            }
            ServerMessage::Update {
                timestamp_us,
                feeds,
            } => {
                for feed in &feeds {
                    self.take(PythTick::from_stream(feed, timestamp_us, received_ns)?)?;
                }
            }
            ServerMessage::Ignored => {}
        }
        Ok(())
    }

    /// Archive and publish a tick unless another connection delivered it
    /// first or its window is already closed.
    fn take(&mut self, tick: PythTick) -> Result<()> {
        if !self.dedupe.take(tick.price_feed_id, tick.ts_update_ns) {
            return Ok(());
        }
        if tick.ts_update_ns < self.closed_before_ns {
            if self.late_ticks == 0 {
                eprintln!(
                    "Pyth Pro feed {} sent a tick for a window already closed; \
                     dropping it and any others, counted at exit",
                    tick.price_feed_id
                );
            }
            self.late_ticks += 1;
            return Ok(());
        }
        self.append(tick)
    }

    fn append(&mut self, tick: PythTick) -> Result<()> {
        let market = self.markets.get_mut(&tick.price_feed_id).ok_or_else(|| {
            anyhow!(
                "Pyth Pro sent feed {}, which is not subscribed",
                tick.price_feed_id
            )
        })?;
        market.append(tick)
    }

    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_each(
            self.markets
                .values_mut()
                .map(|m| (&mut m.live, &mut m.writer)),
        )
    }

    /// Close the windows that ended `LATE_TICK_GRACE` before `now_ns`, and
    /// refuse ticks for them from now on.
    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        let cutoff_ns = now_ns.saturating_sub(LATE_TICK_GRACE.as_nanos() as i64);
        for market in self.markets.values_mut() {
            market.writer.close_expired(cutoff_ns)?;
        }
        let segment_duration_ns = self
            .config
            .segment_duration
            .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64);
        // Every window before the one holding the cutoff ended by it. The
        // first window begins at the UTC boundary containing
        // `recording_start_ns` (which `closed_before_ns` already enforces), so
        // `closed_before_ns` advances once that first window closes.
        let open_from_ns =
            live_segment_start_for(cutoff_ns, self.recording_start_ns, segment_duration_ns);
        if open_from_ns > self.recording_start_ns {
            self.closed_before_ns = self.closed_before_ns.max(open_from_ns);
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets.values_mut().map(|m| &mut m.writer))
    }
}

struct MarketRuntime {
    definition: definitions::MarketDefinition,
    instrument: InstrumentId,
    normalizer: PythQuoteNormalizer,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    /// Ticks whose exponent differed from the definition's, reported once.
    exponent_mismatch_reported: bool,
}

impl MarketRuntime {
    fn new(
        market: &MarketConfig,
        config: &Config,
        schema: &'static AvroSchema,
        recording_start_ns: i64,
        live: LiveBatcher,
    ) -> Result<Self> {
        Ok(Self {
            definition: market.definition.clone(),
            instrument: InstrumentId::from(market.definition.instrument.as_str()),
            normalizer: PythQuoteNormalizer::default(),
            live,
            writer: RotatingAvroWriter::spawn(
                "pyth-avro-writer",
                writer_spec(
                    schema,
                    config.avro_codec.codec(),
                    config.data_dir.clone(),
                    market,
                    recording_start_ns,
                    config.segment_duration,
                ),
            )?,
            exponent_mismatch_reported: false,
        })
    }

    fn append(&mut self, tick: PythTick) -> Result<()> {
        if tick.exponent != self.definition.exponent && !self.exponent_mismatch_reported {
            // The row keeps the message's exponent, and replay scales by it.
            eprintln!(
                "Pyth Pro feed {} sent exponent {}, its definition says {}",
                tick.price_feed_id, tick.exponent, self.definition.exponent
            );
            self.exponent_mismatch_reported = true;
        }
        // The same normalizer replay runs over the archived row.
        let updates = self.normalizer.apply(&tick, &self.instrument)?;
        // The envelope runs on the replay clock, the tick time, so a live
        // packet has the timestamp a replayed one does; ticks of one time
        // share an envelope, as replay merges them into one packet. A tick
        // that normalizes to nothing still takes its sequence number.
        let sequence_number = self.live.add(
            tick.ts_feed_ns.unwrap_or(tick.ts_update_ns),
            tick.ts_update_ns,
            None,
            live_updates_from_market_data_updates(updates),
        );
        let symbol = self.definition.symbol.clone();
        let channel = self.definition.channel.clone();
        let timestamp_ns = tick.ts_update_ns;
        // Held until the envelope is published (`flush_live`).
        self.writer.hold_with(timestamp_ns, move || {
            tick.to_avro(sequence_number, &symbol, &channel)
        });
        Ok(())
    }
}

/// How a Pyth market's segments are opened: under
/// `{MARKET_DATA_ROOT}/pyth/events/<pyth_lazer_id>/`.
fn writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join(definitions::EVENTS_STREAM),
        market_dir: market.definition.market_dir(),
        metadata: vec![
            (
                "dataset_kind".to_string(),
                definitions::EVENTS_STREAM.to_string(),
            ),
            ("exchange".to_string(), definitions::ARCHIVE_DIR.to_string()),
            (
                "pyth_lazer_id".to_string(),
                market.definition.pyth_lazer_id.to_string(),
            ),
            ("channel".to_string(), market.definition.channel.clone()),
            (
                "market_symbol".to_string(),
                market.definition.instrument_symbol().to_string(),
            ),
            (
                "market_definition".to_string(),
                market.definition_json.clone(),
            ),
            ("schema_version".to_string(), "v1".to_string()),
        ],
        recording_start_ns,
        segment_duration,
        label: "Pyth",
    }
}

#[cfg(test)]
#[path = "pyth_tests.rs"]
mod tests;
