//! Aster USD-M perpetual depth and per-fill trades recorder.

pub mod book;
mod rest_budget;
#[cfg(test)]
mod session_tests;
use book::{Book, Event, LIMIT_STR, Row, Snapshot};
use rest_budget::RestBudget;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::level_events::{LevelPayload, full_level_updates};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use crate::recorder_common::{
    AvroCodecChoice, IMAGE_TICK, ShutdownSignal, env_var_any, market_data_root_env, next_image_ns,
    now_timestamp_ns, parse_segment_duration_env, periodic_images_enabled, run_seconds_env,
};
use crate::recorder_output;
use crate::recorder_websocket::{connect_websocket, drain_ready_frames, skip_interval};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, ensure};
use apache_avro::Schema;
use futures_util::{SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_feed::{BookSnapshot, FeedBookLevel, MarketDataUpdate};
use monte_venues::aster::{self, MarketId};
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};
use tokio::{
    task::JoinSet,
    time::{Duration, Instant, sleep_until},
};
use tokio_tungstenite::tungstenite::Message;

const MAX_SNAPSHOT_FAILURES: u32 = 5;
const HEARTBEAT_PERIOD: Duration = Duration::from_secs(20);
const DEPTH_SILENCE_LIMIT: Duration = Duration::from_secs(120);

pub fn avro_schema() -> Result<&'static Schema> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    if let Some(schema) = SCHEMA.get() {
        return Ok(schema);
    }
    let parsed = Schema::parse_str(include_str!("../../schemas/aster_market_event.avsc"))?;
    Ok(SCHEMA.get_or_init(|| parsed))
}

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(borrow)]
    data: Event<'a>,
}

/// One clock per subscription. Even a diff with no changed levels can
/// advance the sequence, while a repeated frame cannot prove freshness.
#[derive(Default)]
struct DepthProgress {
    latest: Option<(i64, Instant)>,
}

impl DepthProgress {
    fn observe(&mut self, data: &Event<'_>, now: Instant) {
        if let Event::Depth { u, .. } = data
            && self.latest.is_none_or(|(last, _)| *u > last)
        {
            self.latest = Some((*u, now));
        }
    }

    fn check(&self, symbol: &str, connected: Instant, now: Instant) -> Result<()> {
        let since = self.latest.map_or(connected, |(_, time)| time);
        ensure!(
            now.duration_since(since) < DEPTH_SILENCE_LIMIT,
            "Aster {symbol} depth has not advanced for {}s",
            DEPTH_SILENCE_LIMIT.as_secs()
        );
        Ok(())
    }
}

#[derive(Default)]
struct SnapshotRequests {
    pending: bool,
    attempts: u32,
}

impl SnapshotRequests {
    // A REST response can be ahead of every buffered diff. Count each
    // request until a depth frame actually seeds the book.
    fn begin(&mut self, book: &Book, symbol: &str) -> Result<Option<u32>> {
        if !book.needs_snapshot() || self.pending {
            return Ok(None);
        }
        ensure!(
            self.attempts < MAX_SNAPSHOT_FAILURES,
            "Aster {symbol} failed to seed after {MAX_SNAPSHOT_FAILURES} snapshots"
        );
        self.pending = true;
        self.attempts += 1;
        Ok(Some(self.attempts - 1))
    }
}

#[derive(Default)]
struct LiveBookClock {
    last_depth: Option<i64>,
}

impl LiveBookClock {
    fn prepare(
        &mut self,
        instrument: &InstrumentId,
        row: &Row,
        received: i64,
    ) -> Result<(i64, i64, Vec<LiveMarketDataUpdate>)> {
        match &row.payload {
            LevelPayload::Trade { .. } => (),
            // An empty marker must reach even a seeded consumer.
            LevelPayload::Snapshot { bids, asks } if bids.is_empty() && asks.is_empty() => {
                self.last_depth = None;
            }
            LevelPayload::Snapshot { bids, asks } if row.time.is_none() => {
                let last = self
                    .last_depth
                    .context("Aster minute image without a depth receipt")?;
                let levels = |side: &[crate::level_events::Level]| {
                    side.iter()
                        .map(|l| FeedBookLevel::aggregate(l.price, l.size))
                        .collect::<Vec<_>>()
                };
                let snapshot = BookSnapshot::new(
                    last.try_into()?,
                    instrument.clone(),
                    levels(bids),
                    levels(asks),
                );
                let update = MarketDataUpdate::recorder_book_snapshot(snapshot);
                return Ok((
                    last,
                    last,
                    vec![LiveMarketDataUpdate::Update(Box::new(update))],
                ));
            }
            _ => self.last_depth = Some(received),
        }
        let event = row.time.unwrap_or(received);
        let updates = full_level_updates(instrument, &row.payload, event, received)?;
        Ok((event, received, updates))
    }
}

struct Market {
    depth: DepthProgress,
    symbol: Arc<str>,
    book: Book,
    requests: SnapshotRequests,
    clock: LiveBookClock,
    first_row: bool,
    next_image: i64,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl Market {
    fn emit(&mut self, row: Row, received: i64) -> Result<()> {
        // The previous process may have crashed with a valid book. Put
        // the marker and first trade in the same live and replay packet.
        if self.first_row && matches!(row.payload, LevelPayload::Trade { .. }) {
            self.emit_row(Book::default().image(), received)?;
        }
        self.first_row = false;
        self.emit_row(row, received)
    }

    fn emit_row(&mut self, row: Row, received: i64) -> Result<()> {
        let (event_time, live_received, updates) =
            self.clock
                .prepare(self.live.instrument_id(), &row, received)?;
        let sequence = self
            .live
            .add(event_time, live_received, row.sequence, updates);
        let symbol = self.symbol.clone();
        self.writer
            .hold_with(received, move || row.avro(&symbol, received, sequence));
        Ok(())
    }

    fn maybe_spawn_snapshot(
        &mut self,
        snapshots: &mut JoinSet<(Arc<str>, Result<Snapshot>)>,
        client: &SnapshotClient,
    ) -> Result<()> {
        if let Some(failures) = self.requests.begin(&self.book, &self.symbol)? {
            snapshots.spawn(fetch(client.clone(), self.symbol.clone(), failures));
        }
        Ok(())
    }
}

pub async fn run_from_env() -> Result<()> {
    dotenvy::dotenv().ok();
    crate::avro_files::require_segment_spool()?;
    let ids = crate::recorded_instruments::load_recorded::<MarketId>()?;
    ensure!(
        !ids.is_empty(),
        "MARKET_DATA_RECORDED_INSTRUMENTS must list at least one Aster market"
    );
    ensure!(ids.len() <= 100, "Aster allows 200 streams, two per market");
    let root = market_data_root_env().join("aster");
    crate::archive_lock::claim(&root)?;
    let rest = env_var_any(&["ASTER_REST_URL"]).unwrap_or_else(|| aster::DEFAULT_REST_URL.into());
    let ws = env_var_any(&["ASTER_WS_URL"]).unwrap_or_else(|| "wss://fstream.asterdex.com".into());
    let http = crate::binance::depth_snapshot::http_client_for_venue("Aster")?;
    let budget = RestBudget::open(&root)?;
    let rest = rest.trim_end_matches('/');
    let listing = http
        .get(format!("{rest}/fapi/v3/exchangeInfo"))
        .header(reqwest::header::USER_AGENT, "monte-market-data");
    let response = budget.send(listing, rest_budget::LISTING).await?;
    let definitions =
        aster::resolve_markets(&ids, &response.bytes().await?).map_err(anyhow::Error::msg)?;
    let mut shutdown = ShutdownSignal::new()?;
    let publisher = BestEffortNatsPublisher::from_env("aster-recorder");
    let session = new_publisher_session_id("aster");
    let schema = avro_schema()?;
    let recording_start_ns = now_timestamp_ns()?;
    let codec = AvroCodecChoice::from_env()?;
    let segment_duration = parse_segment_duration_env()?;
    let mut markets = HashMap::new();
    let mut streams = Vec::new();
    for def in definitions {
        let symbol = def.symbol.to_ascii_lowercase();
        streams.push(format!("{symbol}@depth@100ms/{symbol}@trade"));
        let live = LiveBatcher::new(
            publisher.clone(),
            LiveEnvelopeHeader::for_market(
                aster::VENUE,
                def.instrument_symbol(),
                Some("perp"),
                &session,
            ),
        );
        let writer = RotatingAvroWriter::spawn(
            "aster-avro-writer",
            RotatingWriterSpec {
                schema,
                codec: codec.codec(),
                dataset_dir: root.join("events"),
                market_dir: def.symbol.clone(),
                metadata: vec![
                    ("dataset_kind".into(), "events".into()),
                    ("exchange".into(), "aster".into()),
                    ("venue_symbol".into(), def.symbol.clone()),
                    ("symbol".into(), def.instrument_symbol().into()),
                    ("instrument".into(), def.instrument.clone()),
                    ("market_definition".into(), serde_json::to_string(&def)?),
                    ("schema_version".into(), "v1".into()),
                ],
                recording_start_ns,
                segment_duration,
                label: "Aster",
            },
        )?;
        markets.insert(
            def.symbol.clone(),
            Market {
                depth: DepthProgress::default(),
                symbol: def.symbol.into(),
                book: Book::default(),
                requests: SnapshotRequests::default(),
                clock: LiveBookClock::default(),
                first_row: true,
                next_image: next_image_ns(recording_start_ns),
                live,
                writer,
            },
        );
    }
    let url = format!(
        "{}/stream?streams={}",
        ws.trim_end_matches('/'),
        streams.join("/")
    );
    let client = SnapshotClient {
        http,
        url: format!("{rest}/fapi/v3/depth"),
        budget,
    };
    let result = record(&mut markets, &mut shutdown, &client, &url).await;
    // A clean stop also ends book continuity across archive segments.
    let invalidate = now_timestamp_ns().and_then(|now| {
        for market in markets.values_mut() {
            if let Some(marker) = market.book.invalidate() {
                market.emit(marker, now)?;
            }
        }
        Ok(())
    });
    let flush = recorder_output::flush_all(&mut markets, |m| (&mut m.live, &mut m.writer));
    let close = recorder_output::close(markets.values_mut().map(|m| &mut m.writer));
    // A snapshot task can be cancelled while saving a throttle response.
    // Persist any observed deadline before the supervisor can restart us.
    let budget_flush = client.budget.flush().await;
    result
        .and(invalidate)
        .and(flush)
        .and(close)
        .and(budget_flush)
}

#[derive(Clone)]
struct SnapshotClient {
    http: reqwest::Client,
    url: String,
    budget: RestBudget,
}

async fn fetch(
    client: SnapshotClient,
    symbol: Arc<str>,
    failures: u32,
) -> (Arc<str>, Result<Snapshot>) {
    if failures > 0 {
        let secs = 1_u64.checked_shl(failures - 1).unwrap_or(16).min(16);
        tokio::time::sleep(Duration::from_secs(secs)).await;
    }
    let result = async {
        let request = client
            .http
            .get(&client.url)
            .query(&[("symbol", symbol.as_ref()), ("limit", LIMIT_STR)]);
        let response = client.budget.send(request, rest_budget::DEPTH).await?;
        Ok(response.json().await?)
    }
    .await;
    (symbol, result)
}

async fn record(
    markets: &mut HashMap<String, Market>,
    shutdown: &mut ShutdownSignal,
    client: &SnapshotClient,
    url: &str,
) -> Result<()> {
    let stop = run_seconds_env()?.map(|duration| Instant::now() + duration);
    let (mut ws, clock) = tokio::select! {
        _ = shutdown.recv() => return Ok(()),
        _ = sleep_until(stop.unwrap_or_else(Instant::now)), if stop.is_some() => return Ok(()),
        result = tokio::time::timeout(Duration::from_secs(15), connect_websocket(url)) => result??,
    };
    let mut snapshots = JoinSet::new();
    let mut tick = skip_interval(IMAGE_TICK);
    let mut heartbeat = skip_interval(HEARTBEAT_PERIOD);
    let connected = Instant::now();
    loop {
        tokio::select! {
            _ = shutdown.recv() => return Ok(()),
            _ = sleep_until(stop.unwrap_or_else(Instant::now)), if stop.is_some() => return Ok(()),
            Some(result) = snapshots.join_next() => {
                let (symbol, snapshot_result): (Arc<str>, Result<Snapshot>) = result?;
                let market = markets
                    .get_mut(symbol.as_ref())
                    .context("unexpected Aster snapshot")?;
                market.requests.pending = false;
                let applied = match snapshot_result {
                    Ok(snapshot) => market.book.snapshot(snapshot),
                    Err(err) => Err(err),
                };
                if let Err(err) = applied {
                    eprintln!("Aster {symbol} snapshot failed: {err:#}");
                }
                market.maybe_spawn_snapshot(&mut snapshots, client)?;
            }
            message = ws.next() => {
                drain_ready_frames(&mut ws, &clock, message, "Aster", |text, received| {
                    let Frame { data } = serde_json::from_str(text).context("invalid Aster frame")?;
                    let market = markets
                        .get_mut(data.symbol())
                        .context("unknown Aster symbol")?;
                    market.depth.observe(&data, Instant::now());
                    let was_seeded = market.book.seeded;
                    if let Some(row) = market.book.apply(data)? {
                        if market.book.seeded && !was_seeded {
                            market.requests.attempts = 0;
                            market.next_image = next_image_ns(received);
                        }
                        market.emit(row, received)?;
                    }
                    market.maybe_spawn_snapshot(&mut snapshots, client)?;
                    Ok(())
                }).await?;
            }
            _ = heartbeat.tick() => {
                ws.send(Message::Ping(Vec::new().into()))
                    .await
                    .context("failed to send Aster websocket ping")?;
            }
            _ = tick.tick() => {
                // Check all subscriptions before publishing any minute images.
                let tick_time = Instant::now();
                for market in markets.values() {
                    market.depth.check(&market.symbol, connected, tick_time)?;
                }
                let now = now_timestamp_ns()?;
                for market in markets.values_mut() {
                    market.maybe_spawn_snapshot(&mut snapshots, client)?;
                    if periodic_images_enabled() && now >= market.next_image && market.book.seeded {
                        market.emit(market.book.image(), now)?;
                        market.next_image = next_image_ns(now);
                    }
                }
                // Publish minute images to NATS before releasing/closing segments.
                recorder_output::flush_all(markets, |m| (&mut m.live, &mut m.writer))?;
                recorder_output::close_expired(markets.values_mut().map(|m| &mut m.writer), now)?;
                continue;
            }
        }
        recorder_output::flush_all(markets, |m| (&mut m.live, &mut m.writer))?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_advancing_depth_keeps_each_subscription_alive() {
        let connected = Instant::now();
        let deadline = connected + DEPTH_SILENCE_LIMIT;
        let mut btc = DepthProgress::default();
        let mut eth = DepthProgress::default();
        let trade: Frame = serde_json::from_str(
            r#"{"data":{"e":"trade","s":"BTCUSDT","E":1,"T":1,"t":1,"p":"100","q":"1","m":true}}"#,
        )
        .unwrap();
        let depth: Frame = serde_json::from_str(
            r#"{"data":{"e":"depthUpdate","s":"ETHUSDT","E":1,"T":1,"U":9,"u":10,"pu":8,"b":[],"a":[]}}"#,
        ).unwrap();
        let later = connected + Duration::from_secs(10);
        btc.observe(&trade.data, later);
        eth.observe(&depth.data, later);
        assert!(btc.check("BTCUSDT", connected, later).is_ok());
        assert!(btc.check("BTCUSDT", connected, deadline).is_err());
        assert!(eth.check("ETHUSDT", connected, deadline).is_ok());

        eth.observe(&depth.data, deadline);
        let expires = later + DEPTH_SILENCE_LIMIT;
        assert!(eth.check("ETHUSDT", connected, expires).is_err());
        let next: Frame = serde_json::from_str(
            r#"{"data":{"e":"depthUpdate","s":"ETHUSDT","E":2,"T":2,"U":11,"u":11,"pu":10,"b":[],"a":[]}}"#,
        ).unwrap();
        eth.observe(&next.data, expires);
        assert!(eth.check("ETHUSDT", connected, expires).is_ok());
    }
}
