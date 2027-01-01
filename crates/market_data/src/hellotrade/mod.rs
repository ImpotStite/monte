//! HelloTrade public snapshots/trades. Receive time preserves cross-channel causality.
pub(crate) mod avro;
pub(crate) mod event;
mod metadata;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod latency_bench;

use crate::avro_files::live_segment_start_for;
use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveEnvelopeMeta,
    LiveMarketDataUpdate, flat_live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorded_instruments::load_recorded;
use crate::recorder_output;
use crate::recorder_websocket::ReadyFrames;
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema};
use event::{Event, MarketState, Payload};
use futures_util::{SinkExt, StreamExt};
use monte_venues::hellotrade::HelloTradeNetwork;
use monte_venues::hellotrade::market::{self, InstrumentListing, MarketDefinition};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    env,
    fs::File,
    io::{BufRead, BufReader},
    path::PathBuf,
};
use tokio::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

struct MarketRuntime {
    instrument: String,
    state: MarketState,
    /// The archive, written on its own thread so compression and flushes
    /// never hold up the feed.
    writer: BackgroundAvroWriter,
    /// The segment the last archived event went to.
    segment_start_ns: Option<i64>,
    /// The latest book, which opens each new segment.
    last_book: Option<Event>,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
}
impl MarketRuntime {
    fn new(
        market: &RecordedMarket,
        root: &std::path::Path,
        schema: &'static Schema,
        codec: Codec,
        recording_start_ns: i64,
        segment_seconds: i64,
        live: LiveBatcher,
    ) -> Result<Self> {
        ensure!(segment_seconds > 0, "invalid segment duration");
        let metadata = [
            ("exchange", "hellotrade"),
            ("dataset_kind", "events"),
            ("raw_symbol", market.raw_symbol.as_str()),
            ("market_definition", market.definition_json.as_str()),
            ("timestamp_basis", "receive"),
            ("schema_version", "1"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .to_vec();
        Ok(Self {
            instrument: format!("HELLOTRADE.{}", market.symbol),
            state: MarketState::default(),
            writer: RotatingAvroWriter::spawn(
                "hellotrade-avro-writer",
                RotatingWriterSpec {
                    schema,
                    codec,
                    dataset_dir: root.join("hellotrade/events"),
                    market_dir: market.raw_symbol.clone(),
                    metadata,
                    recording_start_ns,
                    segment_duration: Some(Duration::from_secs(segment_seconds as u64)),
                    label: "HelloTrade",
                },
            )?,
            segment_start_ns: None,
            last_book: None,
            live,
        })
    }

    /// Archive `event`. Each segment after the first opens with the latest
    /// book, stamped at the segment's start, so replay can seed a book from
    /// that segment alone.
    fn archive(&mut self, event: Event, recording_start_ns: i64, segment_ns: i64) -> Result<()> {
        let start =
            live_segment_start_for(event.timestamp_ns, recording_start_ns, Some(segment_ns));
        if self.segment_start_ns.replace(start) != Some(start)
            && let Some(book) = &self.last_book
        {
            let mut seed = book.clone();
            seed.timestamp_ns = start;
            seed.checkpoint = true;
            self.writer.hold(start, seed.to_avro());
        }
        // Files segment on receive time, the clock a live strategy ran on.
        // Held until the envelope is published (`flush_live`): queueing
        // it wakes the writer thread, which the live stream must not wait on.
        self.writer.hold(event.timestamp_ns, event.to_avro());
        if matches!(event.payload, Payload::Book { .. }) {
            self.last_book = Some(event);
        }
        Ok(())
    }
}
struct Recording {
    markets: HashMap<String, MarketRuntime>,
    /// Where the first segment starts; later ones are UTC-aligned.
    recording_start_ns: i64,
    segment_ns: i64,
    session: String,
    last_receive_ns: i64,
    messages: u64,
}
/// One market the recorder records, from its definition.
struct RecordedMarket {
    raw_symbol: String,
    symbol: String,
    /// The definition, as each segment's `market_definition` header holds it.
    definition_json: String,
}
impl RecordedMarket {
    fn new(definition: &MarketDefinition) -> Result<Self> {
        Ok(Self {
            raw_symbol: definition.raw_symbol.clone(),
            symbol: definition.symbol().to_owned(),
            definition_json: serde_json::to_string(definition)
                .context("failed to encode a HelloTrade market definition")?,
        })
    }
}
/// The connection settings, from the environment. Defaults are production's.
struct Settings {
    ws_url: String,
    levels: usize,
    orderbook_interval_ms: u64,
}
impl Settings {
    fn from_env() -> Result<Self> {
        let parse = |name: &str, default: u64| -> Result<u64> {
            env::var(name)
                .ok()
                .map(|value| value.parse().with_context(|| format!("invalid {name}")))
                .transpose()
                .map(|value| value.unwrap_or(default))
        };
        let levels = usize::try_from(parse("HELLOTRADE_LEVELS", 20)?)?;
        let orderbook_interval_ms = parse("HELLOTRADE_ORDERBOOK_INTERVAL_MS", 100)?;
        ensure!(
            [1, 5, 10, 20, 100].contains(&levels),
            "unsupported HELLOTRADE_LEVELS {levels}"
        );
        ensure!(
            [100, 1000, 2000].contains(&orderbook_interval_ms),
            "unsupported HELLOTRADE_ORDERBOOK_INTERVAL_MS {orderbook_interval_ms}"
        );
        Ok(Self {
            ws_url: env::var("HELLOTRADE_WS_URL")
                .unwrap_or_else(|_| HelloTradeNetwork::Mainnet.market_data_url().to_owned()),
            levels,
            orderbook_interval_ms,
        })
    }
}
/// One entry of the recorded instruments file: HelloTrade's own symbol,
/// `BTC`, under the name a strategy's HelloTrade venue block gives it
/// (`native_id`). The instrument ID comes from the naming rule in
/// `monte_venues::hellotrade::market`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedSymbol {
    native_id: String,
}
fn recorded_symbols() -> Result<Vec<String>> {
    let mut symbols = Vec::new();
    for RecordedSymbol {
        native_id: raw_symbol,
    } in load_recorded::<RecordedSymbol>()?
    {
        ensure!(
            !raw_symbol.is_empty() && raw_symbol.trim() == raw_symbol,
            "invalid HelloTrade symbol {raw_symbol:?}"
        );
        ensure!(
            !symbols.contains(&raw_symbol),
            "HelloTrade symbol {raw_symbol} is listed twice"
        );
        symbols.push(raw_symbol);
    }
    Ok(symbols)
}
/// The instrument listing a recorded session opened with, from the
/// `HELLOTRADE_INPUT_JSONL` file a run reads instead of the venue.
fn recorded_listing(input: &std::ffi::OsStr) -> Result<InstrumentListing> {
    let mut listing = InstrumentListing::default();
    for line in BufReader::new(File::open(input)?).lines() {
        let row: Value = serde_json::from_str(&line?)?;
        if listing
            .push(&row["message"])
            .map_err(|error| anyhow!(error))?
        {
            break;
        }
    }
    ensure!(
        listing.is_complete(),
        "the recorded session ends before its instrument listing does"
    );
    Ok(listing)
}
impl Recording {
    fn new(
        markets_to_record: &[RecordedMarket],
        root: PathBuf,
        segment_seconds: i64,
        offline: bool,
        recording_start_ns: i64,
    ) -> Result<Self> {
        let schema = Box::leak(Box::new(Schema::parse_str(include_str!(
            "../../schemas/hellotrade_market_event.avsc"
        ))?));
        let codec = crate::recorder_common::AvroCodecChoice::from_env()?.codec();
        let publisher = if offline {
            BestEffortNatsPublisher::disabled()
        } else {
            BestEffortNatsPublisher::from_env("hellotrade-market-data-writer")
        };
        let session = new_publisher_session_id("hellotrade");
        let mut markets = HashMap::new();
        for market in markets_to_record {
            markets.insert(
                market.raw_symbol.clone(),
                MarketRuntime::new(
                    market,
                    &root,
                    schema,
                    codec,
                    recording_start_ns,
                    segment_seconds,
                    // The instrument is the bare symbol, as for every other
                    // venue, so the subject is `md.hellotrade.<symbol>.default`,
                    // the one strategies subscribe to.
                    LiveBatcher::new(
                        publisher.clone(),
                        LiveEnvelopeHeader::new(
                            &LiveEnvelopeMeta::new("HELLOTRADE", &market.symbol, 0, &session, 0, 0)
                                .with_market_type("perp"),
                        ),
                    ),
                )?,
            );
        }
        Ok(Self {
            markets,
            recording_start_ns,
            segment_ns: segment_seconds
                .checked_mul(1_000_000_000)
                .context("segment duration overflow")?,
            session,
            last_receive_ns: 0,
            messages: 0,
        })
    }
    fn on_text(&mut self, text: &str, received_ns: i64) -> Result<()> {
        // Fast path: deserialize orderbook frames straight into borrowed slices
        // without allocating a serde_json::Value DOM tree.
        if text.contains(r#""channel":"orderbook""#)
            && let Ok(frame) = serde_json::from_str::<WsOrderbookFrame<'_>>(text)
            && frame.msg_type == "marketData"
            && frame.channel == "orderbook"
        {
            let Some(market) = self.markets.get_mut(frame.data.symbol) else {
                return Ok(());
            };
            let receive_ns = received_ns.max(self.last_receive_ns);
            self.last_receive_ns = receive_ns;
            let sequence = market.live.sequence_for(receive_ns);
            let raw_bids: Vec<(&str, &str, Option<&str>)> = frame
                .data
                .bids
                .iter()
                .map(|l| (l.price, l.quantity, l.number_of_orders))
                .collect();
            let raw_asks: Vec<(&str, &str, Option<&str>)> = frame
                .data
                .asks
                .iter()
                .map(|l| (l.price, l.quantity, l.number_of_orders))
                .collect();
            let event = market.state.parse_orderbook(
                frame.data.symbol,
                frame.data.timestamp_ms,
                &raw_bids,
                &raw_asks,
                receive_ns,
                sequence,
                &self.session,
            )?;
            let updates = match event.updates(&market.instrument) {
                Ok(updates) => flat_live_updates_from_market_data_updates(updates),
                Err(error) => {
                    eprintln!("{error:#}");
                    vec![LiveMarketDataUpdate::Status {
                        message: format!("{error:#}"),
                    }]
                }
            };
            let event_ts_ns = if event.source_timestamp_ns > 0 {
                event.source_timestamp_ns
            } else {
                event.timestamp_ns
            };
            market
                .live
                .add(event_ts_ns, event.timestamp_ns, None, updates);
            market.live.flush();
            market.archive(event, self.recording_start_ns, self.segment_ns)?;
            self.messages += 1;
            return Ok(());
        }
        self.on_message(serde_json::from_str(text)?, received_ns)
    }
    fn on_message(&mut self, message: Value, received_ns: i64) -> Result<()> {
        match message["type"].as_str() {
            Some("error") => bail!("HelloTrade subscription error: {message}"),
            Some("marketData") => {}
            _ => return Ok(()),
        }
        let Some(symbol) = message["data"]["symbol"].as_str() else {
            // The instruments subscription ends with a channel-wide boundary.
            ensure!(
                message["channel"] == "instruments",
                "market data missing symbol: {message}"
            );
            return Ok(());
        };
        let Some(market) = self.markets.get_mut(symbol) else {
            return Ok(());
        };
        let receive_ns = received_ns.max(self.last_receive_ns);
        self.last_receive_ns = receive_ns;
        // Numbered by the live envelope it joins, and recorded on its archive row.
        let sequence = market.live.sequence_for(receive_ns);
        let event = market
            .state
            .parse(&message, receive_ns, sequence, &self.session)?;
        let updates = match event.updates(&market.instrument) {
            Ok(updates) => flat_live_updates_from_market_data_updates(updates),
            Err(error) => {
                eprintln!("{error:#}");
                vec![LiveMarketDataUpdate::Status {
                    message: format!("{error:#}"),
                }]
            }
        };
        if matches!(
            event.payload,
            Payload::Trade {
                snapshot: false,
                side: None,
                ..
            }
        ) {
            eprintln!(
                "HelloTrade {symbol}: trade archived without inferred side; omitted from normalized feed"
            );
        }
        // Added even when there is nothing to normalize, as the instrument
        // and snapshot-boundary messages are: the sequence is the one the
        // archive row carries, so a consumer watching publisher_sequence for
        // lost messages has to see every number. An empty envelope parses to
        // no packet.
        //
        // Added before it is archived, so the live stream never waits on
        // the archive.
        let event_ts_ns = if event.source_timestamp_ns > 0 {
            event.source_timestamp_ns
        } else {
            event.timestamp_ns
        };
        market
            .live
            .add(event_ts_ns, event.timestamp_ns, None, updates);
        // Every message is archived, including snapshot boundaries and
        // cancellation messages.
        market.archive(event, self.recording_start_ns, self.segment_ns)?;
        self.messages += 1;
        Ok(())
    }
    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_all(&mut self.markets, |m| (&mut m.live, &mut m.writer))
    }
    fn close_expired(&mut self, now: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now)?;
        }
        Ok(())
    }
    fn close(&mut self) -> Result<()> {
        let mut first_error = None;
        for market in self.markets.values_mut() {
            if let Err(e) = market.writer.close() {
                first_error.get_or_insert(e);
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }
        Ok(())
    }
}
fn now_ns() -> i64 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .expect("current time fits i64")
}

/// When a recorded session's first message was received.
fn first_received_ns(input: &std::ffi::OsStr) -> Result<i64> {
    let line = BufReader::new(File::open(input)?)
        .lines()
        .next()
        .context("the recorded session is empty")??;
    let row: Value = serde_json::from_str(&line)?;
    Ok(row["received_ns"]
        .as_str()
        .context("fixture received_ns missing")?
        .parse()?)
}

pub async fn run_from_env() -> Result<()> {
    crate::avro_files::require_segment_spool()?;
    dotenvy::dotenv().ok();
    let settings = Settings::from_env()?;
    let raw_symbols = recorded_symbols()?;
    let input = env::var_os("HELLOTRADE_INPUT_JSONL");
    // The definitions come from the `instruments` listing: the venue's, or
    // for a recorded session, the one it opened with.
    let definitions = match &input {
        Some(input) => market::resolve(&raw_symbols, &recorded_listing(input)?),
        None => market::fetch_definitions(&settings.ws_url, &raw_symbols).await,
    }
    .map_err(|error| anyhow!(error))
    .context("failed to resolve the recorded HelloTrade symbols")?;
    let markets = definitions
        .iter()
        .map(RecordedMarket::new)
        .collect::<Result<Vec<_>>>()?;
    let root = PathBuf::from(env::var("MARKET_DATA_ROOT").unwrap_or_else(|_| "market_data".into()));
    // One writer per venue tree; a backfill uses its own staging root.
    crate::archive_lock::claim(&root.join("hellotrade"))?;
    let segment_seconds = env::var("SEGMENT_SECONDS")
        .unwrap_or_else(|_| "900".into())
        .parse::<i64>()?;
    // A recorded session starts where its first message was received.
    let recording_start_ns = match &input {
        Some(input) => first_received_ns(input)?,
        None => now_ns(),
    };
    let mut recording = Recording::new(
        &markets,
        root,
        segment_seconds,
        input.is_some(),
        recording_start_ns,
    )?;
    let result = if let Some(input) = input {
        (|| -> Result<()> {
            for line in BufReader::new(File::open(input)?).lines() {
                let row: Value = serde_json::from_str(&line?)?;
                let received = row["received_ns"]
                    .as_str()
                    .context("fixture received_ns missing")?
                    .parse()?;
                recording.on_message(row["message"].clone(), received)?;
            }
            Ok(())
        })()
    } else {
        run_live(&settings, &markets, &mut recording).await
    };
    let close_result = recording.close();
    eprintln!("HelloTrade archived {} messages", recording.messages);
    result.and(close_result)
}
async fn run_live(
    config: &Settings,
    markets: &[RecordedMarket],
    recording: &mut Recording,
) -> Result<()> {
    let (mut ws, receive_clock) = tokio::time::timeout(
        Duration::from_secs(15),
        crate::recorder_websocket::connect_websocket(&config.ws_url),
    )
    .await??;
    let symbols = markets
        .iter()
        .map(|m| m.raw_symbol.as_str())
        .collect::<Vec<_>>();
    for subscription in [
        json!({"type":"subscribe","channel":"instruments"}),
        json!({"type":"subscribe","channel":"orderbook","symbols":symbols,"levels":config.levels,"orderbookInterval":config.orderbook_interval_ms}),
        json!({"type":"subscribe","channel":"trades","symbols":symbols,"limit":1}),
    ] {
        ws.send(Message::Text(subscription.to_string().into()))
            .await?;
    }
    eprintln!(
        "HelloTrade connected: {} markets, {} levels, {} ms snapshots",
        symbols.len(),
        config.levels,
        config.orderbook_interval_ms
    );
    let run_seconds = env::var("RUN_SECONDS")
        .ok()
        .map(|s| s.parse::<u64>())
        .transpose()?;
    let stop = Instant::now() + Duration::from_secs(run_seconds.unwrap_or(86400));
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    let mut last_message = Instant::now();
    let mut last_report = Instant::now();
    let mut last_count = 0;
    let mut shutdown = crate::recorder_common::ShutdownSignal::new()?;
    loop {
        tokio::select! {
            _=shutdown.recv()=>break,
            _=tokio::time::sleep_until(stop)=>break,
            _=tick.tick()=>{
                ensure!(last_message.elapsed()<Duration::from_secs(45),"HelloTrade connection idle for 45 seconds; reconnect required");
                ws.send(Message::Ping(Vec::new().into())).await?;
                recording.close_expired(now_ns())?;
                if last_report.elapsed()>=Duration::from_secs(60) {
                    // A socket can pong while the market-data subscription is stuck.
                    ensure!(recording.messages>last_count,"HelloTrade feed has produced no data in 60 seconds");
                    eprintln!("HelloTrade healthy: {} archived messages",recording.messages);
                    last_count=recording.messages;last_report=Instant::now();
                }
            },
            frame=ws.next()=>{
                // Take every frame that is ready before publishing, so the
                // frames of one socket read go out as one envelope per market.
                let mut ready=ReadyFrames::new();
                // Stamped before the parse, so receive-to-publish counts it.
                let mut next=(frame,receive_clock.last_read_ns());
                loop {
                    let (frame,received_ns)=next;
                    let frame=frame.context("HelloTrade websocket closed")??;
                    last_message=Instant::now();
                    match frame {
                        Message::Text(text)=>recording.on_text(&text,received_ns)?,
                        Message::Ping(payload)=>ws.send(Message::Pong(payload)).await?,
                        Message::Close(_)=>bail!("HelloTrade websocket closed; reconnect required"),
                        _=>{},
                    }
                    let Some(ready_frame)=ready.next(&mut ws,&receive_clock) else { break };
                    next=(ready_frame.message,ready_frame.received_ns);
                }
            }
        }
        // Publish what the frames and timers just handled gathered.
        recording.flush_live()?;
    }
    recording.flush_live()?;
    Ok(())
}

#[derive(serde::Deserialize)]
struct WsOrderbookFrame<'a> {
    #[serde(rename = "type", borrow)]
    msg_type: &'a str,
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow)]
    data: WsOrderbookData<'a>,
}

#[derive(serde::Deserialize)]
struct WsOrderbookData<'a> {
    #[serde(borrow)]
    symbol: &'a str,
    #[serde(rename = "timeStamp")]
    timestamp_ms: i64,
    #[serde(borrow)]
    bids: Vec<WsOrderbookLevel<'a>>,
    #[serde(borrow)]
    asks: Vec<WsOrderbookLevel<'a>>,
}

#[derive(serde::Deserialize)]
struct WsOrderbookLevel<'a> {
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    quantity: &'a str,
    #[serde(rename = "numberOfOrders", default, borrow)]
    number_of_orders: Option<&'a str>,
}
