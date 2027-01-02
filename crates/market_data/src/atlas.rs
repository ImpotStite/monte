//! The ATLAS recorder: each recorded market's real-time `bbo` (depth 1)
//! arbitrated over 50 ms-conflated `order_book` (a snapshot on subscribe, then
//! absolute level changes, up to 500 levels/side) via [`MergedBook`], plus
//! `trades` from `/market/ws`, archived per market and published live.
//!
//! The venue numbers each subscription's frames (`seq`, from 1) and each
//! `order_book` message (`updateId`, increasing, not contiguous; a delta names
//! the one before it, `prevUpdateId`). A frame `seq` that skips, repeats or
//! steps back, or a delta whose `prevUpdateId` is past the book's `updateId`,
//! means frames were lost: the recorder drops that subscription's frames,
//! invalidates that depth in `MergedBook` (keeping the surviving book depth
//! live or emitting an empty `Snapshot` unseed marker if neither remains
//! synced), and unsubscribes and subscribes again. A delta at or before the
//! book's `updateId` is stale and skipped. A trades snapshot (the last 50
//! trades, sent on subscribe) is history, not new trades, and is not recorded.
//!
//! The recorder exits with an error when the socket ends or the venue closes
//! a subscription (`stream.closed`), so the service manager restarts it.

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::merged_book::{DepthSpec, MergedBook, MergedUpdate};
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, WsLevel, WsStr, env_var_any, market_data_root_env,
    now_timestamp_ns, optional_long_value, parse_buy_sell_side, parse_non_negative_decimal_f64,
    parse_positive_decimal_f64, parse_segment_duration_env, raw_field, raw_str, rest_client,
    run_seconds_env, timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::Side;
use monte_venues::atlas::{self, MarketDefinition, MarketKind};
use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
#[cfg(test)]
use serde_json::Value as JsonValue;
use serde_json::{json, value::RawValue};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "ATLAS";
const DATA_DIR_NAME: &str = "atlas";
const BBO_DEPTH: u16 = 1;
const ORDER_BOOK_DEPTH: u16 = 500;
const DEPTH_SPECS: &[DepthSpec] = &[
    DepthSpec {
        depth: BBO_DEPTH,
        incremental: false,
    },
    DepthSpec {
        depth: ORDER_BOOK_DEPTH,
        incremental: true,
    },
];

/// Parse `<core_seq>` from an ATLAS `tradeId` (`"core:<seq>:<idx>"`), which
/// shares `order_book`'s monotonic `updateId` sequence space.
pub(crate) fn parse_trade_core_seq(trade_id: &str) -> Option<u64> {
    let rest = trade_id.strip_prefix("core:")?;
    let (seq, _) = rest.split_once(':')?;
    seq.parse().ok()
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();
    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/atlas_market_event.avsc"))
            .context("failed to parse ATLAS Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

/// One subscribed stream of one market.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Stream {
    OrderBook,
    Trades,
    Bbo,
}

impl Stream {
    fn name(self) -> &'static str {
        match self {
            Self::OrderBook => "order_book",
            Self::Trades => "trades",
            Self::Bbo => "bbo",
        }
    }
}

/// A subscription the venue answered.
struct Subscription {
    market_id: u64,
    stream: Stream,
    /// The last frame `seq`.
    seq: Option<u64>,
}

struct App {
    ws_url: String,
    run_seconds: Option<Duration>,
    markets: HashMap<u64, MarketRuntime>,
    /// Requests sent and not answered: subscribes by id, to what they name.
    pending: HashMap<u64, (u64, Stream)>,
    subscriptions: HashMap<String, Subscription>,
    /// Subscriptions this recorder intentionally dropped after a gap, so a
    /// matching `stream.closed` notification does not exit the recorder.
    unsubscribed: HashSet<String>,
    next_id: u64,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("atlas-market-data-writer");
        let session_id = new_publisher_session_id("atlas");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.market_id,
                    MarketRuntime {
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::for_market(
                                "ATLAS",
                                &market.symbol,
                                Some(market.kind.as_str()),
                                &session_id,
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
                        config: market.clone(),
                        book: MergedBook::new(DEPTH_SPECS),
                        book_update_id: None,
                        last_book_ts_ns: None,
                        last_book_merge_seq: None,
                        last_bbo_ts_ms: None,
                        last_bbo_ts_ns: None,
                        bbo_sub_ms: 0,
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        ensure!(!markets.is_empty(), "the ATLAS recorder has no markets");
        Ok(Self {
            ws_url: config.ws_url,
            run_seconds: config.run_seconds,
            markets,
            pending: HashMap::new(),
            subscriptions: HashMap::new(),
            unsubscribed: HashSet::new(),
            next_id: 1,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush = self.flush_live();
        let close = self.close_writers();
        result.and(flush).and(close)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let url = format!("{}/market/ws", self.ws_url.trim_end_matches('/'));
        let (mut ws, receive_clock) = connect_websocket(url.as_str())
            .await
            .with_context(|| format!("failed to connect {url}"))?;
        let market_ids: Vec<u64> = self.markets.keys().copied().collect();
        for market_id in market_ids {
            for stream in [Stream::OrderBook, Stream::Trades, Stream::Bbo] {
                self.subscribe(&mut ws, market_id, stream).await?;
            }
        }
        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut heartbeat = skip_interval(Duration::from_secs(20));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!("ATLAS websocket silent for {}s", DEFAULT_SILENCE_LIMIT.as_secs());
                    }
                    for market in self.markets.values_mut() {
                        market.writer.close_expired(now_timestamp_ns()?)?;
                    }
                }
                _ = shutdown.recv() => break,
                _ = async {
                    match stop_at {
                        Some(stop_at) => sleep_until(stop_at).await,
                        None => std::future::pending::<()>().await,
                    }
                } => break,
                _ = heartbeat.tick() => {
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .context("failed to send ATLAS ping")?;
                }
                message = ws.next() => {
                    last_message = Instant::now();
                    // Every frame ready now goes out as one envelope per market.
                    let mut resubscribe = Vec::new();
                    drain_ready_frames(
                        &mut ws,
                        &receive_clock,
                        message,
                        "ATLAS",
                        |text, received_ns| {
                            if let Some(lost) = self.handle_text(text, received_ns)? {
                                resubscribe.push(lost);
                            }
                            Ok(())
                        },
                    )
                    .await?;
                    for (subscription_id, market_id, stream) in resubscribe {
                        self.resubscribe(&mut ws, &subscription_id, market_id, stream).await?;
                    }
                }
            }
            self.flush_live()?;
        }
        Ok(())
    }

    async fn subscribe<S>(&mut self, ws: &mut S, market_id: u64, stream: Stream) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let id = self.next_id;
        self.next_id += 1;
        let mut params = json!({"stream": stream.name(), "marketId": market_id});
        if stream == Stream::OrderBook {
            // Request unbatched deltas; ATLAS currently still serves 50 ms
            // conflations for `"0ms"`, so `bbo` is arbitrated on top.
            params["interval"] = json!("0ms");
        }
        let request = json!({"jsonrpc": "2.0", "id": id, "method": "atlas.subscribe",
                             "params": params});
        ws.send(Message::Text(request.to_string().into()))
            .await
            .with_context(|| format!("failed to subscribe ATLAS {} {market_id}", stream.name()))?;
        self.pending.insert(id, (market_id, stream));
        Ok(())
    }

    /// Drop `subscription_id`, whose frames were lost, and subscribe again:
    /// the venue starts the new one from a snapshot.
    async fn resubscribe<S>(
        &mut self,
        ws: &mut S,
        subscription_id: &str,
        market_id: u64,
        stream: Stream,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let id = self.next_id;
        self.next_id += 1;
        let request = json!({"jsonrpc": "2.0", "id": id, "method": "atlas.unsubscribe",
                             "params": {"subscriptionId": subscription_id}});
        ws.send(Message::Text(request.to_string().into()))
            .await
            .context("failed to unsubscribe ATLAS")?;
        self.subscribe(ws, market_id, stream).await
    }

    /// One text frame. Returns a subscription that lost frames.
    fn handle_text(
        &mut self,
        text: &str,
        received_ns: i64,
    ) -> Result<Option<(String, u64, Stream)>> {
        // Fast path: ATLAS stream notifications lead with
        // `{"jsonrpc":"2.0","method":"stream.<name>",...}`. Routing by prefix
        // parses the frame in a single pass with borrowed strings and avoids
        // allocating a `serde_json::Value` DOM tree. Frames with whitespace,
        // reordered keys, RPC answers, or `stream.closed` fall through to
        // `WsRoute`.
        if let Some(rest) = text.strip_prefix(r#"{"jsonrpc":"2.0","method":"stream."#) {
            if rest.starts_with("order_book\"") {
                if let Ok(message) = serde_json::from_str::<WsBookNotification<'_>>(text) {
                    return self.on_book_params(message.params, received_ns);
                }
            } else if rest.starts_with("bbo\"") {
                if let Ok(message) = serde_json::from_str::<WsBboNotification<'_>>(text) {
                    return self.on_bbo_params(message.params, received_ns);
                }
            } else if rest.starts_with("trades\"")
                && let Ok(message) = serde_json::from_str::<WsTradesNotification<'_>>(text)
            {
                return self.on_trades_params(message.params, received_ns);
            }
        }
        let route: WsRoute<'_> =
            serde_json::from_str(text).with_context(|| format!("bad ATLAS message {text}"))?;
        if let Some(id) = route.id {
            return self
                .on_answer(id, route.result, route.error, text)
                .map(|()| None);
        }
        match route.method.as_deref() {
            Some("stream.order_book") => {
                let raw = route
                    .params
                    .ok_or_else(|| anyhow!("ATLAS order_book frame without params: {text}"))?;
                let params: WsBookParams<'_> = serde_json::from_str(raw.get())
                    .with_context(|| format!("bad ATLAS order_book params: {text}"))?;
                self.on_book_params(params, received_ns)
            }
            Some("stream.bbo") => {
                let raw = route
                    .params
                    .ok_or_else(|| anyhow!("ATLAS bbo frame without params: {text}"))?;
                let params: WsBboParams<'_> = serde_json::from_str(raw.get())
                    .with_context(|| format!("bad ATLAS bbo params: {text}"))?;
                self.on_bbo_params(params, received_ns)
            }
            Some("stream.trades") => {
                let raw = route
                    .params
                    .ok_or_else(|| anyhow!("ATLAS trades frame without params: {text}"))?;
                let params: WsTradesParams<'_> = serde_json::from_str(raw.get())
                    .with_context(|| format!("bad ATLAS trades params: {text}"))?;
                self.on_trades_params(params, received_ns)
            }
            Some("stream.closed") => {
                if let Some(raw) = route.params
                    && let Ok(closed) = serde_json::from_str::<WsClosedParams<'_>>(raw.get())
                    && let Some(sub_id) = closed.subscription_id.as_deref()
                    && self.unsubscribed.remove(sub_id)
                {
                    return Ok(None);
                }
                let params = route.params.map_or("null", RawValue::get);
                bail!("ATLAS closed a subscription: {params}")
            }
            _ => Ok(None),
        }
    }

    fn on_answer(
        &mut self,
        id: u64,
        result: Option<&RawValue>,
        error: Option<&RawValue>,
        raw_message: &str,
    ) -> Result<()> {
        let Some((market_id, stream)) = self.pending.remove(&id) else {
            // An unsubscribe's answer.
            return Ok(());
        };
        if let Some(error) = error.filter(|raw| raw.get() != "null") {
            bail!(
                "ATLAS refused the {} subscription of {market_id}: {}",
                stream.name(),
                error.get()
            );
        }
        let subscription_id = result
            .and_then(|raw| serde_json::from_str::<WsSubscribeResult<'_>>(raw.get()).ok())
            .and_then(|res| res.subscription_id)
            .ok_or_else(|| anyhow!("ATLAS subscription answered {raw_message}"))?;
        self.subscriptions.insert(
            subscription_id.0.into_owned(),
            Subscription {
                market_id,
                stream,
                seq: None,
            },
        );
        Ok(())
    }

    /// Forget a subscription that lost frames, and the book it fed. `seqs` are
    /// the `seq` expected and the one that came, if those showed the loss.
    fn drop_lost(
        &mut self,
        subscription_id: &str,
        market_id: u64,
        stream: Stream,
        received_ns: i64,
        seqs: Option<(u64, u64)>,
    ) -> Result<(String, u64, Stream)> {
        self.subscriptions.remove(subscription_id);
        let owned = subscription_id.to_owned();
        self.unsubscribed.insert(owned.clone());
        if let Some(market) = self.markets.get_mut(&market_id) {
            if stream == Stream::Trades {
                eprintln!("ATLAS trades {market_id} lost frames; resubscribing");
            } else {
                crate::events::BookGap {
                    venue: "atlas",
                    category: Some(market.config.kind.as_str()),
                    symbol: Some(&market.config.symbol),
                    channel: Some(stream.name()),
                    expected: seqs.map(|(expected, _)| expected as i64),
                    got: seqs.map(|(_, got)| got as i64),
                    ..Default::default()
                }
                .log();
            }
            match stream {
                Stream::OrderBook => {
                    market.book_update_id = None;
                    market.last_book_ts_ns = None;
                    market.last_book_merge_seq = None;
                    market.invalidate_depth(ORDER_BOOK_DEPTH, received_ns)?;
                }
                Stream::Bbo => {
                    market.last_bbo_ts_ms = None;
                    market.last_bbo_ts_ns = None;
                    market.bbo_sub_ms = 0;
                    market.invalidate_depth(BBO_DEPTH, received_ns)?;
                }
                Stream::Trades => {}
            }
        }
        Ok((owned, market_id, stream))
    }

    /// Check subscription existence and monotonic `seq`.
    fn check_subscription_seq(
        &mut self,
        subscription_id: &str,
        seq: Option<u64>,
        received_ns: i64,
    ) -> Result<SeqCheck> {
        let Some(subscription) = self.subscriptions.get(subscription_id) else {
            return Ok(SeqCheck::Unknown);
        };
        let market_id = subscription.market_id;
        let stream = subscription.stream;
        let expected_seq = subscription.seq.map_or(1, |last| last + 1);
        let seq = seq.context("ATLAS frame without seq")?;
        if seq != expected_seq {
            return Ok(SeqCheck::Lost(self.drop_lost(
                subscription_id,
                market_id,
                stream,
                received_ns,
                Some((expected_seq, seq)),
            )?));
        }
        if let Some(subscription) = self.subscriptions.get_mut(subscription_id) {
            subscription.seq = Some(seq);
        }
        Ok(SeqCheck::Ready {
            market_id,
            stream,
            seq,
        })
    }

    fn on_book_params(
        &mut self,
        params: WsBookParams<'_>,
        received_ns: i64,
    ) -> Result<Option<(String, u64, Stream)>> {
        let subscription_id = params.subscription_id.as_deref().unwrap_or_default();
        let (market_id, stream, seq) =
            match self.check_subscription_seq(subscription_id, params.seq, received_ns)? {
                SeqCheck::Ready {
                    market_id,
                    stream,
                    seq,
                } => (market_id, stream, seq),
                SeqCheck::Unknown => return Ok(None),
                SeqCheck::Lost(lost) => return Ok(Some(lost)),
            };
        ensure!(
            stream == Stream::OrderBook,
            "ATLAS order_book frame arrived for {} subscription {subscription_id:?}",
            stream.name()
        );
        let Some(market) = self.markets.get_mut(&market_id) else {
            return Ok(None);
        };
        if market.on_book(
            params.data,
            params.snapshot.unwrap_or(false),
            seq,
            received_ns,
        )? {
            Ok(None)
        } else {
            Ok(Some(self.drop_lost(
                subscription_id,
                market_id,
                stream,
                received_ns,
                None,
            )?))
        }
    }

    fn on_bbo_params(
        &mut self,
        params: WsBboParams<'_>,
        received_ns: i64,
    ) -> Result<Option<(String, u64, Stream)>> {
        let subscription_id = params.subscription_id.as_deref().unwrap_or_default();
        let (market_id, stream, seq) =
            match self.check_subscription_seq(subscription_id, params.seq, received_ns)? {
                SeqCheck::Ready {
                    market_id,
                    stream,
                    seq,
                } => (market_id, stream, seq),
                SeqCheck::Unknown => return Ok(None),
                SeqCheck::Lost(lost) => return Ok(Some(lost)),
            };
        ensure!(
            stream == Stream::Bbo,
            "ATLAS bbo frame arrived for {} subscription {subscription_id:?}",
            stream.name()
        );
        let Some(market) = self.markets.get_mut(&market_id) else {
            return Ok(None);
        };
        market.on_bbo(params.data, seq, received_ns)?;
        Ok(None)
    }

    fn on_trades_params(
        &mut self,
        params: WsTradesParams<'_>,
        received_ns: i64,
    ) -> Result<Option<(String, u64, Stream)>> {
        let subscription_id = params.subscription_id.as_deref().unwrap_or_default();
        let (market_id, stream, seq) =
            match self.check_subscription_seq(subscription_id, params.seq, received_ns)? {
                SeqCheck::Ready {
                    market_id,
                    stream,
                    seq,
                } => (market_id, stream, seq),
                SeqCheck::Unknown => return Ok(None),
                SeqCheck::Lost(lost) => return Ok(Some(lost)),
            };
        ensure!(
            stream == Stream::Trades,
            "ATLAS trades frame arrived for {} subscription {subscription_id:?}",
            stream.name()
        );
        let Some(market) = self.markets.get_mut(&market_id) else {
            return Ok(None);
        };
        if !params.snapshot.unwrap_or(false)
            && let Some(trades) = params.data
        {
            for trade in trades {
                market.on_trade(trade, seq, received_ns)?;
            }
        }
        Ok(None)
    }

    /// Publish every market's gathered envelope, then queue the archive rows
    /// held for it.
    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_all(&mut self.markets, |m| (&mut m.live, &mut m.writer))
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets.values_mut().map(|m| &mut m.writer))
    }
}

enum SeqCheck {
    Ready {
        market_id: u64,
        stream: Stream,
        seq: u64,
    },
    Unknown,
    Lost((String, u64, Stream)),
}

#[derive(Deserialize)]
struct WsRoute<'a> {
    #[serde(default)]
    id: Option<u64>,
    #[serde(default, borrow)]
    method: Option<WsStr<'a>>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    params: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    result: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsSubscribeResult<'a> {
    #[serde(rename = "subscriptionId", default, borrow)]
    subscription_id: Option<WsStr<'a>>,
}

#[derive(Deserialize)]
struct WsClosedParams<'a> {
    #[serde(rename = "subscriptionId", default, borrow)]
    subscription_id: Option<WsStr<'a>>,
}

#[derive(Deserialize)]
struct WsBookNotification<'a> {
    #[serde(borrow)]
    params: WsBookParams<'a>,
}

#[derive(Deserialize)]
struct WsBookParams<'a> {
    #[serde(rename = "subscriptionId", default, borrow)]
    subscription_id: Option<WsStr<'a>>,
    #[serde(default, deserialize_with = "deserialize_opt_u64_or_str")]
    seq: Option<u64>,
    #[serde(default)]
    snapshot: Option<bool>,
    #[serde(borrow)]
    data: WsBookData<'a>,
}

#[derive(Deserialize)]
struct WsBookData<'a> {
    #[serde(
        rename = "updateId",
        default,
        deserialize_with = "deserialize_opt_u64_or_str"
    )]
    update_id: Option<u64>,
    #[serde(
        rename = "prevUpdateId",
        default,
        deserialize_with = "deserialize_opt_u64_or_str"
    )]
    prev_update_id: Option<u64>,
    #[serde(default)]
    timestamp: Option<WsTimestampMs>,
    #[serde(default, borrow)]
    bids: Option<Vec<WsLevel<'a>>>,
    #[serde(default, borrow)]
    asks: Option<Vec<WsLevel<'a>>>,
}

#[derive(Deserialize)]
struct WsBboNotification<'a> {
    #[serde(borrow)]
    params: WsBboParams<'a>,
}

#[derive(Deserialize)]
struct WsBboParams<'a> {
    #[serde(rename = "subscriptionId", default, borrow)]
    subscription_id: Option<WsStr<'a>>,
    #[serde(default, deserialize_with = "deserialize_opt_u64_or_str")]
    seq: Option<u64>,
    #[serde(borrow)]
    data: WsBboData<'a>,
}

#[derive(Deserialize)]
struct WsBboData<'a> {
    #[serde(default, borrow)]
    b: Option<WsStr<'a>>,
    #[serde(rename = "B", default, borrow)]
    bid_size: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    a: Option<WsStr<'a>>,
    #[serde(rename = "A", default, borrow)]
    ask_size: Option<WsStr<'a>>,
    #[serde(rename = "T", default)]
    timestamp: Option<WsTimestampMs>,
}

#[derive(Deserialize)]
struct WsTradesNotification<'a> {
    #[serde(borrow)]
    params: WsTradesParams<'a>,
}

#[derive(Deserialize)]
struct WsTradesParams<'a> {
    #[serde(rename = "subscriptionId", default, borrow)]
    subscription_id: Option<WsStr<'a>>,
    #[serde(default, deserialize_with = "deserialize_opt_u64_or_str")]
    seq: Option<u64>,
    #[serde(default)]
    snapshot: Option<bool>,
    #[serde(default, borrow)]
    data: Option<Vec<WsTrade<'a>>>,
}

#[derive(Deserialize)]
struct WsTrade<'a> {
    #[serde(default, borrow)]
    side: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    price: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    size: Option<WsStr<'a>>,
    #[serde(default)]
    timestamp: Option<WsTimestampMs>,
    #[serde(rename = "tradeId", default, borrow, deserialize_with = "raw_field")]
    trade_id: Option<&'a RawValue>,
    #[serde(default)]
    liquidation: Option<bool>,
}

/// Deserialize an optional JSON unsigned integer or decimal string into `Option<u64>`.
fn deserialize_opt_u64_or_str<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error> {
    struct OptU64Visitor;

    impl<'de> Visitor<'de> for OptU64Visitor {
        type Value = Option<u64>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a u64, decimal string, or null")
        }

        fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(value))
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<Self::Value, E> {
            Ok(u64::try_from(value).ok())
        }

        fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Self::Value, E> {
            Ok(value.parse().ok())
        }
    }

    deserializer.deserialize_any(OptU64Visitor)
}

/// A millisecond timestamp carried as a JSON integer or decimal string.
struct WsTimestampMs(i64);

impl<'de> Deserialize<'de> for WsTimestampMs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct TimestampVisitor;

        impl<'de> Visitor<'de> for TimestampVisitor {
            type Value = WsTimestampMs;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a millisecond timestamp integer or decimal string")
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<Self::Value, E> {
                Ok(WsTimestampMs(value))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<Self::Value, E> {
                i64::try_from(value)
                    .map(WsTimestampMs)
                    .map_err(|_| de::Error::custom(format!("bad ATLAS timestamp {value}")))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Self::Value, E> {
                value
                    .parse::<i64>()
                    .map(WsTimestampMs)
                    .map_err(|_| de::Error::custom(format!("bad ATLAS timestamp {value:?}")))
            }
        }

        deserializer.deserialize_any(TimestampVisitor)
    }
}

/// A timestamp in milliseconds: absent/null falls back to `received_ns`,
/// integer or decimal string converts to nanoseconds. Returns `(ts_ns, ts_ms)`.
fn parse_timestamp_ns_and_ms(value: Option<WsTimestampMs>, received_ns: i64) -> Result<(i64, i64)> {
    match value {
        None => Ok((received_ns, received_ns / 1_000_000)),
        Some(WsTimestampMs(ms)) => Ok((timestamp_ms_to_ns(VENUE, ms)?, ms)),
    }
}

/// A timestamp in milliseconds: absent/null falls back to `received_ns`,
/// integer or decimal string converts to nanoseconds.
fn parse_timestamp_ns(value: Option<WsTimestampMs>, received_ns: i64) -> Result<i64> {
    parse_timestamp_ns_and_ms(value, received_ns).map(|(ns, _)| ns)
}

fn parse_level(level: WsLevel<'_>) -> Result<Level> {
    let price = level.price.as_deref().unwrap_or_default();
    let size = level.size.as_deref().unwrap_or_default();
    Ok(Level {
        price: parse_positive_decimal_f64(VENUE, price, "book price")?,
        size: parse_non_negative_decimal_f64(VENUE, size, "book size")?,
    })
}

fn parse_bbo_side(price: Option<&str>, size: Option<&str>) -> Result<Vec<Level>> {
    let (Some(price), Some(size)) = (price, size) else {
        return Ok(Vec::new());
    };
    if price.is_empty() || size.is_empty() {
        return Ok(Vec::new());
    }
    let size = parse_non_negative_decimal_f64(VENUE, size, "bbo size")?;
    if size == 0.0 {
        return Ok(Vec::new());
    }
    let price = parse_positive_decimal_f64(VENUE, price, "bbo price")?;
    Ok(vec![Level { price, size }])
}

fn order_book_merge_seq(ts_ms: i64) -> i64 {
    (ts_ms << 16) | 0xFFFF
}

struct MarketRuntime {
    config: MarketConfig,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    /// Multi-depth arbitrator: real-time `bbo` (depth 1) over 50 ms
    /// `order_book` (depth 500), ordered by venue millisecond timestamp.
    book: MergedBook,
    /// The `order_book` stream's last `updateId`, once a snapshot set it.
    book_update_id: Option<u64>,
    /// Last venue timestamp (ns) seen on `order_book`.
    last_book_ts_ns: Option<i64>,
    /// Monotonic floor for `order_book` `MergedBook` sequence so a venue clock
    /// step backward cannot let an older `bbo` reclaim ownership.
    last_book_merge_seq: Option<i64>,
    /// Last millisecond timestamp accepted from `bbo`, paired with a sub-ms
    /// tie-breaker so multiple real-time `bbo` updates within one millisecond
    /// are all applied rather than dropped as stale.
    last_bbo_ts_ms: Option<i64>,
    /// Last venue timestamp (ns) accepted from `bbo`.
    last_bbo_ts_ns: Option<i64>,
    bbo_sub_ms: u16,
}

impl MarketRuntime {
    fn next_bbo_merge_seq(&mut self, ts_ms: i64) -> i64 {
        match self.last_bbo_ts_ms {
            Some(prev) if ts_ms == prev => {
                self.bbo_sub_ms = self.bbo_sub_ms.saturating_add(1).min(0xFFFE);
                (ts_ms << 16) | i64::from(self.bbo_sub_ms)
            }
            Some(prev) if ts_ms < prev => ts_ms << 16,
            _ => {
                self.last_bbo_ts_ms = Some(ts_ms);
                self.bbo_sub_ms = 0;
                ts_ms << 16
            }
        }
    }

    fn emit_merged_update(
        &mut self,
        update: MergedUpdate,
        timestamp_ns: i64,
        received_ns: i64,
        source_sequence: Option<i64>,
        prev_update_id: Option<i64>,
        stream_seq: Option<i64>,
    ) {
        let payload = match update {
            MergedUpdate::Snapshot { bids, asks } => AtlasPayload::Snapshot { bids, asks },
            MergedUpdate::Changes(changes) if changes.is_empty() => return,
            MergedUpdate::Changes(changes) => AtlasPayload::L2Update { changes },
        };
        self.append(AtlasEvent {
            timestamp_ns,
            received_timestamp_ns: received_ns,
            kind: self.config.kind,
            symbol: Arc::clone(&self.config.symbol),
            market_id: self.config.market_id,
            source_sequence,
            prev_update_id,
            stream_seq,
            payload,
        });
    }

    fn invalidate_depth(&mut self, depth: u16, received_ns: i64) -> Result<()> {
        if !self.book.is_depth_synced(depth) {
            return Ok(());
        }
        let update = self.book.invalidate_depth(depth)?;
        let (timestamp_ns, source_sequence) = match &update {
            // Empty unseed snapshot carries no venue timestamp or sequence.
            MergedUpdate::Snapshot { .. } => (received_ns, None),
            // Surviving depth remains synced: stamp with its venue timestamp
            // (and `book_update_id` if `order_book` survived) rather than
            // local `received_ns`, which would poison venue-time trade gating.
            MergedUpdate::Changes(_) => {
                if self.book.is_depth_synced(ORDER_BOOK_DEPTH) {
                    (
                        self.last_book_ts_ns.unwrap_or(received_ns),
                        self.book_update_id.and_then(|id| i64::try_from(id).ok()),
                    )
                } else {
                    (self.last_bbo_ts_ns.unwrap_or(received_ns), None)
                }
            }
        };
        self.emit_merged_update(
            update,
            timestamp_ns,
            received_ns,
            source_sequence,
            None,
            None,
        );
        Ok(())
    }

    /// One `order_book` frame. `false` when the book lost messages.
    fn on_book(
        &mut self,
        data: WsBookData<'_>,
        snapshot: bool,
        seq: u64,
        received_ns: i64,
    ) -> Result<bool> {
        let update_id = data.update_id.context("ATLAS book without updateId")?;
        let prev_update_id = data.prev_update_id;
        let (timestamp_ns, ts_ms) = parse_timestamp_ns_and_ms(data.timestamp, received_ns)?;
        let raw_merge_seq = order_book_merge_seq(ts_ms);
        let merge_seq = if snapshot {
            raw_merge_seq
        } else {
            self.last_book_merge_seq
                .map_or(raw_merge_seq, |prev| prev.max(raw_merge_seq))
        };
        let merged = if snapshot {
            let raw_bids = data
                .bids
                .ok_or_else(|| anyhow!("ATLAS order_book bids is not an array"))?;
            let raw_asks = data
                .asks
                .ok_or_else(|| anyhow!("ATLAS order_book asks is not an array"))?;
            let mut bids = Vec::with_capacity(raw_bids.len());
            for level in raw_bids {
                bids.push(parse_level(level)?);
            }
            let mut asks = Vec::with_capacity(raw_asks.len());
            for level in raw_asks {
                asks.push(parse_level(level)?);
            }
            self.book
                .apply_incremental_snapshot(ORDER_BOOK_DEPTH, merge_seq, &bids, &asks)?
        } else {
            let Some(book) = self.book_update_id else {
                // No snapshot yet: nothing to apply the change to.
                return Ok(false);
            };
            if update_id <= book {
                return Ok(true);
            }
            let Some(prev) = prev_update_id else {
                return Ok(false);
            };
            if prev > book {
                return Ok(false);
            }
            let raw_bids = data.bids.unwrap_or_default();
            let raw_asks = data.asks.unwrap_or_default();
            let mut changes = Vec::with_capacity(raw_bids.len() + raw_asks.len());
            for level in raw_bids {
                let level = parse_level(level)?;
                changes.push(LevelChange {
                    side: Side::Buy,
                    price: level.price,
                    size: level.size,
                });
            }
            for level in raw_asks {
                let level = parse_level(level)?;
                changes.push(LevelChange {
                    side: Side::Sell,
                    price: level.price,
                    size: level.size,
                });
            }
            self.book
                .apply_incremental_delta(ORDER_BOOK_DEPTH, merge_seq, &changes)?
        };
        self.book_update_id = Some(update_id);
        self.last_book_ts_ns = Some(timestamp_ns);
        self.last_book_merge_seq = Some(merge_seq);
        // If `order_book` snapshots while a fresher `bbo` is already synced,
        // `MergedBook` retains `bbo`'s fresher top-of-book; stamp the merged
        // snapshot with the fresher venue timestamp so downstream trade gating
        // does not step `last_book_venue_timestamp_ns` backward.
        let emit_ts_ns = match (&merged, self.last_bbo_ts_ns) {
            (MergedUpdate::Snapshot { .. }, Some(bbo_ts))
                if self.book.is_depth_synced(BBO_DEPTH) =>
            {
                timestamp_ns.max(bbo_ts)
            }
            _ => timestamp_ns,
        };
        self.emit_merged_update(
            merged,
            emit_ts_ns,
            received_ns,
            i64::try_from(update_id).ok(),
            prev_update_id.and_then(|id| i64::try_from(id).ok()),
            i64::try_from(seq).ok(),
        );
        Ok(true)
    }

    fn on_bbo(&mut self, data: WsBboData<'_>, seq: u64, received_ns: i64) -> Result<()> {
        // Never mix local `received_ns` into the venue-ms `merge_seq` space.
        let Some(ts_ms) = data
            .timestamp
            .map(|WsTimestampMs(ms)| ms)
            .or(self.last_bbo_ts_ms)
        else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, ts_ms)?;
        let bids = parse_bbo_side(data.b.as_deref(), data.bid_size.as_deref())?;
        let asks = parse_bbo_side(data.a.as_deref(), data.ask_size.as_deref())?;
        let merge_seq = self.next_bbo_merge_seq(ts_ms);
        let applied = self
            .book
            .apply_fast_snapshot(BBO_DEPTH, merge_seq, &bids, &asks)?;
        if applied.accepted {
            self.last_bbo_ts_ns = Some(
                self.last_bbo_ts_ns
                    .map_or(timestamp_ns, |prev| prev.max(timestamp_ns)),
            );
            self.emit_merged_update(
                applied.update,
                timestamp_ns,
                received_ns,
                None,
                None,
                i64::try_from(seq).ok(),
            );
        }
        Ok(())
    }

    fn on_trade(&mut self, trade: WsTrade<'_>, seq: u64, received_ns: i64) -> Result<()> {
        let side_raw = trade.side.as_deref().unwrap_or_default();
        let side = parse_buy_sell_side(VENUE, side_raw)?;
        let timestamp_ns = parse_timestamp_ns(trade.timestamp, received_ns)?;
        let trade_id = match trade.trade_id {
            Some(raw) => raw_str(raw)
                .map(std::borrow::Cow::into_owned)
                .unwrap_or_else(|| raw.get().to_owned()),
            None => "null".to_owned(),
        };
        let source_sequence =
            parse_trade_core_seq(&trade_id).and_then(|core_seq| i64::try_from(core_seq).ok());
        self.append(AtlasEvent {
            timestamp_ns,
            received_timestamp_ns: received_ns,
            kind: self.config.kind,
            symbol: Arc::clone(&self.config.symbol),
            market_id: self.config.market_id,
            source_sequence,
            prev_update_id: None,
            stream_seq: i64::try_from(seq).ok(),
            payload: AtlasPayload::Trade {
                side,
                price: parse_positive_decimal_f64(
                    VENUE,
                    trade.price.as_deref().unwrap_or_default(),
                    "trade price",
                )?,
                size: parse_non_negative_decimal_f64(
                    VENUE,
                    trade.size.as_deref().unwrap_or_default(),
                    "trade size",
                )?,
                trade_id,
                extra: AtlasTradeExtra {
                    liquidation: trade.liquidation.unwrap_or(false),
                },
            },
        });
        Ok(())
    }

    fn append(&mut self, event: AtlasEvent) {
        let updates = event.payload.live_updates(ArchivedTradeSide::Aggressor);
        // Keep distinct `(event_ts_ns, source_sequence)` in separate live
        // envelopes so `order_book`, `bbo`, and `trades` drained in one read
        // never clobber each other's venue timestamp or sequence.
        self.live
            .flush_if_metadata_differs(event.timestamp_ns, event.source_sequence);
        let sequence_number = self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
        );
        // Segments are cut on receive time, the clock a live strategy ran on.
        self.writer.hold_with(event.received_timestamp_ns, move || {
            event.to_avro(sequence_number)
        });
    }
}

#[derive(Clone)]
struct Config {
    ws_url: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

impl Config {
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let market_ids = recorded_market_ids()?;
        let ws_url = env_var_any(&["ATLAS_WS_URL", "WS_URL"])
            .unwrap_or_else(|| atlas::DEFAULT_WEBSOCKET_URL.to_owned());
        let api_url =
            env_var_any(&["ATLAS_API_URL"]).unwrap_or_else(|| atlas::DEFAULT_API_URL.to_owned());
        let http = rest_client("the ATLAS HTTP client")?;
        let markets = atlas::fetch_definitions(&http, &api_url, &market_ids)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded ATLAS markets")?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            ws_url,
            data_dir: market_data_root_env().join(DATA_DIR_NAME),
            run_seconds: run_seconds_env()?,
            segment_duration: parse_segment_duration_env()?,
            avro_codec: AvroCodecChoice::from_env()?,
            markets,
        })
    }
}

/// One entry of the recorded instruments file: an ATLAS `marketId`,
/// `4294967297` for the BTC perp. The instrument ID comes from the naming
/// rule in `monte_venues::atlas`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_id: u64,
}

fn recorded_market_ids() -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for RecordedMarket { market_id } in load_recorded::<RecordedMarket>()? {
        ensure!(
            !ids.contains(&market_id),
            "ATLAS market {market_id} is listed twice"
        );
        ids.push(market_id);
    }
    Ok(ids)
}

#[derive(Clone)]
struct MarketConfig {
    kind: MarketKindName,
    /// The market directory and instrument symbol: `BTCUSDTP`.
    symbol: Arc<str>,
    market_id: u64,
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            kind: MarketKindName(definition.kind),
            symbol: Arc::from(definition.market_dir()),
            market_id: definition.market_id,
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode an ATLAS market definition")?,
        })
    }
}

#[derive(Clone, Copy)]
struct MarketKindName(MarketKind);

impl MarketKindName {
    fn as_str(self) -> &'static str {
        match self.0 {
            MarketKind::Perp => "perp",
            MarketKind::Spot => "spot",
        }
    }
}

struct AtlasEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    kind: MarketKindName,
    symbol: Arc<str>,
    market_id: u64,
    source_sequence: Option<i64>,
    prev_update_id: Option<i64>,
    stream_seq: Option<i64>,
    payload: AtlasPayload,
}

impl AtlasEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = self.payload.event_type();
        Value::Record(vec![
            ("eventType".to_owned(), event_type),
            ("sequenceNumber".to_owned(), Value::Long(sequence_number)),
            (
                "sourceSequence".to_owned(),
                optional_long_value(self.source_sequence),
            ),
            (
                "prevUpdateId".to_owned(),
                optional_long_value(self.prev_update_id),
            ),
            ("streamSeq".to_owned(), optional_long_value(self.stream_seq)),
            ("timestampNs".to_owned(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_owned(),
                Value::Long(self.received_timestamp_ns),
            ),
            (
                "marketType".to_owned(),
                Value::String(self.kind.as_str().to_owned()),
            ),
            ("symbol".to_owned(), Value::String(self.symbol.to_string())),
            ("marketId".to_owned(), Value::Long(self.market_id as i64)),
            ("payload".to_owned(), self.payload.to_avro()),
        ])
    }
}

type AtlasPayload = LevelPayload<AtlasTradeExtra>;

struct AtlasTradeExtra {
    liquidation: bool,
}

impl TradeExtra for AtlasTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![("liquidation".to_owned(), Value::Boolean(self.liquidation))]
    }
}

fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "atlas-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.kind.as_str()).join("events"),
            market_dir: market.symbol.to_string(),
            metadata: vec![
                ("dataset_kind".to_owned(), "events".to_owned()),
                ("exchange".to_owned(), "atlas".to_owned()),
                ("market_type".to_owned(), market.kind.as_str().to_owned()),
                ("symbol".to_owned(), market.symbol.to_string()),
                ("market_id".to_owned(), market.market_id.to_string()),
                ("instrument".to_owned(), format!("ATLAS.{}", market.symbol)),
                (
                    "market_definition".to_owned(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_owned(), "v1".to_owned()),
            ],
            recording_start_ns,
            segment_duration,
            label: "ATLAS",
        },
    )
}

#[cfg(test)]
#[path = "atlas_tests.rs"]
mod tests;
