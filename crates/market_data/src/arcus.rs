//! Arcus perpetual futures public WebSocket recorder (`l2OrderbookUpdates` +
//! `trades`, with `l2Orderbook` images on demand).
//!
//! `l2OrderbookUpdates` sends every change to a market's best 100 levels a
//! side, with absolute sizes where `"0"` removes a level. Each delta raises the
//! market's `lastSequenceId` by exactly one, so any other step is a gap. The
//! channel does not announce a level that enters the window because better ones
//! left, and its subscribe snapshot can predate the first delta, so
//! [`crate::windowed_book`] seeds and refills the book from `l2Orderbook`.
//!
//! Book and trade messages also share an exchange-wide sequence, archived as
//! `globalSequence`: a trade carries the number of the book update it caused.
use crate::{
    level_events::{Level, TradeExtra},
    recorded_instruments::load_recorded,
    recorder_common::rest_client,
    sequenced_obu::*,
    windowed_book::{WindowedKind, WindowedUpdate},
};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::types::Value as Avro;
use monte_core::Side;
use monte_venues::arcus;
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use std::{borrow::Cow, future::Future, pin::Pin, time::Duration};

/// The most levels a side either book channel sends.
const DEPTH: u16 = 100;
/// Arcus allows 100 subscriptions per connection. Each market holds two and
/// takes a third while its book seeds or refills.
const MAX_MARKETS: usize = 33;
/// Arcus allows 1,000 messages a minute per IP address. The rest is for pings,
/// hot-added markets, and whatever a previous process just sent.
const MESSAGES_PER_MINUTE: usize = 800;

async fn config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        "arcus",
        &["ARCUS_WS_URL"],
        arcus::WS,
        &["ARCUS_WS_URL"],
        arcus::WS,
        "ARCUS_REST_URL",
        arcus::REST,
    )?;
    let ids = load_recorded()?;
    ensure!(
        ids.len() <= MAX_MARKETS,
        "Arcus allows {MAX_MARKETS} markets per connection, not {}",
        ids.len()
    );
    let markets = arcus::definitions(&rest_client("Arcus")?, &common.rest_url, &ids)
        .await
        .map_err(anyhow::Error::msg)?
        .into_iter()
        .map(|definition| {
            Ok(MarketConfig {
                category: "perp",
                definition_json: serde_json::to_string(&definition)?,
                instrument_symbol: definition.instrument["ARCUS.".len()..].into(),
                instrument: definition.instrument,
                pair: definition.market,
            })
        })
        .collect::<Result<_>>()?;
    Ok(common.into_config(DEPTH.to_string(), None, Some("perp"), markets))
}

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    channel: Option<&'a str>,
    id: Option<&'a str>,
    #[serde(borrow)]
    contents: Option<&'a RawValue>,
    #[serde(borrow)]
    message: Option<Cow<'a, str>>,
}

/// An `OFFLINE` market's subscribe reply has empty contents.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Book<'a> {
    #[serde(borrow, default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a str; 2]>,
    last_sequence_id: Option<i64>,
    global_sequence_id: Option<i64>,
    timestamp: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Trade<'a> {
    side: &'a str,
    price: &'a str,
    size: &'a str,
    trade_id: &'a str,
    timestamp: i64,
    maker_order_id: &'a str,
    taker_order_id: &'a str,
    maker_address: &'a str,
    taker_address: &'a str,
    sequence_number: i64,
}

fn us_to_ns(value: i64) -> Result<i64> {
    ensure!(value > 0, "invalid Arcus microsecond timestamp {value}");
    value.checked_mul(1_000).context("Arcus timestamp overflow")
}

fn decimal(raw: &str, allow_zero: bool) -> Result<f64> {
    let value: f64 = raw
        .parse()
        .with_context(|| format!("invalid Arcus decimal {raw}"))?;
    ensure!(
        value.is_finite() && (value > 0.0 || (allow_zero && value == 0.0)),
        "invalid Arcus price or size {raw}"
    );
    Ok(value)
}

fn levels(rows: Vec<[&str; 2]>, allow_zero_size: bool) -> Result<Vec<Level>> {
    rows.into_iter()
        .map(|[price, size]| {
            Ok(Level {
                price: decimal(price, false)?,
                size: decimal(size, allow_zero_size)?,
            })
        })
        .collect()
}

#[derive(Debug, PartialEq)]
struct ArcusTradeExtra {
    taker_order_id: String,
    maker_order_id: String,
    taker_address: String,
    maker_address: String,
}

impl TradeExtra for ArcusTradeExtra {
    fn avro_fields(self) -> Vec<(String, Avro)> {
        vec![
            ("takerOrderId".into(), Avro::String(self.taker_order_id)),
            ("makerOrderId".into(), Avro::String(self.maker_order_id)),
            ("takerAddress".into(), Avro::String(self.taker_address)),
            ("makerAddress".into(), Avro::String(self.maker_address)),
        ]
    }
}

fn book(frame: &Frame, kind: WindowedKind) -> Result<ParsedMessage<ArcusTradeExtra>> {
    let (pair, contents) = subject(frame)?;
    let book: Book = serde_json::from_str(contents)?;
    let Some(market_seq) = book.last_sequence_id else {
        ensure!(
            kind != WindowedKind::Delta && book.bids.is_empty() && book.asks.is_empty(),
            "Arcus {pair} book message without lastSequenceId"
        );
        eprintln!("Arcus {pair} has no book: it may be OFFLINE");
        return Ok(ParsedMessage::Control);
    };
    let global_seq = book
        .global_sequence_id
        .context("missing globalSequenceId")?;
    ensure!(
        market_seq >= 0 && global_seq > 0,
        "invalid Arcus {pair} sequence {market_seq}/{global_seq}"
    );
    let zero = kind == WindowedKind::Delta;
    Ok(ParsedMessage::Windowed(WindowedUpdate {
        pair: pair.into(),
        kind,
        market_seq,
        global_seq,
        timestamp_ns: us_to_ns(book.timestamp.context("missing Arcus book timestamp")?)?,
        bids: levels(book.bids, zero)?,
        asks: levels(book.asks, zero)?,
    }))
}

fn trades(frame: &Frame) -> Result<ParsedMessage<ArcusTradeExtra>> {
    let (pair, contents) = subject(frame)?;
    let fills: Vec<Trade> = serde_json::from_str(contents)?;
    Ok(ParsedMessage::Trades(
        fills
            .into_iter()
            .map(|fill| {
                Ok(ParsedTrade {
                    pair: pair.into(),
                    // The taker's side.
                    side: match fill.side {
                        "BUY" => Side::Buy,
                        "SELL" => Side::Sell,
                        other => bail!("unknown Arcus trade side {other}"),
                    },
                    price: decimal(fill.price, false)?,
                    size: decimal(fill.size, false)?,
                    trade_id: fill.trade_id.into(),
                    source_sequence: Some(fill.sequence_number),
                    timestamp_ns: us_to_ns(fill.timestamp)?,
                    event_timestamp_ns: None,
                    extra: ArcusTradeExtra {
                        taker_order_id: fill.taker_order_id.into(),
                        maker_order_id: fill.maker_order_id.into(),
                        taker_address: fill.taker_address.into(),
                        maker_address: fill.maker_address.into(),
                    },
                })
            })
            .collect::<Result<_>>()?,
    ))
}

/// A change of the image channel with no book.
fn images(market: &str, kind: WindowedKind) -> ParsedMessage<ArcusTradeExtra> {
    ParsedMessage::Windowed(WindowedUpdate {
        pair: market.into(),
        kind,
        market_seq: 0,
        global_seq: 0,
        timestamp_ns: 0,
        bids: Vec::new(),
        asks: Vec::new(),
    })
}

/// The market and state of the image channel, when an error only says that it
/// already is as requested.
fn images_unchanged(error: &str) -> Option<(&str, WindowedKind)> {
    [
        (
            "Not subscribed to l2Orderbook:",
            WindowedKind::ImagesStopped,
        ),
        (
            "Already subscribed to l2Orderbook:",
            WindowedKind::ImagesStarted,
        ),
    ]
    .into_iter()
    .find_map(|(prefix, kind)| Some((error.strip_prefix(prefix)?, kind)))
}

fn subject<'a>(frame: &Frame<'a>) -> Result<(&'a str, &'a str)> {
    Ok((
        frame.id.context("Arcus frame without a market")?,
        frame
            .contents
            .context("Arcus frame without contents")?
            .get(),
    ))
}

fn request(action: &str, channel: &str, market: &str, depth: Option<&str>) -> Value {
    let mut body = json!({"type": action, "channel": channel, "id": market});
    if let Some(depth) = depth {
        body["nLevels"] = json!(depth.parse::<u16>().expect("a level count"));
    }
    body
}

struct Arcus;

impl SequencedObuVenue for Arcus {
    const WINDOWED: bool = true;
    const CLEAR_BOOK_BEFORE_FIRST_TRADE: bool = true;
    // One market can stop while the socket stays busy. Equity perpetuals also
    // go quiet outside US trading hours.
    const BOOK_SILENCE_WARNING: Option<Duration> = Some(Duration::from_secs(60));
    // `trades` sends no history on subscribe.
    const FILTER_SUBSCRIPTION_HISTORY: bool = false;
    const MAX_MARKETS: usize = MAX_MARKETS;
    const MESSAGES_PER_MINUTE: usize = MESSAGES_PER_MINUTE;
    const LABEL: &'static str = "Arcus";
    const VENUE_ID: &'static str = arcus::VENUE;
    const EXCHANGE_KEY: &'static str = "arcus";
    const WRITER_THREAD_NAME: &'static str = "arcus-avro-writer";
    const PUBLISHER_NAME: &'static str = "arcus-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../schemas/arcus_market_event.avsc");
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(15);
    const FIRST_SEQ_LABEL: &'static str = "lastSequenceId";
    const LAST_SEQ_LABEL: &'static str = "globalSequenceId";
    type TradeExtra = ArcusTradeExtra;

    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config())
    }

    fn depth_levels(_: &str) -> u16 {
        DEPTH
    }

    fn subscribe_messages(
        _: &str,
        obu_depth: &str,
        _: Option<&str>,
        pairs: &[String],
        _: &mut u64,
    ) -> Vec<Value> {
        pairs
            .iter()
            .flat_map(|market| {
                [
                    request("subscribe", "l2OrderbookUpdates", market, Some(obu_depth)),
                    request("subscribe", "trades", market, None),
                    Self::image_message(market, obu_depth, true),
                ]
            })
            .collect()
    }

    /// The deltas keep flowing through a gap; [`Self::image_message`] reseeds.
    fn resubscribe_obu_messages(_: &str, _: &str, _: &[String], _: &mut u64) -> Vec<Value> {
        Vec::new()
    }

    fn image_message(market: &str, obu_depth: &str, on: bool) -> Value {
        if on {
            request("subscribe", "l2Orderbook", market, Some(obu_depth))
        } else {
            request("unsubscribe", "l2Orderbook", market, None)
        }
    }

    fn ping_message(_: &str, _: &mut u64) -> Value {
        json!({"type": "ping"})
    }

    fn is_rate_limit(error: &str) -> bool {
        error.contains("Message rate limit exceeded")
    }

    fn parse_message(text: &str) -> Result<ParsedMessage<ArcusTradeExtra>> {
        let frame: Frame = serde_json::from_str(text)?;
        match (frame.kind, frame.channel) {
            ("channel_data", Some("l2OrderbookUpdates")) => book(&frame, WindowedKind::Delta),
            ("channel_data", Some("l2Orderbook")) => book(&frame, WindowedKind::PeriodicImage),
            ("channel_data", Some("trades")) => trades(&frame),
            ("subscribed", Some("l2Orderbook")) => book(&frame, WindowedKind::SubscribeImage),
            // This snapshot can lag the first delta, which `l2Orderbook` covers.
            ("subscribed", Some("l2OrderbookUpdates" | "trades")) => Ok(ParsedMessage::Control),
            ("unsubscribed", Some("l2Orderbook")) => Ok(images(
                frame.id.context("Arcus frame without a market")?,
                WindowedKind::ImagesStopped,
            )),
            ("error", _) => match frame.message.as_deref().and_then(images_unchanged) {
                Some((market, kind)) => {
                    eprintln!("Arcus refused an image request: {text}");
                    Ok(images(market, kind))
                }
                None => Ok(ParsedMessage::Error(text.into())),
            },
            // The venue keeps retrying and sends `subscribed` once it can.
            ("degraded", _) => {
                eprintln!("Arcus subscription degraded: {text}");
                Ok(ParsedMessage::Control)
            }
            ("connected" | "pong", _) => Ok(ParsedMessage::Control),
            _ => Ok(ParsedMessage::Error(text.into())),
        }
    }
}

pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<Arcus>().await
}

#[cfg(test)]
#[path = "arcus_tests.rs"]
mod tests;
