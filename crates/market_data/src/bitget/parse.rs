//! Wire-format parsing for Bitget v3 public WebSocket messages (`books1` /
//! `books5` / `books50` / `books` and `publicTrade`).

use super::config::BookChannel;
use crate::level_events::{Level, LevelChange, LevelPayload, TradeExtra};
use crate::recorder_common::{
    WsLevel, optional_bool_value, parse_buy_sell_side, parse_decimal_f64, raw_field, raw_str,
    timestamp_ms_to_ns,
};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::types::Value;
use monte_core::Side;
use serde::Deserialize;
use serde_json::value::RawValue;

pub(crate) type BitgetPayload = LevelPayload<BitgetTradeExtra>;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BitgetTradeExtra {
    /// See [`crate::level_events::TradeBatchStart`].
    pub(crate) batch_start: bool,
    /// `isRPI`: the trade filled a Retail Price Improvement order, which no
    /// recorded book channel shows.
    pub(crate) rpi: Option<bool>,
}

impl TradeExtra for BitgetTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            ("batchStart".to_string(), Value::Boolean(self.batch_start)),
            ("rpi".to_string(), optional_bool_value(self.rpi)),
        ]
    }

    fn starts_batch(&self) -> bool {
        self.batch_start
    }

    // One order can fill RPI and ordinary orders. Keep each trade's own header
    // so live Signals group them as replay does.
    fn live_public_trade(
        &self,
        trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        Some(if self.rpi == Some(true) {
            monte_feed::PublicTradeUpdate::Rpi(trade)
        } else {
            monte_feed::PublicTradeUpdate::TradeUpdate(trade)
        })
    }
}

#[derive(Debug)]
pub(crate) enum ParsedMessage {
    /// Subscription acknowledgement, pong, or other control frame with no market data.
    Control,
    /// Venue reported an error on a request (e.g. invalid symbol or topic).
    Error(String),
    /// One or more order-book snapshots (`action: "snapshot"`) or incremental diffs (`action: "update"`).
    Books(Vec<BookUpdate>),
    /// One or more public trades in exchange order.
    Trades(Vec<ParsedTrade>),
}

#[derive(Debug)]
pub(crate) struct BookUpdate {
    /// Native Bitget symbol, e.g. `BTCUSDT`.
    pub(crate) venue_symbol: String,
    pub(crate) channel: BookChannel,
    pub(crate) snapshot: bool,
    pub(crate) seq: i64,
    pub(crate) pseq: Option<i64>,
    /// Venue matching-engine timestamp (`data[].ts`, ms) in Unix epoch nanoseconds.
    pub(crate) timestamp_ns: i64,
    /// Outer envelope publish time (`ts`, ms) in Unix epoch nanoseconds, when present.
    pub(crate) event_timestamp_ns: Option<i64>,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
}

impl BookUpdate {
    pub(crate) fn into_changes(self) -> Vec<LevelChange> {
        let mut changes = Vec::with_capacity(self.bids.len() + self.asks.len());
        for level in self.bids {
            changes.push(LevelChange {
                side: Side::Buy,
                price: level.price,
                size: level.size,
            });
        }
        for level in self.asks {
            changes.push(LevelChange {
                side: Side::Sell,
                price: level.price,
                size: level.size,
            });
        }
        changes
    }
}

#[derive(Debug)]
pub(crate) struct ParsedTrade {
    pub(crate) venue_symbol: String,
    /// Venue trade fill timestamp (`data[].T`, ms) in Unix epoch nanoseconds.
    pub(crate) timestamp_ns: i64,
    /// Outer envelope publish time (`ts`, ms) in Unix epoch nanoseconds, when present.
    pub(crate) event_timestamp_ns: Option<i64>,
    pub(crate) side: Side,
    pub(crate) price: f64,
    pub(crate) size: f64,
    pub(crate) trade_id: String,
    pub(crate) rpi: Option<bool>,
}

#[derive(Deserialize)]
struct WsEnvelope<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    event: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    action: Option<&'a RawValue>,
    #[serde(default, borrow)]
    arg: Option<WsArg<'a>>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    data: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    ts: Option<&'a RawValue>,
    #[serde(default)]
    code: Option<serde_json::Value>,
    #[serde(default)]
    msg: Option<String>,
}

#[derive(Deserialize)]
struct WsArg<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    topic: Option<&'a RawValue>,
    #[serde(default)]
    symbol: Option<&'a str>,
}

#[derive(Deserialize)]
struct WsBookEntry<'a> {
    #[serde(default, borrow)]
    a: Vec<WsLevel<'a>>,
    #[serde(default, borrow)]
    b: Vec<WsLevel<'a>>,
    seq: i64,
    #[serde(default)]
    pseq: Option<i64>,
    #[serde(borrow, deserialize_with = "raw_field")]
    ts: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsTradeEntry<'a> {
    /// Trade ID (`i`).
    i: &'a str,
    /// Execution price (`p`).
    p: &'a str,
    /// Execution size in base units (`v`).
    v: &'a str,
    /// Aggressor side (`S`: `"buy"` or `"sell"`).
    #[serde(rename = "S")]
    side: &'a str,
    /// Execution timestamp in milliseconds (`T`).
    #[serde(rename = "T", borrow, deserialize_with = "raw_field")]
    ts: Option<&'a RawValue>,
    /// `"yes"` or `"no"`.
    #[serde(rename = "isRPI", default)]
    is_rpi: Option<&'a str>,
}

fn parse_ms_raw(raw: &RawValue, field: &str) -> Result<i64> {
    let text = raw.get().trim();
    let ms_str = text
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(text);
    let ms: i64 = ms_str
        .parse()
        .with_context(|| format!("invalid Bitget {field} timestamp {text}"))?;
    if ms <= 0 {
        bail!("non-positive Bitget {field} timestamp {ms}");
    }
    timestamp_ms_to_ns("Bitget", ms)
}

fn parse_levels(raw: &[WsLevel<'_>], field: &str) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for entry in raw {
        let price_str = entry
            .price
            .as_deref()
            .ok_or_else(|| anyhow!("missing Bitget {field} price"))?;
        let size_str = entry
            .size
            .as_deref()
            .ok_or_else(|| anyhow!("missing Bitget {field} size"))?;
        let price = parse_decimal_f64("Bitget", price_str, field)?;
        let size = parse_decimal_f64("Bitget", size_str, field)?;
        levels.push(Level { price, size });
    }
    Ok(levels)
}

pub(crate) fn parse_message(text: &str) -> Result<ParsedMessage> {
    let trimmed = text.trim();
    if trimmed == "pong" || trimmed == "ping" {
        return Ok(ParsedMessage::Control);
    }
    let env: WsEnvelope<'_> =
        serde_json::from_str(trimmed).context("failed to parse Bitget websocket envelope")?;

    if let Some(event) = env.event.and_then(raw_str) {
        return match event.as_ref() {
            "subscribe" | "unsubscribe" => Ok(ParsedMessage::Control),
            "error" => {
                let code = env
                    .code
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "unknown".to_string());
                let msg = env.msg.unwrap_or_default();
                Ok(ParsedMessage::Error(format!("code={code} msg={msg}")))
            }
            _ => Ok(ParsedMessage::Control),
        };
    }

    let Some(arg) = env.arg else {
        return Ok(ParsedMessage::Control);
    };
    let Some(topic) = arg.topic.and_then(raw_str) else {
        return Ok(ParsedMessage::Control);
    };
    let Some(venue_symbol) = arg.symbol else {
        return Ok(ParsedMessage::Control);
    };
    let Some(action) = env.action.and_then(raw_str) else {
        return Ok(ParsedMessage::Control);
    };
    let Some(data_raw) = env.data else {
        return Ok(ParsedMessage::Control);
    };
    let event_timestamp_ns = env
        .ts
        .filter(|raw| raw.get().trim() != "null")
        .map(|raw| parse_ms_raw(raw, "envelope ts"))
        .transpose()?;

    match topic.as_ref() {
        "books1" | "books5" | "books50" | "books" => {
            let channel = BookChannel::parse(topic.as_ref())?;
            let snapshot = match action.as_ref() {
                "snapshot" => true,
                "update" if channel.is_incremental() => false,
                other => bail!("unsupported Bitget {topic} action {other:?}"),
            };
            let entries: Vec<WsBookEntry<'_>> = serde_json::from_str(data_raw.get())
                .with_context(|| format!("failed to parse Bitget {topic} data"))?;
            if entries.is_empty() {
                return Ok(ParsedMessage::Control);
            }
            let mut books = Vec::with_capacity(entries.len());
            for entry in entries {
                let ts_raw = entry
                    .ts
                    .ok_or_else(|| anyhow!("missing Bitget {topic} data.ts for {venue_symbol}"))?;
                let timestamp_ns = parse_ms_raw(ts_raw, "book ts")?;
                let bids = parse_levels(&entry.b, "bid")?;
                let asks = parse_levels(&entry.a, "ask")?;
                books.push(BookUpdate {
                    venue_symbol: venue_symbol.to_string(),
                    channel,
                    snapshot,
                    seq: entry.seq,
                    pseq: entry.pseq,
                    timestamp_ns,
                    event_timestamp_ns,
                    bids,
                    asks,
                });
            }
            Ok(ParsedMessage::Books(books))
        }
        "publicTrade" => {
            // Defensively ignore any initial historical trade snapshot if Bitget ever sends one.
            if action.as_ref() == "snapshot" {
                return Ok(ParsedMessage::Control);
            }
            if action.as_ref() != "update" {
                bail!("unsupported Bitget publicTrade action {action:?}");
            }
            let entries: Vec<WsTradeEntry<'_>> = serde_json::from_str(data_raw.get())
                .context("failed to parse Bitget publicTrade data")?;
            let mut trades = Vec::with_capacity(entries.len());
            for entry in entries {
                let ts_raw = entry
                    .ts
                    .ok_or_else(|| anyhow!("missing Bitget publicTrade T for {venue_symbol}"))?;
                let timestamp_ns = parse_ms_raw(ts_raw, "trade T")?;
                trades.push(ParsedTrade {
                    venue_symbol: venue_symbol.to_string(),
                    timestamp_ns,
                    event_timestamp_ns,
                    side: parse_buy_sell_side("Bitget", entry.side)?,
                    price: parse_decimal_f64("Bitget", entry.p, "trade price")?,
                    size: parse_decimal_f64("Bitget", entry.v, "trade size")?,
                    trade_id: entry.i.to_string(),
                    rpi: entry.is_rpi.map(|flag| flag == "yes"),
                });
            }
            Ok(ParsedMessage::Trades(trades))
        }
        _ => Ok(ParsedMessage::Control),
    }
}
