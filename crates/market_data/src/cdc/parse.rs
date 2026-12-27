//! Wire-format parsing for Crypto.com Exchange v1 public WebSocket messages
//! (`book.{instrument_name}.{depth}` with `SNAPSHOT_AND_UPDATE`, and
//! `trade.{instrument_name}`).

use crate::level_events::{Level, LevelChange, LevelPayload};
use crate::recorder_common::{
    WsLevel, parse_buy_sell_side, parse_decimal_f64, raw_field, raw_str, timestamp_ms_to_ns,
};
use anyhow::{Context, Result, anyhow, bail};
use monte_core::Side;
use serde::Deserialize;
use serde_json::value::RawValue;

pub(crate) type CdcPayload = LevelPayload<crate::level_events::TradeBatchStart>;

#[derive(Debug)]
pub(crate) enum ParsedMessage {
    /// Subscription acknowledgement, initial historical trade backfill, or other
    /// control frame with no live market data.
    Control,
    /// Server heartbeat requiring a `public/respond-heartbeat` reply with the
    /// same `id`.
    Heartbeat(i64),
    /// Venue reported a non-zero error code.
    Error(String),
    /// Full book snapshot(s) (`channel == "book"`).
    BookSnapshots(Vec<BookSnapshotMsg>),
    /// Incremental book delta(s) (`channel == "book.update"`).
    BookDeltas(Vec<BookDeltaMsg>),
    /// One or more live public trades (`channel == "trade"`, `id == -1`).
    Trades(Vec<ParsedTrade>),
}

#[derive(Debug)]
pub(crate) struct BookSnapshotMsg {
    pub(crate) instrument_name: String,
    pub(crate) update_id: i64,
    /// Matching-engine timestamp (`tt`, falling back to `t`) in Unix ns.
    pub(crate) timestamp_ns: i64,
    /// Publish timestamp (`t`) in Unix ns.
    pub(crate) event_timestamp_ns: Option<i64>,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
}

#[derive(Debug)]
pub(crate) struct BookDeltaMsg {
    pub(crate) instrument_name: String,
    pub(crate) prev_update_id: i64,
    pub(crate) update_id: i64,
    /// Matching-engine timestamp (`tt`, falling back to `t`) in Unix ns.
    pub(crate) timestamp_ns: i64,
    /// Publish timestamp (`t`) in Unix ns.
    pub(crate) event_timestamp_ns: Option<i64>,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
}

impl BookDeltaMsg {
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
    pub(crate) instrument_name: String,
    pub(crate) timestamp_ns: i64,
    pub(crate) side: Side,
    pub(crate) price: f64,
    pub(crate) size: f64,
    pub(crate) trade_id: String,
}

#[derive(Deserialize)]
struct WsEnvelope<'a> {
    #[serde(default)]
    id: Option<i64>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    method: Option<&'a RawValue>,
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    result: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsResultHeader<'a> {
    #[serde(default)]
    instrument_name: Option<String>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsBookSnapshotData<'a> {
    #[serde(default, borrow)]
    bids: Vec<WsLevel<'a>>,
    #[serde(default, borrow)]
    asks: Vec<WsLevel<'a>>,
    /// Message publish timestamp in milliseconds.
    #[serde(default)]
    t: Option<i64>,
    /// Matching-engine last-update timestamp in milliseconds.
    #[serde(default)]
    tt: Option<i64>,
    /// Update sequence ID.
    u: i64,
}

#[derive(Deserialize)]
struct WsBookDeltaData<'a> {
    #[serde(default, borrow)]
    update: Option<WsBookDeltaSides<'a>>,
    /// Message publish timestamp in milliseconds.
    #[serde(default)]
    t: Option<i64>,
    /// Matching-engine last-update timestamp in milliseconds.
    #[serde(default)]
    tt: Option<i64>,
    /// Update sequence ID.
    u: i64,
    /// Previous update sequence ID.
    pu: i64,
}

#[derive(Deserialize)]
struct WsBookDeltaSides<'a> {
    #[serde(default, borrow)]
    bids: Vec<WsLevel<'a>>,
    #[serde(default, borrow)]
    asks: Vec<WsLevel<'a>>,
}

#[derive(Deserialize)]
struct WsTrade {
    /// Unique trade ID string.
    d: String,
    /// Trade execution timestamp in milliseconds.
    t: i64,
    /// Trade price string.
    p: String,
    /// Trade quantity string.
    q: String,
    /// Aggressor (taker) side: `"BUY"` or `"SELL"`.
    s: String,
    /// Instrument name (optional fallback if present).
    #[serde(default)]
    i: Option<String>,
}

fn positive_ms_to_ns(ms: i64, field: &str) -> Result<i64> {
    if ms <= 0 {
        bail!("non-positive CDC {field} timestamp {ms}");
    }
    timestamp_ms_to_ns("CDC", ms)
}

fn book_timestamps(tt: Option<i64>, t: Option<i64>) -> Result<(i64, Option<i64>)> {
    let event_timestamp_ns = match t {
        Some(ms) if ms > 0 => Some(timestamp_ms_to_ns("CDC", ms)?),
        Some(ms) => bail!("non-positive CDC book publish timestamp t={ms}"),
        None => None,
    };
    let timestamp_ns = match tt {
        Some(ms) if ms > 0 => timestamp_ms_to_ns("CDC", ms)?,
        _ => event_timestamp_ns
            .ok_or_else(|| anyhow!("CDC book message missing both tt and t timestamps"))?,
    };
    Ok((timestamp_ns, event_timestamp_ns))
}

fn parse_levels(raw: &[WsLevel<'_>], field: &str) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for entry in raw {
        let price_raw = entry
            .price
            .as_deref()
            .ok_or_else(|| anyhow!("CDC {field} missing price"))?;
        let size_raw = entry
            .size
            .as_deref()
            .ok_or_else(|| anyhow!("CDC {field} missing size"))?;
        let price = parse_decimal_f64("CDC", price_raw, field)?;
        let size = parse_decimal_f64("CDC", size_raw, field)?;
        if !price.is_finite() || price <= 0.0 {
            bail!("CDC {field} price must be positive, got {price}");
        }
        if !size.is_finite() || size < 0.0 {
            bail!("CDC {field} size must be non-negative, got {size}");
        }
        levels.push(Level { price, size });
    }
    Ok(levels)
}

/// Parse one Crypto.com Exchange v1 WebSocket text frame.
pub(crate) fn parse_message(text: &str) -> Result<ParsedMessage> {
    let env: WsEnvelope<'_> =
        serde_json::from_str(text).context("failed to parse CDC websocket envelope")?;

    let method = env.method.and_then(raw_str);
    if method.as_deref() == Some("public/heartbeat") {
        let id = env
            .id
            .ok_or_else(|| anyhow!("CDC public/heartbeat missing id"))?;
        return Ok(ParsedMessage::Heartbeat(id));
    }

    if let Some(code) = env.code {
        if code != 0 {
            let msg = env.message.as_deref().unwrap_or("unknown error");
            let ch = env.channel.as_deref().unwrap_or("");
            return Ok(ParsedMessage::Error(if ch.is_empty() {
                format!("code={code}: {msg}")
            } else {
                format!("code={code} channel={ch}: {msg}")
            }));
        }
    }

    let Some(result_raw) = env.result else {
        return Ok(ParsedMessage::Control);
    };
    if result_raw.get() == "null" {
        return Ok(ParsedMessage::Control);
    }

    let header: WsResultHeader<'_> = serde_json::from_str(result_raw.get())
        .context("failed to parse CDC websocket result header")?;
    let (Some(instrument_name), Some(channel), Some(data_raw)) =
        (header.instrument_name, header.channel, header.data)
    else {
        return Ok(ParsedMessage::Control);
    };
    if data_raw.get() == "null" {
        return Ok(ParsedMessage::Control);
    }

    match channel.as_str() {
        "book" => {
            let entries: Vec<WsBookSnapshotData<'_>> = serde_json::from_str(data_raw.get())
                .context("failed to parse CDC book snapshot data")?;
            if entries.is_empty() {
                return Ok(ParsedMessage::Control);
            }
            let mut snapshots = Vec::with_capacity(entries.len());
            for entry in entries {
                let (timestamp_ns, event_timestamp_ns) = book_timestamps(entry.tt, entry.t)?;
                let bids = parse_levels(&entry.bids, "book.bids")?;
                let asks = parse_levels(&entry.asks, "book.asks")?;
                snapshots.push(BookSnapshotMsg {
                    instrument_name: instrument_name.clone(),
                    update_id: entry.u,
                    timestamp_ns,
                    event_timestamp_ns,
                    bids,
                    asks,
                });
            }
            Ok(ParsedMessage::BookSnapshots(snapshots))
        }
        "book.update" => {
            let entries: Vec<WsBookDeltaData<'_>> = serde_json::from_str(data_raw.get())
                .context("failed to parse CDC book.update data")?;
            if entries.is_empty() {
                return Ok(ParsedMessage::Control);
            }
            let mut deltas = Vec::with_capacity(entries.len());
            for entry in entries {
                let (timestamp_ns, event_timestamp_ns) = book_timestamps(entry.tt, entry.t)?;
                let (bids, asks) = match entry.update {
                    Some(sides) => (
                        parse_levels(&sides.bids, "book.update.bids")?,
                        parse_levels(&sides.asks, "book.update.asks")?,
                    ),
                    None => (Vec::new(), Vec::new()),
                };
                deltas.push(BookDeltaMsg {
                    instrument_name: instrument_name.clone(),
                    prev_update_id: entry.pu,
                    update_id: entry.u,
                    timestamp_ns,
                    event_timestamp_ns,
                    bids,
                    asks,
                });
            }
            Ok(ParsedMessage::BookDeltas(deltas))
        }
        "trade" => {
            // Subscribing to `trade.<instrument>` immediately replies with the
            // last 50 historical trades carrying the subscribe request's
            // positive `id`. Live trade pushes carry `id: -1`.
            if env.id.is_some_and(|id| id > 0) {
                return Ok(ParsedMessage::Control);
            }
            let raw_trades: Vec<WsTrade> = serde_json::from_str(data_raw.get())
                .context("failed to parse CDC trade data")?;
            let mut trades = Vec::with_capacity(raw_trades.len());
            for tr in raw_trades {
                let price = parse_decimal_f64("CDC", &tr.p, "trade.p")?;
                let size = parse_decimal_f64("CDC", &tr.q, "trade.q")?;
                if !price.is_finite() || price <= 0.0 {
                    bail!("CDC trade price must be positive, got {price}");
                }
                if !size.is_finite() || size <= 0.0 {
                    bail!("CDC trade size must be positive, got {size}");
                }
                let timestamp_ns = positive_ms_to_ns(tr.t, "trade.t")?;
                let side = parse_buy_sell_side("CDC", &tr.s)?;
                let trade_instrument = tr.i.unwrap_or_else(|| instrument_name.clone());
                trades.push(ParsedTrade {
                    instrument_name: trade_instrument,
                    timestamp_ns,
                    side,
                    price,
                    size,
                    trade_id: tr.d,
                });
            }
            Ok(ParsedMessage::Trades(trades))
        }
        _ => Ok(ParsedMessage::Control),
    }
}
