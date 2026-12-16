//! Wire-format parsing for Polymarket CLOB public WebSocket `market` channel
//! frames (`book`, `price_change`, `last_trade_price`, `tick_size_change`, and
//! `PONG` keepalive replies).

use crate::level_events::{Level, LevelChange, LevelPayload, TradeExtra};
use crate::recorder_common::{
    optional_string_value, parse_buy_sell_side, parse_non_negative_decimal_f64,
    parse_positive_decimal_f64, timestamp_ms_to_ns,
};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::types::Value;
use monte_core::Side;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

/// Extra Polymarket-specific trade fields persisted after `tradeId`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PolymarketTradeExtra {
    pub(crate) fee_rate_bps: Option<String>,
}

impl TradeExtra for PolymarketTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![(
            "feeRateBps".to_string(),
            optional_string_value(self.fee_rate_bps),
        )]
    }
}

/// Expected best bid or ask reported by a Polymarket `price_change` entry.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ReportedBbo {
    /// Field was omitted by the venue.
    Absent,
    /// Field was empty (`""`) or `"0"`, indicating no liquidity on that side.
    Empty,
    /// Positive best price on that side.
    Price(f64),
}

pub(crate) type PolymarketPayload = LevelPayload<PolymarketTradeExtra>;

#[derive(Debug)]
pub(crate) enum ParsedEvent {
    BookSnapshot(BookSnapshotMsg),
    PriceChanges(Vec<AssetPriceChanges>),
    Trade(ParsedTrade),
    TickSizeChange {
        asset_id: String,
        old_tick_size: Option<String>,
        new_tick_size: Option<String>,
    },
    /// Benign event with no book/trade update (for example `best_bid_ask`,
    /// `new_market`, or `market_resolved`).
    Ignored,
}

/// NEX market-feed sequence cursor `(epoch, seq)` carried on `book` snapshots
/// and `price_changes[]` entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FeedSequence {
    pub(crate) epoch: String,
    pub(crate) seq: u64,
}

#[derive(Debug)]
pub(crate) struct BookSnapshotMsg {
    pub(crate) asset_id: String,
    pub(crate) timestamp_ns: i64,
    pub(crate) hash: Option<String>,
    pub(crate) sequence: Option<FeedSequence>,
    pub(crate) tick_size: Option<String>,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
}

/// Keep each level with its metadata until sequence validation accepts it.
#[derive(Debug)]
pub(crate) struct PriceChange {
    pub(crate) level: LevelChange,
    pub(crate) sequence: Option<FeedSequence>,
    pub(crate) hash: Option<String>,
    pub(crate) reported_best_bid: ReportedBbo,
    pub(crate) reported_best_ask: ReportedBbo,
}

#[derive(Debug)]
pub(crate) struct AssetPriceChanges {
    pub(crate) asset_id: String,
    pub(crate) timestamp_ns: i64,
    pub(crate) changes: Vec<PriceChange>,
}

#[derive(Debug)]
pub(crate) struct ParsedTrade {
    pub(crate) asset_id: String,
    pub(crate) timestamp_ns: i64,
    pub(crate) side: Side,
    pub(crate) price: f64,
    pub(crate) size: f64,
    pub(crate) trade_id: String,
    pub(crate) fee_rate_bps: Option<String>,
}

fn deserialize_opt_u64<'de, D>(deserializer: D) -> std::result::Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptU64Visitor;

    impl<'de> serde::de::Visitor<'de> for OptU64Visitor {
        type Value = Option<u64>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("null, unsigned integer, or stringified unsigned integer")
        }

        fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> std::result::Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v))
        }

        fn visit_str<E>(self, s: &str) -> std::result::Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                trimmed.parse::<u64>().map(Some).map_err(E::custom)
            }
        }
    }

    deserializer.deserialize_option(OptU64Visitor)
}

fn parse_feed_sequence(epoch: Option<&str>, seq: Option<u64>) -> Option<FeedSequence> {
    let epoch = epoch.map(str::trim).filter(|e| !e.is_empty())?;
    let seq = seq?;
    Some(FeedSequence {
        epoch: epoch.to_string(),
        seq,
    })
}

#[derive(Deserialize)]
struct WsEventHeader<'a> {
    #[serde(default)]
    event_type: Option<&'a str>,
}

#[derive(Deserialize)]
struct WsBookLevel<'a> {
    price: &'a str,
    size: &'a str,
}

#[derive(Deserialize)]
struct WsBookMsg<'a> {
    asset_id: &'a str,
    timestamp: &'a str,
    #[serde(default)]
    hash: Option<&'a str>,
    #[serde(default)]
    epoch: Option<&'a str>,
    #[serde(default, deserialize_with = "deserialize_opt_u64")]
    seq: Option<u64>,
    #[serde(default)]
    tick_size: Option<&'a str>,
    #[serde(default, borrow)]
    bids: Vec<WsBookLevel<'a>>,
    #[serde(default, borrow)]
    asks: Vec<WsBookLevel<'a>>,
}

#[derive(Deserialize)]
struct WsPriceChangeEntry<'a> {
    asset_id: &'a str,
    price: &'a str,
    size: &'a str,
    side: &'a str,
    #[serde(default)]
    hash: Option<&'a str>,
    #[serde(default)]
    epoch: Option<&'a str>,
    #[serde(default, deserialize_with = "deserialize_opt_u64")]
    seq: Option<u64>,
    #[serde(default)]
    best_bid: Option<&'a str>,
    #[serde(default)]
    best_ask: Option<&'a str>,
}

#[derive(Deserialize)]
struct WsPriceChangeMsg<'a> {
    timestamp: &'a str,
    #[serde(default, borrow)]
    price_changes: Vec<WsPriceChangeEntry<'a>>,
}

#[derive(Deserialize)]
struct WsLastTradePriceMsg<'a> {
    asset_id: &'a str,
    price: &'a str,
    size: &'a str,
    side: &'a str,
    timestamp: &'a str,
    #[serde(default)]
    fee_rate_bps: Option<&'a str>,
    #[serde(default)]
    transaction_hash: Option<&'a str>,
}

#[derive(Deserialize)]
struct WsTickSizeChangeMsg<'a> {
    #[serde(default)]
    asset_id: Option<&'a str>,
    #[serde(default)]
    old_tick_size: Option<&'a str>,
    #[serde(default)]
    new_tick_size: Option<&'a str>,
}

fn parse_timestamp_ms_str(raw: &str, field: &str) -> Result<i64> {
    let trimmed = raw.trim();
    let ms: i64 = trimmed
        .parse()
        .with_context(|| format!("invalid Polymarket {field} timestamp {raw:?}"))?;
    if ms <= 0 {
        bail!("non-positive Polymarket {field} timestamp {ms}");
    }
    timestamp_ms_to_ns("Polymarket", ms)
}

fn parse_levels(raw: &[WsBookLevel<'_>], field: &str) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for entry in raw {
        let price = parse_positive_decimal_f64("Polymarket", entry.price, field)?;
        let size = parse_non_negative_decimal_f64("Polymarket", entry.size, field)?;
        if size > 0.0 {
            levels.push(Level { price, size });
        }
    }
    Ok(levels)
}

/// Parse an optional `best_bid` or `best_ask` string from `price_change`.
fn parse_reported_bbo(raw: Option<&str>, field: &str) -> Result<ReportedBbo> {
    let Some(raw) = raw else {
        return Ok(ReportedBbo::Absent);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(ReportedBbo::Empty);
    }
    let price = parse_non_negative_decimal_f64("Polymarket", trimmed, field)?;
    if price == 0.0 {
        Ok(ReportedBbo::Empty)
    } else {
        Ok(ReportedBbo::Price(price))
    }
}

fn parse_event_object(raw: &str) -> Result<ParsedEvent> {
    let header: WsEventHeader<'_> =
        serde_json::from_str(raw).context("failed to parse Polymarket websocket event header")?;
    match header.event_type {
        Some("book") => {
            let msg: WsBookMsg<'_> =
                serde_json::from_str(raw).context("failed to parse Polymarket book message")?;
            let timestamp_ns = parse_timestamp_ms_str(msg.timestamp, "book")?;
            let bids = parse_levels(&msg.bids, "book bid")?;
            let asks = parse_levels(&msg.asks, "book ask")?;
            Ok(ParsedEvent::BookSnapshot(BookSnapshotMsg {
                asset_id: msg.asset_id.to_string(),
                timestamp_ns,
                hash: msg.hash.filter(|h| !h.is_empty()).map(str::to_string),
                sequence: parse_feed_sequence(msg.epoch, msg.seq),
                tick_size: msg
                    .tick_size
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                    .map(str::to_string),
                bids,
                asks,
            }))
        }
        Some("price_change") => {
            let msg: WsPriceChangeMsg<'_> = serde_json::from_str(raw)
                .context("failed to parse Polymarket price_change message")?;
            let timestamp_ns = parse_timestamp_ms_str(msg.timestamp, "price_change")?;
            // Preserve first-seen asset order while grouping entries per asset_id.
            let mut order: Vec<String> = Vec::new();
            let mut grouped: BTreeMap<String, AssetPriceChanges> = BTreeMap::new();
            for entry in msg.price_changes {
                let side = parse_buy_sell_side("Polymarket", entry.side)?;
                let price =
                    parse_positive_decimal_f64("Polymarket", entry.price, "price_change price")?;
                let size =
                    parse_non_negative_decimal_f64("Polymarket", entry.size, "price_change size")?;
                let best_bid = parse_reported_bbo(entry.best_bid, "price_change best_bid")?;
                let best_ask = parse_reported_bbo(entry.best_ask, "price_change best_ask")?;
                let hash = entry.hash.filter(|h| !h.is_empty()).map(str::to_string);
                let sequence = parse_feed_sequence(entry.epoch, entry.seq);

                let bucket = grouped
                    .entry(entry.asset_id.to_string())
                    .or_insert_with(|| {
                        order.push(entry.asset_id.to_string());
                        AssetPriceChanges {
                            asset_id: entry.asset_id.to_string(),
                            timestamp_ns,
                            changes: Vec::new(),
                        }
                    });
                bucket.changes.push(PriceChange {
                    level: LevelChange { side, price, size },
                    sequence,
                    hash,
                    reported_best_bid: best_bid,
                    reported_best_ask: best_ask,
                });
            }
            let events = order
                .into_iter()
                .filter_map(|asset_id| grouped.remove(&asset_id))
                .collect();
            Ok(ParsedEvent::PriceChanges(events))
        }
        Some("last_trade_price") => {
            let msg: WsLastTradePriceMsg<'_> = serde_json::from_str(raw)
                .context("failed to parse Polymarket last_trade_price message")?;
            let timestamp_ns = parse_timestamp_ms_str(msg.timestamp, "last_trade_price")?;
            let side = parse_buy_sell_side("Polymarket", msg.side)?;
            let price = parse_positive_decimal_f64("Polymarket", msg.price, "trade price")?;
            let size = parse_positive_decimal_f64("Polymarket", msg.size, "trade size")?;
            Ok(ParsedEvent::Trade(ParsedTrade {
                asset_id: msg.asset_id.to_string(),
                timestamp_ns,
                side,
                price,
                size,
                trade_id: msg.transaction_hash.unwrap_or_default().to_string(),
                fee_rate_bps: msg
                    .fee_rate_bps
                    .filter(|fee| !fee.is_empty())
                    .map(str::to_string),
            }))
        }
        Some("tick_size_change") => {
            // Parse loosely so schema drift on this rare event never drops the socket.
            let msg: WsTickSizeChangeMsg<'_> =
                serde_json::from_str(raw).unwrap_or(WsTickSizeChangeMsg {
                    asset_id: None,
                    old_tick_size: None,
                    new_tick_size: None,
                });
            Ok(ParsedEvent::TickSizeChange {
                asset_id: msg.asset_id.unwrap_or_default().to_string(),
                old_tick_size: msg.old_tick_size.map(str::to_string),
                new_tick_size: msg.new_tick_size.map(str::to_string),
            })
        }
        // Ignore non-book/trade lifecycle or optional feature events (such as
        // `best_bid_ask`, `new_market`, `market_resolved`) and unknown future
        // event types rather than crashing on additive venue updates.
        _ => Ok(ParsedEvent::Ignored),
    }
}

/// Parse one Polymarket CLOB WebSocket text frame.
///
/// Polymarket sends plain text `"PONG"` keepalive replies, JSON arrays of event
/// objects (such as the initial subscription `book` batch), and single JSON
/// event objects.
pub(crate) fn parse_message(text: &str) -> Result<Vec<ParsedEvent>> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed == "PONG" || trimmed == "PING" {
        return Ok(Vec::new());
    }
    if trimmed.starts_with('[') {
        let items: Vec<&RawValue> = serde_json::from_str(trimmed)
            .context("failed to parse Polymarket websocket event array")?;
        let mut events = Vec::with_capacity(items.len());
        for item in items {
            events.push(parse_event_object(item.get())?);
        }
        Ok(events)
    } else if trimmed.starts_with('{') {
        Ok(vec![parse_event_object(trimmed)?])
    } else {
        let preview: String = trimmed.chars().take(200).collect();
        Err(anyhow!("Polymarket websocket server message: {preview}"))
    }
}
