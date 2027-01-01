//! Wire parser for KuCoin UTA WebSocket V2 public channels (`obu` and `trade`).

use crate::level_events::{Level, TradeExtra};
use crate::recorder_common::{
    WsLevel, optional_bool_value, parse_buy_sell_side, raw_field, raw_str,
};
use crate::sequenced_obu::{ObuUpdate, ParsedMessage, ParsedTrade};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::types::Value;
#[cfg(test)]
use monte_core::Side;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;

#[derive(Deserialize)]
struct Envelope<'a> {
    /// Topic (`"obu.SPOT"`, `"obu.FUTURES"`, `"trade.SPOT"`, `"trade.FUTURES"`).
    #[serde(rename = "T", default, borrow, deserialize_with = "raw_field")]
    topic: Option<&'a RawValue>,
    /// OBU depth tag (`"1"`, `"increment@10ms"`).
    #[serde(rename = "dp", default, borrow, deserialize_with = "raw_field")]
    depth: Option<&'a RawValue>,
    /// OBU message kind (`"snapshot"` or `"delta"`).
    #[serde(rename = "t", default, borrow, deserialize_with = "raw_field")]
    kind: Option<&'a RawValue>,
    /// Outer publish timestamp in Unix epoch nanoseconds.
    #[serde(rename = "P", default)]
    publish_ns: Option<i64>,
    /// Data payload for `obu` or `trade`.
    #[serde(rename = "d", default, borrow, deserialize_with = "raw_field")]
    data: Option<&'a RawValue>,
    /// Control frame type (`"pong"`, `"error"`).
    #[serde(rename = "type", default, borrow, deserialize_with = "raw_field")]
    msg_type: Option<&'a RawValue>,
    /// Welcome handshake message (`"welcome"`).
    #[serde(default, borrow, deserialize_with = "raw_field")]
    message: Option<&'a RawValue>,
    /// Welcome handshake ping interval in milliseconds.
    #[serde(rename = "pingInterval", default)]
    ping_interval: Option<u64>,
    /// Subscribe/unsubscribe acknowledgement result (`true` / `false`).
    #[serde(default)]
    result: Option<bool>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    code: Option<&'a RawValue>,
    /// Error detail on `type: "error"` frames when `message` is absent.
    #[serde(rename = "data", default, borrow, deserialize_with = "raw_field")]
    error_data: Option<&'a RawValue>,
}

fn is_success_code(code: &RawValue) -> bool {
    if let Some(s) = raw_str(code) {
        matches!(s.trim(), "0" | "200" | "200000")
    } else {
        matches!(code.get().trim(), "0" | "200" | "200000")
    }
}

#[derive(Deserialize)]
struct ObuData<'a> {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "O")]
    seq_start: i64,
    #[serde(rename = "C")]
    seq_end: i64,
    #[serde(rename = "M")]
    match_ns: i64,
    #[serde(rename = "b", default, borrow)]
    bids: Vec<WsLevel<'a>>,
    #[serde(rename = "a", default, borrow)]
    asks: Vec<WsLevel<'a>>,
}

#[derive(Deserialize)]
struct TradeData<'a> {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S", borrow)]
    side: Cow<'a, str>,
    #[serde(rename = "p", borrow)]
    price: Cow<'a, str>,
    #[serde(rename = "q", borrow)]
    size: Cow<'a, str>,
    #[serde(rename = "ti", default, borrow)]
    trade_id: Option<Cow<'a, str>>,
    #[serde(rename = "E", default)]
    event_seq: Option<i64>,
    #[serde(rename = "M")]
    match_ns: i64,
    #[serde(default)]
    rpi: Option<bool>,
}

/// KuCoin's trade fields beyond side, price, size and trade id.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct KucoinTradeExtra {
    /// Whether the trade filled a Retail Price Improvement order, which the
    /// recorded `rpiFilter: 0` book never shows. Futures trades send it; spot
    /// trades do not.
    pub(crate) rpi: Option<bool>,
}

impl TradeExtra for KucoinTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![("rpi".to_string(), optional_bool_value(self.rpi))]
    }

    /// Every trade goes out whole, not just RPI ones, so that each keeps its
    /// own match time. One taker order can fill both kinds, and
    /// `AggressorTradeImpulse` groups its fills by that time.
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

pub(crate) fn parse_message(raw: &str) -> Result<ParsedMessage<KucoinTradeExtra>> {
    let env: Envelope<'_> = serde_json::from_str(raw).context("invalid KuCoin websocket JSON")?;

    let message = env.message.and_then(raw_str);
    if message.as_deref() == Some("welcome") {
        return Ok(ParsedMessage::Welcome {
            ping_interval_ms: env.ping_interval,
        });
    }
    let msg_type = env.msg_type.and_then(raw_str);
    if msg_type.as_deref() == Some("pong") {
        return Ok(ParsedMessage::Control);
    }
    let has_error_code = env
        .code
        .is_some_and(|code| code.get() != "null" && !is_success_code(code));
    if msg_type.as_deref() == Some("error") || env.result == Some(false) || has_error_code {
        let detail = message
            .map(Cow::into_owned)
            .or_else(|| {
                env.error_data.filter(|d| d.get() != "null").map(|d| {
                    raw_str(d)
                        .map(Cow::into_owned)
                        .unwrap_or_else(|| d.get().to_string())
                })
            })
            .unwrap_or_else(|| raw.to_string());
        return Ok(ParsedMessage::Error(detail));
    }
    if env.result == Some(true) {
        return Ok(ParsedMessage::Control);
    }

    let topic_cow = env.topic.and_then(raw_str);
    let Some(topic) = topic_cow.as_deref() else {
        return Ok(ParsedMessage::Control);
    };

    if topic.starts_with("obu.") {
        let data = env
            .data
            .ok_or_else(|| anyhow!("KuCoin {topic} message missing d payload"))?;
        let obu: ObuData<'_> = serde_json::from_str(data.get())
            .with_context(|| format!("invalid KuCoin {topic} payload"))?;
        let dp_raw = env
            .depth
            .filter(|raw| raw.get().trim() != "null")
            .ok_or_else(|| anyhow!("KuCoin {topic} message missing dp field"))?;
        let dp_cow = raw_str(dp_raw);
        let dp_str = dp_cow.as_deref().unwrap_or_else(|| dp_raw.get().trim());
        let (depth, incremental) = match dp_str {
            "1" => (1_u16, false),
            "increment@10ms" => (500_u16, true),
            other => bail!("unsupported KuCoin {topic} depth {other:?}"),
        };
        let kind = env.kind.and_then(raw_str);
        let full = match kind.as_deref() {
            Some("snapshot") => true,
            Some("delta") if incremental => false,
            other => bail!("unsupported KuCoin {topic} message kind {other:?}"),
        };
        let bids = parse_levels(&obu.bids, full)?;
        let asks = parse_levels(&obu.asks, full)?;
        return Ok(ParsedMessage::Obu(ObuUpdate {
            pair: obu.symbol,
            depth,
            incremental,
            full,
            first_update_id: Some(obu.seq_start),
            first_seq: obu.seq_start,
            last_seq: obu.seq_end,
            timestamp_ns: normalize_ns(obu.match_ns),
            event_timestamp_ns: env.publish_ns.map(normalize_ns),
            bids,
            asks,
        }));
    }

    if topic.starts_with("trade.") {
        let data = env
            .data
            .ok_or_else(|| anyhow!("KuCoin {topic} message missing d payload"))?;
        let trade: TradeData<'_> = serde_json::from_str(data.get())
            .with_context(|| format!("invalid KuCoin {topic} payload"))?;
        let side = parse_buy_sell_side("KuCoin", &trade.side)?;
        let price = parse_f64(&trade.price, "KuCoin trade price")?;
        let size = parse_f64(&trade.size, "KuCoin trade size")?;
        let trade_id = trade
            .trade_id
            .map(Cow::into_owned)
            .or_else(|| trade.event_seq.map(|id| id.to_string()))
            .unwrap_or_default();
        return Ok(ParsedMessage::Trades(vec![ParsedTrade {
            pair: trade.symbol,
            side,
            price,
            size,
            trade_id,
            source_sequence: trade.event_seq,
            timestamp_ns: normalize_ns(trade.match_ns),
            event_timestamp_ns: env.publish_ns.map(normalize_ns),
            extra: KucoinTradeExtra { rpi: trade.rpi },
        }]));
    }

    Ok(ParsedMessage::Control)
}

fn parse_levels(raw: &[WsLevel<'_>], drop_zero: bool) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for entry in raw {
        let price_raw = entry
            .price
            .as_deref()
            .ok_or_else(|| anyhow!("KuCoin OBU level missing price"))?;
        let size_raw = entry
            .size
            .as_deref()
            .ok_or_else(|| anyhow!("KuCoin OBU level missing size"))?;
        let price = parse_f64(price_raw, "KuCoin OBU price")?;
        let size = parse_f64(size_raw, "KuCoin OBU size")?;
        if price <= 0.0 || size < 0.0 {
            continue;
        }
        if drop_zero && size == 0.0 {
            continue;
        }
        levels.push(Level { price, size });
    }
    Ok(levels)
}

fn parse_f64(raw: &str, label: &str) -> Result<f64> {
    let value: f64 = raw
        .trim()
        .parse()
        .with_context(|| format!("invalid {label} {raw:?}"))?;
    if !value.is_finite() {
        bail!("non-finite {label} {raw:?}");
    }
    Ok(value)
}

/// KuCoin UTA timestamps (`M` and `P`) are Unix epoch nanoseconds, though
/// older examples occasionally show milliseconds or microseconds. Normalize to
/// nanoseconds defensively.
fn normalize_ns(raw: i64) -> i64 {
    if raw < 10_000_000_000_000 {
        // milliseconds -> nanoseconds
        raw.saturating_mul(1_000_000)
    } else if raw < 10_000_000_000_000_000 {
        // microseconds -> nanoseconds
        raw.saturating_mul(1_000)
    } else {
        raw
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level_events::LevelChange;

    #[test]
    fn parses_welcome_ack_pong_and_error() {
        assert_eq!(
            parse_message(r#"{"sessionId":"abc","message":"welcome","pingInterval":18000}"#)
                .unwrap(),
            ParsedMessage::Welcome {
                ping_interval_ms: Some(18_000)
            }
        );
        assert_eq!(
            parse_message(r#"{"id":"1","result":true}"#).unwrap(),
            ParsedMessage::Control
        );
        assert_eq!(
            parse_message(r#"{"type":"pong","id":"p1","ts":1796658199197277911}"#).unwrap(),
            ParsedMessage::Control
        );
        assert_eq!(
            parse_message(r#"{"id":"1","result":false,"message":"invalid symbol"}"#).unwrap(),
            ParsedMessage::Error("invalid symbol".to_string())
        );
        assert_eq!(
            parse_message(r#"{"id":"1","type":"error","code":404,"data":"topic is invalid"}"#)
                .unwrap(),
            ParsedMessage::Error("topic is invalid".to_string())
        );
        assert_eq!(
            parse_message(r#"{"id":"1","code":400001,"message":"rate limit exceeded"}"#).unwrap(),
            ParsedMessage::Error("rate limit exceeded".to_string())
        );
        assert_eq!(
            parse_message(r#"{"id":"1","code":"200000"}"#).unwrap(),
            ParsedMessage::Control
        );
        assert_eq!(
            parse_message(r#"{"id":"1","code":null,"result":true}"#).unwrap(),
            ParsedMessage::Control
        );
    }

    #[test]
    fn parses_spot_and_futures_obu_snapshot_and_delta() {
        let snap = r#"{
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "snapshot",
            "P": 1796658183076127700,
            "d": {
                "s": "BTC-USDT",
                "M": 1796658183067000000,
                "O": 42321755864,
                "C": 42321755864,
                "b": [["47682.4", "0.25"], ["47682.0", "0"]],
                "a": [["47682.5", "0.5"]]
            }
        }"#;
        let ParsedMessage::Obu(obu) = parse_message(snap).unwrap() else {
            panic!("expected obu");
        };
        assert!(obu.full);
        assert_eq!(obu.pair, "BTC-USDT");
        assert_eq!(obu.first_seq, 42321755864);
        assert_eq!(obu.last_seq, 42321755864);
        assert_eq!(obu.timestamp_ns, 1_796_658_183_067_000_000);
        assert_eq!(obu.event_timestamp_ns, Some(1_796_658_183_076_127_700));
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 47682.4,
                size: 0.25
            }]
        );
        assert_eq!(
            obu.asks,
            vec![Level {
                price: 47682.5,
                size: 0.5
            }]
        );

        let delta = r#"{
            "T": "obu.FUTURES",
            "dp": "increment@10ms",
            "t": "delta",
            "P": 1796658181361294000,
            "d": {
                "s": "XBTUSDTM",
                "M": 1796658181360000000,
                "O": 1751220938084,
                "C": 1751220938165,
                "b": [["47667.5", "0"]],
                "a": [["47670.6", "11"]]
            }
        }"#;
        let ParsedMessage::Obu(obu) = parse_message(delta).unwrap() else {
            panic!("expected obu");
        };
        assert!(!obu.full);
        assert!(obu.incremental);
        assert_eq!(obu.depth, 500);
        assert_eq!(obu.pair, "XBTUSDTM");
        assert_eq!(obu.first_seq, 1751220938084);
        assert_eq!(obu.last_seq, 1751220938165);
        assert_eq!(
            obu.into_changes(),
            vec![
                LevelChange {
                    side: Side::Buy,
                    price: 47667.5,
                    size: 0.0,
                },
                LevelChange {
                    side: Side::Sell,
                    price: 47670.6,
                    size: 11.0,
                },
            ]
        );

        let bbo = r#"{
            "T": "obu.SPOT",
            "dp": "1",
            "t": "snapshot",
            "P": 1796658183076127700,
            "d": {
                "s": "BTC-USDT",
                "M": 1796658183075000000,
                "O": 42321755900,
                "C": 42321755900,
                "b": [["47682.4", "0.5"]],
                "a": [["47682.5", "0.75"]]
            }
        }"#;
        let ParsedMessage::Obu(obu) = parse_message(bbo).unwrap() else {
            panic!("expected obu bbo");
        };
        assert!(obu.full);
        assert!(!obu.incremental);
        assert_eq!(obu.depth, 1);
        assert_eq!(obu.first_seq, 42321755900);
        assert_eq!(obu.last_seq, 42321755900);
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 47682.4,
                size: 0.5
            }]
        );
        assert_eq!(
            obu.asks,
            vec![Level {
                price: 47682.5,
                size: 0.75
            }]
        );
    }

    #[test]
    fn parses_spot_and_futures_trades() {
        let spot_trade = r#"{
            "T": "trade.SPOT",
            "P": 1796658166955291621,
            "d": {
                "E": 25713189193138176,
                "M": 1796658166953000000,
                "S": "buy",
                "p": "47744.6",
                "q": "0.00002889",
                "s": "BTC-USDT",
                "ti": "25713189193138176"
            }
        }"#;
        let ParsedMessage::Trades(trades) = parse_message(spot_trade).unwrap() else {
            panic!("expected trade");
        };
        assert_eq!(trades.len(), 1);
        let trade = &trades[0];
        assert_eq!(trade.pair, "BTC-USDT");
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.price, 47744.6);
        assert_eq!(trade.size, 0.00002889);
        assert_eq!(trade.trade_id, "25713189193138176");
        assert_eq!(trade.source_sequence, Some(25713189193138176));
        assert_eq!(trade.timestamp_ns, 1_796_658_166_953_000_000);
        assert_eq!(trade.event_timestamp_ns, Some(1_796_658_166_955_291_621));
        assert_eq!(trade.extra, KucoinTradeExtra { rpi: None });

        let fut_trade = r#"{
            "T": "trade.FUTURES",
            "P": 1796658168058621623,
            "d": {
                "p": "47730.8",
                "q": "7",
                "s": "XBTUSDTM",
                "S": "sell",
                "E": 1960544761735,
                "ti": "1960544761735",
                "rpi": false,
                "M": 1796658168057000000
            }
        }"#;
        let ParsedMessage::Trades(trades) = parse_message(fut_trade).unwrap() else {
            panic!("expected trade");
        };
        assert_eq!(trades.len(), 1);
        let trade = &trades[0];
        assert_eq!(trade.pair, "XBTUSDTM");
        assert_eq!(trade.side, Side::Sell);
        assert_eq!(trade.price, 47730.8);
        assert_eq!(trade.size, 7.0);
        assert_eq!(trade.trade_id, "1960544761735");
        assert_eq!(trade.source_sequence, Some(1960544761735));
        assert_eq!(trade.extra, KucoinTradeExtra { rpi: Some(false) });

        // A live XBTUSDTM trade that filled a Retail Price Improvement order.
        let rpi_trade = r#"{
            "T": "trade.FUTURES",
            "P": 1796669026185449771,
            "d": {
                "p": "47876.6",
                "q": "145",
                "s": "XBTUSDTM",
                "S": "buy",
                "E": 1960580990649,
                "ti": "1960580990649",
                "rpi": true,
                "M": 1796669026175000000
            }
        }"#;
        let ParsedMessage::Trades(trades) = parse_message(rpi_trade).unwrap() else {
            panic!("expected trade");
        };
        assert_eq!(trades[0].extra, KucoinTradeExtra { rpi: Some(true) });
        assert_eq!(
            trades[0].extra.clone().avro_fields(),
            vec![(
                "rpi".to_string(),
                Value::Union(1, Box::new(Value::Boolean(true)))
            )]
        );
    }
}
