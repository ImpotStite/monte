//! Wire-format parsing for Gate v4 public WebSocket messages (`spot.obu`,
//! `futures.obu`, `spot.trades`, `futures.trades`).

use crate::level_events::Level;
use crate::recorder_common::{WsLevel, parse_decimal_f64, raw_field, raw_str, timestamp_ms_to_ns};
use crate::sequenced_obu::{ObuUpdate, ParsedMessage, ParsedTrade};
use anyhow::{Context, Result, anyhow, bail};
use monte_core::Side;
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Deserialize)]
struct WsEnvelope<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    channel: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    event: Option<&'a RawValue>,
    #[serde(default)]
    time_us: Option<i64>,
    #[serde(default)]
    time_ms: Option<i64>,
    #[serde(default)]
    time: Option<i64>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    error: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    result: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsObuResult<'a> {
    #[serde(default)]
    t_us: Option<i64>,
    #[serde(default)]
    t: Option<i64>,
    #[serde(default)]
    full: bool,
    s: String,
    #[serde(rename = "U", default)]
    first_u: Option<i64>,
    u: i64,
    #[serde(default, borrow)]
    b: Vec<WsLevel<'a>>,
    #[serde(default, borrow)]
    a: Vec<WsLevel<'a>>,
}

#[derive(Deserialize)]
struct WsSpotTrade {
    id: i64,
    currency_pair: String,
    side: String,
    amount: String,
    price: String,
    #[serde(default)]
    create_time_us: Option<i64>,
    #[serde(default)]
    create_time_ms: Option<String>,
    #[serde(default)]
    create_time: Option<i64>,
}

#[derive(Deserialize)]
struct WsFuturesTrade {
    id: i64,
    contract: String,
    /// Positive for buyer-initiated trades, negative for seller-initiated trades.
    size: f64,
    price: String,
    #[serde(default)]
    create_time_us: Option<i64>,
    #[serde(default)]
    create_time_ms: Option<i64>,
    #[serde(default)]
    create_time: Option<i64>,
}

/// Convert a positive Unix microsecond timestamp to nanoseconds.
pub(crate) fn timestamp_us_to_ns(us: i64) -> Result<i64> {
    if us <= 0 {
        bail!("non-positive Gate microsecond timestamp {us}");
    }
    crate::recorder_common::timestamp_us_to_ns("Gate", us)
}

/// Convert a Unix second timestamp to nanoseconds.
fn timestamp_s_to_ns(s: i64) -> Result<i64> {
    if s <= 0 {
        bail!("non-positive Gate second timestamp {s}");
    }
    s.checked_mul(1_000_000_000)
        .ok_or_else(|| anyhow!("Gate second timestamp overflow: {s}"))
}

/// Parse Gate spot's `create_time_ms` string such as `"1796596669369.134000"`
/// into Unix epoch nanoseconds without floating-point precision loss.
pub(crate) fn parse_fractional_ms_to_ns(raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    let (ms_str, frac_str) = trimmed.split_once('.').unwrap_or((trimmed, ""));
    let ms: i64 = ms_str
        .parse()
        .with_context(|| format!("invalid Gate create_time_ms {raw:?}"))?;
    if ms <= 0 {
        bail!("non-positive Gate create_time_ms {raw:?}");
    }
    let base_ns = timestamp_ms_to_ns("Gate", ms)?;
    if frac_str.is_empty() {
        return Ok(base_ns);
    }
    if !frac_str.bytes().all(|b| b.is_ascii_digit()) {
        bail!("invalid Gate create_time_ms fraction in {raw:?}");
    }
    // Fractional part of a millisecond -> up to 6 digits of nanoseconds.
    let mut sub_ns: i64 = 0;
    let mut scale: i64 = 100_000;
    for byte in frac_str.bytes().take(6) {
        sub_ns += i64::from(byte - b'0') * scale;
        scale /= 10;
    }
    base_ns
        .checked_add(sub_ns)
        .ok_or_else(|| anyhow!("Gate create_time_ms overflow: {raw:?}"))
}

/// Extract the native pair from Gate's OBU stream name `ob.<PAIR>.<DEPTH>`.
pub(crate) fn pair_from_obu_stream(stream: &str) -> Result<&str> {
    let rest = stream
        .strip_prefix("ob.")
        .ok_or_else(|| anyhow!("unexpected Gate OBU stream name {stream:?}"))?;
    let (pair, _depth) = rest
        .rsplit_once('.')
        .ok_or_else(|| anyhow!("unexpected Gate OBU stream name {stream:?}"))?;
    if pair.is_empty() {
        bail!("empty Gate OBU pair in {stream:?}");
    }
    Ok(pair)
}

fn parse_levels(raw: &[WsLevel<'_>], field: &str) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for entry in raw {
        let price_raw = entry
            .price
            .as_deref()
            .ok_or_else(|| anyhow!("Gate {field} missing price"))?;
        let size_raw = entry
            .size
            .as_deref()
            .ok_or_else(|| anyhow!("Gate {field} missing size"))?;
        let price = parse_decimal_f64("Gate", price_raw, field)?;
        let size = parse_decimal_f64("Gate", size_raw, field)?;
        if !price.is_finite() || price <= 0.0 {
            bail!("Gate {field} price must be positive, got {price}");
        }
        if !size.is_finite() || size < 0.0 {
            bail!("Gate {field} size must be non-negative, got {size}");
        }
        levels.push(Level { price, size });
    }
    Ok(levels)
}

fn optional_envelope_timestamp_ns(env: &WsEnvelope<'_>) -> Result<Option<i64>> {
    if let Some(us) = env.time_us {
        return Ok(Some(timestamp_us_to_ns(us)?));
    }
    if let Some(ms) = env.time_ms {
        return Ok(Some(timestamp_ms_to_ns("Gate", ms)?));
    }
    if let Some(s) = env.time {
        return Ok(Some(timestamp_s_to_ns(s)?));
    }
    Ok(None)
}

fn require_envelope_timestamp_ns(event_timestamp_ns: Option<i64>) -> Result<i64> {
    event_timestamp_ns.ok_or_else(|| anyhow!("Gate message missing timestamp fields"))
}

/// Parse one Gate v4 WebSocket text frame.
pub(crate) fn parse_message(text: &str) -> Result<ParsedMessage> {
    let env: WsEnvelope<'_> =
        serde_json::from_str(text).context("failed to parse Gate websocket envelope")?;
    if let Some(error) = env.error {
        if error.get() != "null" {
            return Ok(ParsedMessage::Error(error.get().to_string()));
        }
    }
    let Some(channel_raw) = env.channel else {
        return Ok(ParsedMessage::Control);
    };
    let channel_cow = raw_str(channel_raw);
    let channel = channel_cow.as_deref().unwrap_or("");
    let event_cow = env.event.and_then(raw_str);
    let event = event_cow.as_deref();

    // Control frames: subscribe/unsubscribe acks, pong, etc.
    if matches!(event, Some("subscribe" | "unsubscribe" | "pong"))
        || matches!(channel, "spot.pong" | "futures.pong")
    {
        return Ok(ParsedMessage::Control);
    }
    // Only handle update frames (note: Gate spot.obu's initial full snapshot
    // may omit the top-level `event` field).
    if let Some(ev) = event {
        if ev != "update" {
            return Ok(ParsedMessage::Control);
        }
    }
    let Some(result) = env.result else {
        return Ok(ParsedMessage::Control);
    };
    let event_timestamp_ns = optional_envelope_timestamp_ns(&env)?;

    match channel {
        "spot.obu" | "futures.obu" => {
            let obu: WsObuResult<'_> = serde_json::from_str(result.get())
                .with_context(|| format!("failed to parse Gate {channel} payload"))?;
            let pair = pair_from_obu_stream(&obu.s)?.to_string();
            let depth = obu
                .s
                .rsplit_once('.')
                .and_then(|(_, d)| d.parse::<u16>().ok())
                .unwrap_or(50);
            let timestamp_ns = if let Some(us) = obu.t_us {
                timestamp_us_to_ns(us)?
            } else if let Some(ms) = obu.t {
                timestamp_ms_to_ns("Gate", ms)?
            } else {
                require_envelope_timestamp_ns(event_timestamp_ns)?
            };
            let bids = parse_levels(&obu.b, "bid")?;
            let asks = parse_levels(&obu.a, "ask")?;
            Ok(ParsedMessage::Obu(ObuUpdate {
                pair,
                depth,
                incremental: true,
                full: obu.full,
                first_update_id: obu.first_u,
                first_seq: obu.first_u.unwrap_or(obu.u),
                last_seq: obu.u,
                timestamp_ns,
                event_timestamp_ns,
                bids,
                asks,
            }))
        }
        "spot.trades" => {
            let trade: WsSpotTrade = serde_json::from_str(result.get())
                .context("failed to parse Gate spot.trades payload")?;
            let side = match trade.side.as_str() {
                "buy" => Side::Buy,
                "sell" => Side::Sell,
                other => bail!("unexpected Gate spot trade side {other:?}"),
            };
            let price = parse_decimal_f64("Gate", &trade.price, "trade price")?;
            let size = parse_decimal_f64("Gate", &trade.amount, "trade amount")?;
            let timestamp_ns = if let Some(us) = trade.create_time_us {
                timestamp_us_to_ns(us)?
            } else if let Some(ms_str) = trade.create_time_ms.as_deref() {
                parse_fractional_ms_to_ns(ms_str)?
            } else if let Some(s) = trade.create_time {
                timestamp_s_to_ns(s)?
            } else {
                require_envelope_timestamp_ns(event_timestamp_ns)?
            };
            Ok(ParsedMessage::Trades(vec![ParsedTrade {
                pair: trade.currency_pair,
                timestamp_ns,
                event_timestamp_ns,
                side,
                price,
                size,
                trade_id: trade.id.to_string(),
                source_sequence: None,
                extra: (),
            }]))
        }
        "futures.trades" => {
            let trades: Vec<WsFuturesTrade> = serde_json::from_str(result.get())
                .context("failed to parse Gate futures.trades payload")?;
            let mut parsed = Vec::with_capacity(trades.len());
            for trade in trades {
                if !trade.size.is_finite() {
                    bail!("non-finite Gate futures trade size {}", trade.size);
                }
                let side = if trade.size >= 0.0 {
                    Side::Buy
                } else {
                    Side::Sell
                };
                let size = trade.size.abs();
                let price = parse_decimal_f64("Gate", &trade.price, "trade price")?;
                let timestamp_ns = if let Some(us) = trade.create_time_us {
                    timestamp_us_to_ns(us)?
                } else if let Some(ms) = trade.create_time_ms {
                    timestamp_ms_to_ns("Gate", ms)?
                } else if let Some(s) = trade.create_time {
                    timestamp_s_to_ns(s)?
                } else {
                    require_envelope_timestamp_ns(event_timestamp_ns)?
                };
                parsed.push(ParsedTrade {
                    pair: trade.contract,
                    timestamp_ns,
                    event_timestamp_ns,
                    side,
                    price,
                    size,
                    trade_id: trade.id.to_string(),
                    source_sequence: None,
                    extra: (),
                });
            }
            Ok(ParsedMessage::Trades(parsed))
        }
        _ => Ok(ParsedMessage::Control),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_spot_obu_snapshot_without_event_field() {
        let raw = r#"{"channel":"spot.obu","result":{"t":1796596669151,"t_us":1796596669151192,"full":true,"s":"ob.BTC_USDT.50","u":42499527040,"b":[["45818.8","0.0071"]],"a":[["45819.0","0.25"]]}}"#;
        let ParsedMessage::Obu(obu) = parse_message(raw).unwrap() else {
            panic!("expected OBU");
        };
        assert_eq!(obu.pair, "BTC_USDT");
        assert!(obu.full);
        assert_eq!(obu.first_seq, 42499527040);
        assert_eq!(obu.last_seq, 42499527040);
        assert_eq!(obu.timestamp_ns, 1_796_596_669_151_192_000);
        assert_eq!(obu.event_timestamp_ns, None);
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 45818.8,
                size: 0.0071
            }]
        );
        assert_eq!(
            obu.asks,
            vec![Level {
                price: 45819.0,
                size: 0.25
            }]
        );
    }

    #[test]
    fn parses_obu_incremental_with_missing_sides() {
        let raw = r#"{"channel":"spot.obu","event":"update","time_ms":1796596669173,"time_us":1796596669173709,"result":{"t":1796596669173,"t_us":1796596669173220,"s":"ob.BTC_USDT.50","u":42499527062,"U":42499527041}}"#;
        let ParsedMessage::Obu(obu) = parse_message(raw).unwrap() else {
            panic!("expected OBU");
        };
        assert!(!obu.full);
        assert_eq!(obu.first_seq, 42499527041);
        assert_eq!(obu.last_seq, 42499527062);
        assert_eq!(obu.timestamp_ns, 1_796_596_669_173_220_000);
        assert_eq!(obu.event_timestamp_ns, Some(1_796_596_669_173_709_000));
        assert!(obu.bids.is_empty());
        assert!(obu.asks.is_empty());
    }

    #[test]
    fn parses_spot_and_futures_trades_with_microsecond_timestamps() {
        let spot_raw = r#"{"channel":"spot.trades","event":"update","result":{"amount":"0.485337","create_time":1796596669,"create_time_ms":"1796596669369.134000","create_time_us":1796596669369134,"currency_pair":"BTC_USDT","id":239102381,"price":"45818.9","side":"buy"},"time":1796596669,"time_ms":1796596669369,"time_us":1796596669369480}"#;
        let ParsedMessage::Trades(trades) = parse_message(spot_raw).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].pair, "BTC_USDT");
        assert_eq!(trades[0].side, Side::Buy);
        assert_eq!(trades[0].price, 45818.9);
        assert_eq!(trades[0].size, 0.485337);
        assert_eq!(trades[0].trade_id, "239102381");
        assert_eq!(trades[0].timestamp_ns, 1_796_596_669_369_134_000);
        assert_eq!(
            trades[0].event_timestamp_ns,
            Some(1_796_596_669_369_480_000)
        );

        let futures_raw = r#"{"time":1796596674,"time_ms":1796596674074,"time_us":1796596674074312,"channel":"futures.trades","event":"update","result":[{"id":925559321,"size":-16,"create_time":1796596674,"create_time_ms":1796596674073,"price":"45775.4","contract":"BTC_USDT","create_time_us":1796596674073966},{"id":925559322,"size":4,"create_time":1796596674,"create_time_ms":1796596674074,"price":"45775.5","contract":"BTC_USDT"}]}"#;
        let ParsedMessage::Trades(trades) = parse_message(futures_raw).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(trades.len(), 2);
        assert_eq!(trades[0].side, Side::Sell);
        assert_eq!(trades[0].size, 16.0);
        assert_eq!(trades[0].timestamp_ns, 1_796_596_674_073_966_000);
        assert_eq!(
            trades[0].event_timestamp_ns,
            Some(1_796_596_674_074_312_000)
        );
        assert_eq!(trades[1].side, Side::Buy);
        assert_eq!(trades[1].size, 4.0);
        assert_eq!(trades[1].timestamp_ns, 1_796_596_674_074_000_000);
        assert_eq!(
            trades[1].event_timestamp_ns,
            Some(1_796_596_674_074_312_000)
        );
    }

    #[test]
    fn parses_fractional_ms_fallback() {
        assert_eq!(
            parse_fractional_ms_to_ns("1796596669369.134000").unwrap(),
            1_796_596_669_369_134_000
        );
        assert_eq!(
            parse_fractional_ms_to_ns("1796596669369").unwrap(),
            1_796_596_669_369_000_000
        );
        assert!(parse_fractional_ms_to_ns("0.500").is_err());
        assert!(parse_fractional_ms_to_ns("-10.500").is_err());
        assert!(parse_fractional_ms_to_ns("1796596669369.134000xyz").is_err());
    }

    #[test]
    fn detects_venue_error_frame() {
        let err_raw = r#"{"channel":"spot.obu","event":"subscribe","error":{"code":2,"message":"invalid pair"}}"#;
        assert!(matches!(
            parse_message(err_raw).unwrap(),
            ParsedMessage::Error(_)
        ));
    }
}
