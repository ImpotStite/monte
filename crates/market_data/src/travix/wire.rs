//! Wire-message decoding, FNV-1a64 book checksum, and Avro encoding for Travix
//! public WebSocket market data.

use crate::level_events::{LevelPayload, TradeExtra};
use crate::recorder_common::{
    json_scalar_to_string, optional_long_value, optional_value, parse_decimal_f64,
};
use anyhow::Result;
use apache_avro::types::Value;
use serde::Deserialize;
use std::collections::BTreeMap;

pub(crate) const VENUE: &str = "Travix";
pub(crate) const DEFAULT_CHECKSUM_DEPTH: usize = 20;

#[derive(Clone, Debug)]
pub(crate) struct TravixTradeExtra {
    pub(crate) taker_is_long: bool,
}

impl TradeExtra for TravixTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![(
            "takerIsLong".to_string(),
            Value::Boolean(self.taker_is_long),
        )]
    }
}

pub(crate) type TravixPayload = LevelPayload<TravixTradeExtra>;

/// Normalize a decimal string for Travix's FNV-1a64 checksum: trim whitespace,
/// strip leading zeros before the integer part, and strip trailing zeros after
/// the decimal point (matching `x()` in the Travix web client).
pub(crate) fn normalize_checksum_decimal(raw: &str) -> String {
    let trimmed = raw.trim();
    let (neg, rest) = match trimmed.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, trimmed),
    };
    let (int_raw, frac_raw) = rest.split_once('.').unwrap_or((rest, ""));
    let int_part = int_raw.trim_start_matches('0');
    let int_part = if int_part.is_empty() { "0" } else { int_part };
    let frac_part = frac_raw.trim_end_matches('0');
    if int_part == "0" && frac_part.is_empty() {
        return "0".to_string();
    }
    let sign = if neg { "-" } else { "" };
    if frac_part.is_empty() {
        format!("{sign}{int_part}")
    } else {
        format!("{sign}{int_part}.{frac_part}")
    }
}

/// Compute Travix's FNV-1a 64-bit checksum over the top `depth` bids (descending)
/// and asks (ascending): `bids|<p>:<q>;...|asks|<p>:<q>;...`.
pub(crate) fn compute_fnv1a64_checksum(
    bids: &BTreeMap<u64, (String, String)>,
    asks: &BTreeMap<u64, (String, String)>,
    depth: usize,
) -> String {
    let depth = if depth == 0 {
        DEFAULT_CHECKSUM_DEPTH
    } else {
        depth
    };
    let mut payload = String::with_capacity(256);
    payload.push_str("bids|");
    for (p, q) in bids.values().rev().take(depth) {
        payload.push_str(&normalize_checksum_decimal(p));
        payload.push(':');
        payload.push_str(&normalize_checksum_decimal(q));
        payload.push(';');
    }
    payload.push_str("|asks|");
    for (p, q) in asks.values().take(depth) {
        payload.push_str(&normalize_checksum_decimal(p));
        payload.push(':');
        payload.push_str(&normalize_checksum_decimal(q));
        payload.push(';');
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in payload.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    format!("{hash:016x}")
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_avro_event(
    sequence_number: i64,
    source_sequence: Option<i64>,
    book_epoch: Option<String>,
    checksum: Option<String>,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    symbol: &str,
    pair_id: i64,
    payload: TravixPayload,
) -> Value {
    let event_type = payload.event_type();
    Value::Record(vec![
        ("eventType".to_string(), event_type),
        ("sequenceNumber".to_string(), Value::Long(sequence_number)),
        (
            "sourceSequence".to_string(),
            optional_long_value(source_sequence),
        ),
        (
            "bookEpoch".to_string(),
            optional_value(book_epoch.map(Value::String)),
        ),
        (
            "checksum".to_string(),
            optional_value(checksum.map(Value::String)),
        ),
        ("timestampNs".to_string(), Value::Long(timestamp_ns)),
        (
            "receivedTimestampNs".to_string(),
            Value::Long(received_timestamp_ns),
        ),
        ("symbol".to_string(), Value::String(symbol.to_string())),
        ("pairId".to_string(), Value::Long(pair_id)),
        ("payload".to_string(), payload.to_avro()),
    ])
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsEnvelope {
    #[serde(rename = "type")]
    pub(crate) msg_type: String,
    #[serde(default)]
    pub(crate) channel: Option<String>,
    #[serde(default)]
    pub(crate) event: Option<String>,
    #[serde(default)]
    pub(crate) sequence: Option<i64>,
    #[serde(default)]
    pub(crate) sequence_raw: Option<String>,
    #[serde(default)]
    pub(crate) book_epoch: Option<String>,
    #[serde(default)]
    pub(crate) checksum: Option<String>,
    #[serde(default)]
    pub(crate) checksum_depth: Option<usize>,
    #[serde(default)]
    pub(crate) checksum_algorithm: Option<String>,
    #[serde(default, alias = "isSnapshot")]
    pub(crate) is_snapshot: Option<bool>,
    #[serde(default)]
    pub(crate) contents: Option<serde_json::Value>,
    #[serde(default)]
    pub(crate) code: Option<i64>,
    #[serde(default)]
    pub(crate) message: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct OrderbookContents {
    #[serde(default)]
    pub(crate) bids: Vec<WireLevel>,
    #[serde(default)]
    pub(crate) asks: Vec<WireLevel>,
    #[serde(default)]
    pub(crate) sequence: Option<i64>,
    #[serde(default)]
    pub(crate) sequence_raw: Option<String>,
    #[serde(default)]
    pub(crate) book_epoch: Option<String>,
    #[serde(default)]
    pub(crate) checksum: Option<String>,
    #[serde(default)]
    pub(crate) checksum_depth: Option<usize>,
    #[serde(default)]
    pub(crate) checksum_algorithm: Option<String>,
    #[serde(default, alias = "isSnapshot")]
    pub(crate) is_snapshot: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum WireLevel {
    Tuple(String, String),
    Object {
        price: String,
        #[serde(alias = "qty")]
        quantity: String,
    },
}

pub(crate) fn parse_raw_levels(levels: &[WireLevel]) -> Result<Vec<(String, String, f64, f64)>> {
    levels
        .iter()
        .map(|level| {
            let (raw_p, raw_q) = match level {
                WireLevel::Tuple(p, q) => (p, q),
                WireLevel::Object { price, quantity } => (price, quantity),
            };
            let price = parse_decimal_f64(VENUE, raw_p, "level price")?;
            let size = parse_decimal_f64(VENUE, raw_q, "level quantity")?;
            Ok((raw_p.clone(), raw_q.clone(), price, size))
        })
        .collect()
}

#[derive(Debug, Deserialize)]
pub(crate) struct TradeItem {
    pub(crate) price: String,
    #[serde(alias = "qty")]
    pub(crate) quantity: String,
    #[serde(default, alias = "is_buy")]
    pub(crate) taker_is_long: Option<bool>,
    #[serde(default, alias = "time")]
    pub(crate) timestamp: Option<serde_json::Value>,
    #[serde(default, alias = "id")]
    pub(crate) trade_id: Option<serde_json::Value>,
}

impl TradeItem {
    pub(crate) fn timestamp_ms(&self) -> Option<i64> {
        let val = self.timestamp.as_ref()?;
        match val {
            serde_json::Value::Number(n) => n.as_i64(),
            serde_json::Value::String(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        }
    }

    pub(crate) fn trade_id_str(&self) -> String {
        self.trade_id
            .as_ref()
            .filter(|v| !v.is_null())
            .map(json_scalar_to_string)
            .unwrap_or_default()
    }
}
