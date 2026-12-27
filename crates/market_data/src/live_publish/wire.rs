//! An envelope as it goes on the wire, less its `published_ts_ns`, which
//! [`super::EnvelopeBody`] appends as the envelope is written to the socket.
//!
//! Every part serializes straight from the recorder's own types, borrowing
//! its strings: no `serde_json::Value`, no owned keys, no intermediate
//! vectors. Building one `serde_json::Map` per update, and per snapshot
//! level, made allocation most of the cost of an envelope. The bytes are the
//! ones those maps wrote, keys in the same sorted order.
use super::{LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate, LiveSide};
use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::ser::{CompactFormatter, Formatter as _};
use std::fmt::{self, Display, Write as _};

/// The serialized parts of a market's envelopes that never change: every
/// field before `publisher_sequence`, and those between it and
/// `event_ts_ns`. Built once per market, so each envelope writes only its
/// sequence, timestamps, source, and updates.
#[derive(Clone, Debug)]
pub(super) struct Header {
    /// `{"schema_version":1,...,"publisher_sequence":`
    before_sequence: Vec<u8>,
    /// `,"publisher_session_id":...,"event_ts_ns":`
    before_event_ts: Vec<u8>,
}

impl Header {
    pub(super) fn new(meta: &LiveEnvelopeMeta) -> Self {
        let mut before_sequence = br#"{"schema_version":1,"feed_id":"#.to_vec();
        json(&mut before_sequence, &Collect(FeedId(meta)));
        before_sequence.extend_from_slice(br#","exchange":"#);
        json(&mut before_sequence, &Collect(Upper(&meta.exchange)));
        before_sequence.extend_from_slice(br#","instrument":"#);
        json(&mut before_sequence, &meta.instrument);
        before_sequence.extend_from_slice(br#","market_type":"#);
        json(&mut before_sequence, &meta.market_type);
        before_sequence.extend_from_slice(br#","channel":"#);
        json(&mut before_sequence, &meta.channel);
        before_sequence.extend_from_slice(br#","publisher_sequence":"#);
        let mut before_event_ts = br#","publisher_session_id":"#.to_vec();
        json(&mut before_event_ts, &meta.publisher_session_id);
        before_event_ts.extend_from_slice(br#","packet_type":"Data","event_ts_ns":"#);
        Self {
            before_sequence,
            before_event_ts,
        }
    }
}

/// What changes from one envelope to the next.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Fields {
    pub publisher_sequence: u64,
    pub event_ts_ns: u64,
    pub received_ts_ns: u64,
    pub normalized_ts_ns: u64,
    pub source_sequence: Option<i64>,
}

impl From<&LiveEnvelopeMeta> for Fields {
    fn from(meta: &LiveEnvelopeMeta) -> Self {
        Self {
            publisher_sequence: meta.publisher_sequence,
            event_ts_ns: meta.event_ts_ns,
            received_ts_ns: meta.received_ts_ns,
            normalized_ts_ns: meta.normalized_ts_ns,
            source_sequence: meta.source_sequence,
        }
    }
}

/// Serialize the envelope, less `published_ts_ns`, onto `out`.
pub(super) fn write_envelope(
    header: &Header,
    fields: &Fields,
    updates: &[LiveMarketDataUpdate],
    books: &[super::batch::BookRow],
    out: &mut Vec<u8>,
) -> serde_json::Result<()> {
    use std::io::Write as _;
    out.extend_from_slice(&header.before_sequence);
    // Writing to a `Vec` cannot fail.
    let _ = write!(out, "{}", fields.publisher_sequence);
    out.extend_from_slice(&header.before_event_ts);
    let _ = write!(
        out,
        r#"{},"received_ts_ns":{},"normalized_ts_ns":{},"source":"#,
        fields.event_ts_ns, fields.received_ts_ns, fields.normalized_ts_ns
    );
    serde_json::to_writer(&mut *out, &Source(fields.source_sequence, books))?;
    out.extend_from_slice(br#","updates":"#);
    write_updates(out, updates)?;
    out.push(b'}');
    Ok(())
}

/// Serialize a header field onto `out`. Writing to a `Vec` cannot fail, nor
/// can serializing a string or an optional one.
fn json<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) {
    serde_json::to_writer(out, value).expect("a header field serializes");
}

/// A `Display` value serialized as a JSON string, without building it first.
struct Collect<T>(T);

impl<T: Display> Serialize for Collect<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

/// A string with its ASCII letters in upper case.
struct Upper<'a>(&'a str);

impl Display for Upper<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .chars()
            .try_for_each(|ch| f.write_char(ch.to_ascii_uppercase()))
    }
}

/// [`super::envelope_instrument_id`], then a dot and the channel.
struct FeedId<'a>(&'a LiveEnvelopeMeta);

impl Display for FeedId<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (exchange, instrument) = (self.0.exchange.as_bytes(), self.0.instrument.as_bytes());
        let full_id = instrument.len() > exchange.len()
            && instrument[..exchange.len()].eq_ignore_ascii_case(exchange)
            && instrument[exchange.len()] == b'.';
        if !full_id {
            write!(f, "{}.", Upper(&self.0.exchange))?;
        }
        write!(f, "{}.{}", Upper(&self.0.instrument), self.0.channel)
    }
}

/// Preserve per-row metadata even when multiple frames share an envelope.
struct Source<'a>(Option<i64>, &'a [super::batch::BookRow]);

impl Serialize for Source<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut source = serializer.serialize_map(Some(
            usize::from(self.0.is_some()) + usize::from(!self.1.is_empty()),
        ))?;
        if !self.1.is_empty() {
            source.serialize_entry("book_rows", self.1)?;
        }
        if let Some(sequence) = &self.0 {
            source.serialize_entry("source_sequence", sequence)?;
        }
        source.end()
    }
}

/// Write `updates` as a JSON array, by hand rather than through a
/// `Serializer`: a large diff or book image is thousands of updates, and
/// serializing them key by key cost about twice as much. The bytes are
/// `serde_json`'s: the same keys in the same order, numbers as it writes them
/// (see [`write_f64`]), and strings and `MarketDataUpdate`s through it.
pub(super) fn write_updates(
    out: &mut Vec<u8>,
    updates: &[LiveMarketDataUpdate],
) -> serde_json::Result<()> {
    out.push(b'[');
    for (index, update) in updates.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_update(out, update)?;
    }
    out.push(b']');
    Ok(())
}

/// One update. A `MarketDataUpdate` goes `type` first, so a consumer knows it
/// before reading its body; the hand-written kinds keep their keys sorted.
fn write_update(out: &mut Vec<u8>, update: &LiveMarketDataUpdate) -> serde_json::Result<()> {
    match update {
        LiveMarketDataUpdate::Update(update) => {
            out.extend_from_slice(br#"{"type":"MarketDataUpdate","update":"#);
            serde_json::to_writer(&mut *out, update)?;
            out.push(b'}');
        }
        LiveMarketDataUpdate::BookSnapshot { bids, asks } => {
            out.extend_from_slice(br#"{"asks":"#);
            write_levels(out, asks);
            out.extend_from_slice(br#","bids":"#);
            write_levels(out, bids);
            out.extend_from_slice(br#","type":"BookSnapshot"}"#);
        }
        LiveMarketDataUpdate::BookDelta {
            side,
            price,
            qty_before,
            qty_after,
            level,
        } => {
            out.push(b'{');
            if let Some(level) = level {
                out.extend_from_slice(br#""level":"#);
                write_integer(out, *level);
                out.push(b',');
            }
            out.extend_from_slice(br#""price":"#);
            write_f64(out, *price);
            out.extend_from_slice(br#","qty_after":"#);
            write_f64(out, *qty_after);
            if let Some(qty_before) = qty_before {
                out.extend_from_slice(br#","qty_before":"#);
                write_f64(out, *qty_before);
            }
            write_side(out, *side);
            out.extend_from_slice(br#","type":"BookDelta"}"#);
        }
        LiveMarketDataUpdate::Trade {
            side,
            price,
            quantity,
            trade_id,
        } => {
            out.extend_from_slice(br#"{"price":"#);
            write_f64(out, *price);
            out.extend_from_slice(br#","quantity":"#);
            write_f64(out, *quantity);
            write_side(out, *side);
            if let Some(trade_id) = trade_id {
                out.extend_from_slice(br#","trade_id":"#);
                serde_json::to_writer(&mut *out, trade_id)?;
            }
            out.extend_from_slice(br#","type":"Trade"}"#);
        }
        LiveMarketDataUpdate::TimedTrade {
            side,
            price,
            quantity,
            trade_id,
            trade_ts_ns,
        } => {
            out.extend_from_slice(br#"{"price":"#);
            write_f64(out, *price);
            out.extend_from_slice(br#","quantity":"#);
            write_f64(out, *quantity);
            write_side(out, *side);
            out.extend_from_slice(br#","trade_id":"#);
            serde_json::to_writer(&mut *out, trade_id)?;
            out.extend_from_slice(br#","trade_ts_ns":"#);
            let _ = CompactFormatter.write_i64(out, *trade_ts_ns);
            out.extend_from_slice(br#","type":"Trade"}"#);
        }
        LiveMarketDataUpdate::Scalar { key, value } => {
            out.extend_from_slice(br#"{"key":"#);
            serde_json::to_writer(&mut *out, key)?;
            out.extend_from_slice(br#","type":"Scalar""#);
            if let Some(value) = value {
                out.extend_from_slice(br#","value":"#);
                write_f64(out, *value);
            }
            out.push(b'}');
        }
        LiveMarketDataUpdate::Status { message } => {
            out.extend_from_slice(br#"{"message":"#);
            serde_json::to_writer(&mut *out, message)?;
            out.extend_from_slice(br#","type":"Status"}"#);
        }
        LiveMarketDataUpdate::RowBoundary => out.extend_from_slice(br#"{"type":"RowBoundary"}"#),
    }
    Ok(())
}

fn write_levels(out: &mut Vec<u8>, levels: &[LiveBookLevel]) {
    out.push(b'[');
    for (index, level) in levels.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.push(b'{');
        if let Some(order_count) = &level.order_count {
            out.extend_from_slice(br#""order_count":"#);
            write_integer(out, u64::from(*order_count));
            out.push(b',');
        }
        out.extend_from_slice(br#""price":"#);
        write_f64(out, level.price);
        out.extend_from_slice(br#","quantity":"#);
        write_f64(out, level.quantity);
        out.push(b'}');
    }
    out.push(b']');
}

/// `,"side":"buy"` or `,"side":"sell"`.
fn write_side(out: &mut Vec<u8>, side: LiveSide) {
    out.extend_from_slice(br#","side":""#);
    out.extend_from_slice(side.as_str().as_bytes());
    out.push(b'"');
}

/// A number as `serde_json`'s serializer writes one: `null` unless it is
/// finite, else through the formatter it would use.
fn write_f64(out: &mut Vec<u8>, value: f64) {
    if value.is_finite() {
        // Writing to a `Vec` cannot fail.
        let _ = CompactFormatter.write_f64(out, value);
    } else {
        out.extend_from_slice(b"null");
    }
}

fn write_integer(out: &mut Vec<u8>, value: u64) {
    // Writing to a `Vec` cannot fail.
    let _ = CompactFormatter.write_u64(out, value);
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;
    use monte_feed::{BookUpdate, MultiLevelBookUpdate};
    use rand::{Rng, SeedableRng, rngs::StdRng};

    /// The encoder this module replaced, kept verbatim as the reference.
    mod legacy {
        use super::super::super::*;
        use serde_json::{Value as JsonValue, json};

        pub(super) fn encode(
            meta: LiveEnvelopeMeta,
            updates: Vec<LiveMarketDataUpdate>,
        ) -> Vec<u8> {
            serde_json::to_vec(&wire_envelope(meta, updates)).unwrap()
        }

        /// An envelope as it goes on the wire, less its `published_ts_ns`, which
        /// [`EnvelopeBody`] appends as the envelope is written to the socket. It
        /// serializes straight to bytes: through `serde_json::Value`, a
        /// `MarketDataUpdate` costs ten times as much.
        #[derive(serde::Serialize)]
        struct WireEnvelope {
            schema_version: u32,
            feed_id: String,
            exchange: String,
            instrument: String,
            market_type: Option<String>,
            channel: String,
            publisher_sequence: u64,
            publisher_session_id: String,
            packet_type: &'static str,
            event_ts_ns: u64,
            received_ts_ns: u64,
            normalized_ts_ns: u64,
            source: JsonValue,
            updates: Vec<WireUpdate>,
        }

        #[derive(serde::Serialize)]
        #[serde(untagged)]
        enum WireUpdate {
            Update {
                #[serde(rename = "type")]
                update_type: &'static str,
                update: Box<MarketDataUpdate>,
            },
            Json(JsonValue),
        }

        fn wire_envelope(
            meta: LiveEnvelopeMeta,
            updates: Vec<LiveMarketDataUpdate>,
        ) -> WireEnvelope {
            let mut source = serde_json::Map::new();
            if let Some(source_sequence) = meta.source_sequence {
                source.insert("source_sequence".to_string(), json!(source_sequence));
            }
            let feed_instrument = envelope_instrument_id(&meta.exchange, &meta.instrument);
            WireEnvelope {
                schema_version: 1,
                feed_id: format!("{}.{}", feed_instrument, meta.channel),
                exchange: meta.exchange.to_ascii_uppercase(),
                instrument: meta.instrument,
                market_type: meta.market_type,
                channel: meta.channel,
                publisher_sequence: meta.publisher_sequence,
                publisher_session_id: meta.publisher_session_id,
                packet_type: "Data",
                event_ts_ns: meta.event_ts_ns,
                received_ts_ns: meta.received_ts_ns,
                normalized_ts_ns: meta.normalized_ts_ns,
                source: JsonValue::Object(source),
                updates: updates.into_iter().map(wire_update).collect(),
            }
        }

        fn wire_update(update: LiveMarketDataUpdate) -> WireUpdate {
            let value = match update {
                LiveMarketDataUpdate::Update(update) => {
                    return WireUpdate::Update {
                        update_type: "MarketDataUpdate",
                        update,
                    };
                }
                LiveMarketDataUpdate::BookSnapshot { bids, asks } => json!({
                    "type": "BookSnapshot",
                    "bids": bids.into_iter().map(level_json).collect::<Vec<_>>(),
                    "asks": asks.into_iter().map(level_json).collect::<Vec<_>>(),
                }),
                LiveMarketDataUpdate::BookDelta {
                    side,
                    price,
                    qty_before,
                    qty_after,
                    level,
                } => {
                    let mut value = serde_json::Map::new();
                    value.insert("type".to_string(), json!("BookDelta"));
                    value.insert("side".to_string(), json!(side.as_str()));
                    value.insert("price".to_string(), json!(price));
                    if let Some(qty_before) = qty_before {
                        value.insert("qty_before".to_string(), json!(qty_before));
                    }
                    value.insert("qty_after".to_string(), json!(qty_after));
                    if let Some(level) = level {
                        value.insert("level".to_string(), json!(level));
                    }
                    JsonValue::Object(value)
                }
                LiveMarketDataUpdate::Trade {
                    side,
                    price,
                    quantity,
                    trade_id,
                } => {
                    let mut value = serde_json::Map::new();
                    value.insert("type".to_string(), json!("Trade"));
                    value.insert("side".to_string(), json!(side.as_str()));
                    value.insert("price".to_string(), json!(price));
                    value.insert("quantity".to_string(), json!(quantity));
                    if let Some(trade_id) = trade_id {
                        value.insert("trade_id".to_string(), json!(trade_id));
                    }
                    JsonValue::Object(value)
                }
                LiveMarketDataUpdate::TimedTrade {
                    side,
                    price,
                    quantity,
                    trade_id,
                    trade_ts_ns,
                } => json!({
                    "type":"Trade", "side":side.as_str(), "price":price, "quantity":quantity,
                    "trade_id":trade_id, "trade_ts_ns":trade_ts_ns,
                }),
                LiveMarketDataUpdate::Scalar { key, value } => {
                    let mut map = serde_json::Map::new();
                    map.insert("key".to_string(), json!(key));
                    map.insert("type".to_string(), json!("Scalar"));
                    if let Some(value) = value {
                        map.insert("value".to_string(), json!(value));
                    }
                    JsonValue::Object(map)
                }
                LiveMarketDataUpdate::Status { message } => json!({
                    "type": "Status",
                    "message": message,
                }),
                LiveMarketDataUpdate::RowBoundary => json!({ "type": "RowBoundary" }),
            };
            WireUpdate::Json(value)
        }

        fn level_json(level: LiveBookLevel) -> JsonValue {
            let mut value = json!({ "price": level.price, "quantity": level.quantity });
            if let Some(order_count) = level.order_count {
                value["order_count"] = json!(order_count);
            }
            value
        }
    }

    fn encode(meta: &LiveEnvelopeMeta, updates: &[LiveMarketDataUpdate]) -> Vec<u8> {
        let mut out = Vec::new();
        write_envelope(
            &Header::new(meta),
            &Fields::from(meta),
            updates,
            &[],
            &mut out,
        )
        .unwrap();
        out
    }

    fn float(rng: &mut StdRng) -> f64 {
        match rng.random_range(0..8) {
            0 => 0.0,
            1 => -0.0,
            2 => f64::NAN,
            3 => f64::INFINITY,
            4 => rng.random_range(-1e-9..1e-9),
            5 => rng.random_range(-1e21..1e21),
            6 => (rng.random_range(0..10_000_000) as f64) * 0.01,
            _ => rng.random::<f64>() * 100_000.0,
        }
    }

    fn text(rng: &mut StdRng) -> String {
        const PIECES: [&str; 10] = ["BTC", "usdt", ".", "-", "\"", "\\", "\n", "é", "XYZ", ""];
        (0..rng.random_range(0..5))
            .map(|_| PIECES[rng.random_range(0..PIECES.len())])
            .collect()
    }

    fn side(rng: &mut StdRng) -> LiveSide {
        if rng.random_bool(0.5) {
            LiveSide::Buy
        } else {
            LiveSide::Sell
        }
    }

    fn levels(rng: &mut StdRng) -> Vec<LiveBookLevel> {
        (0..rng.random_range(0..4))
            .map(|_| {
                LiveBookLevel::new(float(rng), float(rng))
                    .with_order_count(rng.random_bool(0.5).then(|| rng.random()))
            })
            .collect()
    }

    fn update(rng: &mut StdRng) -> LiveMarketDataUpdate {
        match rng.random_range(0..7) {
            0 => LiveMarketDataUpdate::BookDelta {
                side: side(rng),
                price: float(rng),
                qty_before: rng.random_bool(0.5).then(|| float(rng)),
                qty_after: float(rng),
                level: rng.random_bool(0.5).then(|| rng.random()),
            },
            1 => LiveMarketDataUpdate::Trade {
                side: side(rng),
                price: float(rng),
                quantity: float(rng),
                trade_id: rng.random_bool(0.5).then(|| text(rng)),
            },
            2 => LiveMarketDataUpdate::BookSnapshot {
                bids: levels(rng),
                asks: levels(rng),
            },
            3 => LiveMarketDataUpdate::Status { message: text(rng) },
            4 => LiveMarketDataUpdate::RowBoundary,
            5 => LiveMarketDataUpdate::Scalar {
                key: text(rng),
                value: rng.random_bool(0.5).then(|| float(rng)),
            },
            _ => {
                let update = BookUpdate::new(
                    11,
                    if rng.random_bool(0.5) {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    float(rng),
                    1.0,
                    2.0,
                )
                .with_level(rng.random_range(0..5));
                live_updates_from_market_data_updates(vec![
                    MarketDataUpdate::multi_level_book_update(
                        "HYPERLIQUID.BTC",
                        MultiLevelBookUpdate::new(11, vec![update]),
                    ),
                ])
                .remove(0)
            }
        }
    }

    fn meta(rng: &mut StdRng) -> LiveEnvelopeMeta {
        const EXCHANGES: [&str; 4] = ["okx", "HYPERLIQUID", "Bybit", ""];
        let exchange = EXCHANGES[rng.random_range(0..EXCHANGES.len())].to_string();
        let instrument = match rng.random_range(0..4) {
            0 => format!("{exchange}.{}", text(rng)),
            1 => format!("{}.{}", exchange.to_ascii_lowercase(), text(rng)),
            2 => exchange.clone(),
            _ => text(rng),
        };
        let mut meta = LiveEnvelopeMeta::new(
            exchange,
            instrument,
            rng.random_range(-5..i64::MAX),
            text(rng),
            rng.random(),
            rng.random(),
        );
        meta.channel = text(rng);
        if rng.random_bool(0.5) {
            meta = meta.with_market_type(text(rng));
        }
        meta.with_source_sequence(rng.random_bool(0.5).then(|| rng.random()))
    }

    /// Every envelope encodes to exactly the bytes the `serde_json::Value`
    /// encoder wrote: same keys, same order, same numbers and escapes.
    #[test]
    fn encodes_the_bytes_the_value_encoder_wrote() {
        let mut rng = StdRng::seed_from_u64(11);
        for _ in 0..2_500 {
            let meta = meta(&mut rng);
            let updates: Vec<_> = (0..rng.random_range(0..4))
                .map(|_| update(&mut rng))
                .collect();
            let expected = legacy::encode(meta.clone(), updates.clone());
            let actual = encode(&meta, &updates);
            assert_eq!(
                String::from_utf8_lossy(&actual),
                String::from_utf8_lossy(&expected),
                "{meta:?} {updates:?}"
            );
        }
    }
}
