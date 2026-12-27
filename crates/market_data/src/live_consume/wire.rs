//! A live envelope as it comes off the wire, parsed straight from its bytes.
//!
//! Building a `serde_json::Value` tree first and then reading it costs about
//! three times as much as the parse itself, and an update parsed out of a
//! tree is parsed twice. So the header goes into a typed struct, each
//! `MarketDataUpdate` (what the on-chain recorders send) deserializes
//! directly, and so does each flat book delta, trade, and book snapshot (what
//! the exchange recorders send), in one pass ([`OnePassUpdate`]). Only other
//! update kinds and spellings are buffered into a `Value` for the
//! field-by-field parser in the parent module.
use super::normalized_token;
use monte_core::Side;
use monte_engine::MarketDataUpdate;
use serde::Deserialize;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;
use serde_json::{Map, Value as JsonValue};
use std::borrow::Cow;
use std::fmt;

#[derive(Deserialize)]
pub(super) struct WireSource {
    #[serde(default)]
    pub book_rows: Vec<super::bitget::BookRow>,
    #[serde(default, deserialize_with = "opt_non_negative_u64")]
    pub source_sequence: Option<u64>,
}

fn opt_non_negative_u64<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    struct OptNonNegU64;
    impl<'de> Visitor<'de> for OptNonNegU64 {
        type Value = Option<u64>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a non-negative integer, decimal string, or null")
        }
        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(u64::try_from(v).ok())
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            let trimmed = v.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if let Ok(u) = trimmed.parse::<u64>() {
                return Ok(Some(u));
            }
            if let Ok(i) = trimmed.parse::<i64>() {
                return Ok(u64::try_from(i).ok());
            }
            Err(de::Error::custom(format!("invalid source_sequence {v:?}")))
        }
    }
    deserializer.deserialize_any(OptNonNegU64)
}

/// An envelope's header, with its updates as `U`: `Vec<WireUpdate>` to parse
/// them, `IgnoredAny` to skip them. Every field is optional so a heartbeat,
/// which may carry no header, still parses; the caller requires what it needs.
#[derive(Deserialize)]
pub(super) struct WireEnvelope<U> {
    #[serde(default)]
    pub packet_type: Option<String>,
    #[serde(default)]
    pub exchange: Option<String>,
    #[serde(default)]
    pub instrument: Option<String>,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub market_type: Option<String>,
    #[serde(default)]
    pub feed_id: Option<String>,
    #[serde(default, deserialize_with = "loose_u64")]
    pub publisher_sequence: Option<u64>,
    #[serde(default)]
    pub publisher_session_id: Option<String>,
    #[serde(default, deserialize_with = "loose_u64")]
    pub event_ts_ns: Option<u64>,
    #[serde(default, deserialize_with = "loose_u64")]
    pub received_ts_ns: Option<u64>,
    #[serde(default, deserialize_with = "loose_u64")]
    pub normalized_ts_ns: Option<u64>,
    #[serde(default, deserialize_with = "loose_u64")]
    pub published_ts_ns: Option<u64>,
    #[serde(default)]
    pub source: Option<WireSource>,
    #[serde(default = "Option::default")]
    pub updates: Option<U>,
}

impl<U> WireEnvelope<U> {
    /// The same envelope with its updates as `V`.
    pub fn map_updates<V>(self, map: impl FnOnce(U) -> V) -> WireEnvelope<V> {
        WireEnvelope {
            packet_type: self.packet_type,
            exchange: self.exchange,
            instrument: self.instrument,
            channel: self.channel,
            market_type: self.market_type,
            feed_id: self.feed_id,
            publisher_sequence: self.publisher_sequence,
            publisher_session_id: self.publisher_session_id,
            event_ts_ns: self.event_ts_ns,
            received_ts_ns: self.received_ts_ns,
            normalized_ts_ns: self.normalized_ts_ns,
            published_ts_ns: self.published_ts_ns,
            source: self.source,
            updates: self.updates.map(map),
        }
    }

    pub fn is_heartbeat(&self) -> bool {
        self.packet_type
            .as_deref()
            .is_some_and(|packet_type| normalized_token(packet_type) == "heartbeat")
    }
}

/// One entry of an envelope's `updates`.
pub(super) enum WireUpdate {
    /// A `MarketDataUpdate` sent whole, parsed without an intermediate tree.
    Update(Box<MarketDataUpdate>),
    /// A book delta, trade, or book snapshot in the flat shape the exchange
    /// recorders send, parsed without an intermediate tree.
    Flat(FlatUpdate),
    /// Any other update kind, for the field-by-field parser.
    Legacy(JsonValue),
}

/// The flat update shapes exchange recorders publish, which are nearly every
/// update on the live stream:
///
/// - `{"price", "qty_after", "side", "type": "BookDelta"}`, with optional
///   `qty_before` and `level`.
/// - `{"price", "quantity", "side", "trade_id", "trade_ts_ns", "type": "Trade"}` with optional ID and time.
/// - `{"asks", "bids", "type": "BookSnapshot"}`, each level `{"price", "quantity"}` with an optional `order_count`.
/// - `{"type": "RowBoundary"}`.
///
/// Only an update in exactly this shape parses here: plain JSON numbers,
/// `type` and `side` spelled as above in any case, and no other field. Any
/// other spelling the field-by-field parser accepts (aliases, numbers sent as
/// strings, `null`s, a repeated key) goes to it instead, rebuilt from the same
/// bytes, so both paths always agree.
///
/// [`FlatUpdate::Status`] and [`FlatUpdate::Scalar`] are exceptions: only the
/// hand-written reader in `canonical` produces them. On the serde path they go
/// to the field-by-field parser, which produces the same normalized updates and
/// ends any pending run of deltas without flagging non-canonical external
/// spellings as unexpected fallbacks.
pub(super) enum FlatUpdate {
    BookDelta {
        side: Side,
        price: f64,
        qty_before: Option<f64>,
        qty_after: f64,
        level: Option<u64>,
    },
    Trade {
        side: Side,
        price: f64,
        quantity: f64,
        parsed_trade_id: Option<crate::trade_order::TradeText>,
        trade_ts_ns: Option<i64>,
    },
    BookSnapshot {
        bids: Vec<FlatLevel>,
        asks: Vec<FlatLevel>,
    },
    /// `{"key", "type": "Scalar"}` with optional `"value"` (finite number or `null`).
    Scalar {
        key: String,
        value: Option<f64>,
    },
    /// `{"message", "type": "Status"}`. Gives no `MarketDataUpdate` itself,
    /// but ends any pending run of `BookDelta`s.
    Status,
    /// Gives no `MarketDataUpdate` itself, but ends any pending run of
    /// `BookDelta`s, so two archive rows' deltas stay two level batches.
    RowBoundary,
}

/// One level of a flat `BookSnapshot`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FlatLevel {
    pub price: f64,
    pub quantity: f64,
    #[serde(default)]
    pub order_count: Option<u64>,
}

impl<'de> Deserialize<'de> for WireUpdate {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(WireUpdateVisitor)
    }
}

struct WireUpdateVisitor;

impl<'de> Visitor<'de> for WireUpdateVisitor {
    type Value = WireUpdate;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a market data update object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<WireUpdate, A::Error> {
        let mut fields = RawFields::default();
        let Some(first_key) = map.next_key::<RawKey<'de>>()? else {
            return Ok(WireUpdate::Legacy(JsonValue::Object(Map::new())));
        };
        let first_value: &'de RawValue = map.next_value()?;
        // Publishers write `type` first, so a `MarketDataUpdate` is known
        // before its body is read and goes straight to its own type. An
        // update in any other order still parses, through the legacy path.
        if first_key.as_str() == "type" && is_market_data_update(first_value) {
            return market_data_update(map);
        }
        fields.insert(first_key, first_value);
        while let Some(key) = map.next_key::<RawKey<'de>>()? {
            let value: &'de RawValue = map.next_value()?;
            fields.insert(key, value);
        }
        match fields.typed().and_then(TypedFields::flat) {
            Some(flat) => Ok(WireUpdate::Flat(flat)),
            None => fields
                .into_object()
                .map(WireUpdate::Legacy)
                .map_err(de::Error::custom),
        }
    }
}

/// The rest of a `MarketDataUpdate` entry, after its leading `type`.
fn market_data_update<'de, A: MapAccess<'de>>(mut map: A) -> Result<WireUpdate, A::Error> {
    let mut update = None;
    while let Some(key) = map.next_key::<UpdateKey>()? {
        match key {
            UpdateKey::Update => update = Some(map.next_value::<MarketDataUpdate>()?),
            UpdateKey::Other => {
                map.next_value::<IgnoredAny>()?;
            }
        }
    }
    update
        .map(|update| WireUpdate::Update(Box::new(update)))
        .ok_or_else(|| de::Error::custom("MarketDataUpdate is missing its update"))
}

/// One entry of an envelope's `updates` read in a single pass, for the
/// updates nearly every envelope carries.
///
/// [`WireUpdate`] holds each field as raw text until it knows the update's
/// shape, then parses it: every byte is read twice, which for a book snapshot
/// of tens of thousands of levels is most of the parse. This reads each field
/// of a flat shape straight into its type instead. Anything that is not a
/// `MarketDataUpdate` or exactly a flat shape, including a field of the wrong
/// type, is an error, and the caller parses the envelope again as
/// [`WireUpdate`], so the result is always what that parse gives.
pub(super) struct OnePassUpdate(pub WireUpdate);

impl<'de> Deserialize<'de> for OnePassUpdate {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(OnePassUpdateVisitor)
    }
}

struct OnePassUpdateVisitor;

impl<'de> Visitor<'de> for OnePassUpdateVisitor {
    type Value = OnePassUpdate;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a flat market data update object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<OnePassUpdate, A::Error> {
        let mut fields = TypedFields::default();
        let Some(first_key) = map.next_key::<RawKey<'de>>()? else {
            return Err(de::Error::custom("not a flat update"));
        };
        if first_key.as_str() == "type" {
            let kind = map.next_value::<WireStr<'de>>()?.0;
            if is_market_data_update_kind(&kind) {
                return market_data_update(map).map(OnePassUpdate);
            }
            fields.kind = Some(kind);
        } else {
            fields.read(first_key, &mut map)?;
        }
        while let Some(key) = map.next_key::<RawKey<'de>>()? {
            fields.read(key, &mut map)?;
        }
        fields
            .flat()
            .map(|flat| OnePassUpdate(WireUpdate::Flat(flat)))
            .ok_or_else(|| de::Error::custom("not a flat update"))
    }
}

/// A JSON string, borrowed unless it has escapes.
struct WireStr<'de>(Cow<'de, str>);

impl<'de> Deserialize<'de> for WireStr<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StrVisitor;
        impl<'de> Visitor<'de> for StrVisitor {
            type Value = WireStr<'de>;
            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string")
            }
            fn visit_borrowed_str<E: de::Error>(self, value: &'de str) -> Result<WireStr<'de>, E> {
                Ok(WireStr(Cow::Borrowed(value)))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<WireStr<'de>, E> {
                Ok(WireStr(Cow::Owned(value.to_owned())))
            }
            fn visit_string<E: de::Error>(self, value: String) -> Result<WireStr<'de>, E> {
                Ok(WireStr(Cow::Owned(value)))
            }
        }
        deserializer.deserialize_str(StrVisitor)
    }
}

fn is_market_data_update(value: &RawValue) -> bool {
    raw_str(value).is_some_and(|kind| is_market_data_update_kind(&kind))
}

fn is_market_data_update_kind(kind: &str) -> bool {
    kind.eq_ignore_ascii_case("MarketDataUpdate") || normalized_token(kind) == "marketdataupdate"
}

/// A JSON string's contents, borrowed unless it has escapes; `None` for any
/// other JSON value.
fn raw_str(value: &RawValue) -> Option<Cow<'_, str>> {
    serde_json::from_str::<&str>(value.get())
        .map(Cow::Borrowed)
        .or_else(|_| serde_json::from_str::<String>(value.get()).map(Cow::Owned))
        .ok()
}

/// A plain JSON number. A string, `null`, or anything else is `None`.
fn raw_f64(value: &RawValue) -> Option<f64> {
    serde_json::from_str(value.get()).ok()
}

/// A plain JSON non-negative integer. A float, string, `null`, or anything
/// else is `None`.
fn raw_u64(value: &RawValue) -> Option<u64> {
    serde_json::from_str(value.get()).ok()
}

fn side_token(side: &str) -> Option<Side> {
    if ["buy", "bid", "b"]
        .iter()
        .any(|token| side.eq_ignore_ascii_case(token))
    {
        Some(Side::Buy)
    } else if ["sell", "ask", "a"]
        .iter()
        .any(|token| side.eq_ignore_ascii_case(token))
    {
        Some(Side::Sell)
    } else {
        None
    }
}

/// A value of any type that deserializes from JSON, or `None`.
fn raw_json<'de, T: Deserialize<'de>>(value: &'de RawValue) -> Option<T> {
    serde_json::from_str(value.get()).ok()
}

/// Parses a present field with `parse`: `Some(None)` when absent, `None`
/// when present but not what `parse` reads.
fn raw_field<'de, T>(
    value: Option<&'de RawValue>,
    parse: impl FnOnce(&'de RawValue) -> Option<T>,
) -> Option<Option<T>> {
    match value {
        Some(value) => parse(value).map(Some),
        None => Some(None),
    }
}

fn checked_levels(levels: Vec<FlatLevel>) -> Option<Vec<FlatLevel>> {
    // An `order_count` beyond `u32` is an error the field-by-field parser
    // reports.
    levels
        .iter()
        .all(|level| {
            level
                .order_count
                .is_none_or(|count| u32::try_from(count).is_ok())
        })
        .then_some(levels)
}

/// An update's fields as their raw JSON text, read once. A repeated key keeps
/// its last value, as a `serde_json::Map` does.
#[derive(Default)]
struct RawFields<'de> {
    kind: Option<&'de RawValue>,
    price: Option<&'de RawValue>,
    side: Option<&'de RawValue>,
    qty_after: Option<&'de RawValue>,
    qty_before: Option<&'de RawValue>,
    quantity: Option<&'de RawValue>,
    level: Option<&'de RawValue>,
    trade_id: Option<&'de RawValue>,
    trade_ts_ns: Option<&'de RawValue>,
    bids: Option<&'de RawValue>,
    asks: Option<&'de RawValue>,
    other: Vec<(String, &'de RawValue)>,
}

impl<'de> RawFields<'de> {
    fn insert(&mut self, key: RawKey<'de>, value: &'de RawValue) {
        let slot = match key.as_str() {
            "type" => &mut self.kind,
            "price" => &mut self.price,
            "side" => &mut self.side,
            "qty_after" => &mut self.qty_after,
            "qty_before" => &mut self.qty_before,
            "quantity" => &mut self.quantity,
            "level" => &mut self.level,
            "trade_id" => &mut self.trade_id,
            "trade_ts_ns" => &mut self.trade_ts_ns,
            "bids" => &mut self.bids,
            "asks" => &mut self.asks,
            _ => {
                self.other.push((key.into_owned(), value));
                return;
            }
        };
        *slot = Some(value);
    }

    fn known(&self) -> [(&'static str, Option<&'de RawValue>); 11] {
        [
            ("type", self.kind),
            ("price", self.price),
            ("side", self.side),
            ("qty_after", self.qty_after),
            ("qty_before", self.qty_before),
            ("quantity", self.quantity),
            ("level", self.level),
            ("trade_id", self.trade_id),
            ("trade_ts_ns", self.trade_ts_ns),
            ("bids", self.bids),
            ("asks", self.asks),
        ]
    }

    /// Every known field parsed to the type its flat shape reads, or `None`
    /// if any field is unknown or not of that type, which no flat shape takes.
    fn typed(&self) -> Option<TypedFields<'de>> {
        if !self.other.is_empty() {
            return None;
        }
        Some(TypedFields {
            kind: raw_field(self.kind, raw_str)?,
            price: raw_field(self.price, raw_f64)?,
            side: raw_field(self.side, raw_str)?,
            qty_after: raw_field(self.qty_after, raw_f64)?,
            qty_before: raw_field(self.qty_before, raw_f64)?,
            quantity: raw_field(self.quantity, raw_f64)?,
            level: raw_field(self.level, raw_u64)?,
            trade_id: self.trade_id.is_some(),
            trade_ts_ns: raw_field(self.trade_ts_ns, raw_json)?,
            parsed_trade_id: self
                .trade_id
                .and_then(raw_str)
                .map(|s| crate::trade_order::TradeText::from_str_inline(&s)),
            bids: raw_field(self.bids, raw_json)?,
            asks: raw_field(self.asks, raw_json)?,
        })
    }

    /// The update as the `Value` object the field-by-field parser reads,
    /// built from the same bytes.
    fn into_object(self) -> serde_json::Result<JsonValue> {
        let mut object = Map::new();
        for (name, value) in self.known() {
            if let Some(value) = value {
                object.insert(name.to_owned(), serde_json::from_str(value.get())?);
            }
        }
        for (name, value) in self.other {
            object.insert(name, serde_json::from_str(value.get())?);
        }
        Ok(JsonValue::Object(object))
    }
}

/// An update's known fields, each parsed to the type a flat shape reads it as.
#[derive(Default)]
struct TypedFields<'de> {
    kind: Option<Cow<'de, str>>,
    price: Option<f64>,
    side: Option<Cow<'de, str>>,
    qty_after: Option<f64>,
    qty_before: Option<f64>,
    quantity: Option<f64>,
    level: Option<u64>,
    trade_id: bool,
    trade_ts_ns: Option<i64>,
    parsed_trade_id: Option<crate::trade_order::TradeText>,
    bids: Option<Vec<FlatLevel>>,
    asks: Option<Vec<FlatLevel>>,
}

struct WireTradeId(Option<crate::trade_order::TradeText>);

impl<'de> Deserialize<'de> for WireTradeId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TradeIdVisitor;
        impl<'de> Visitor<'de> for TradeIdVisitor {
            type Value = WireTradeId;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any JSON trade_id value")
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(WireTradeId(Some(
                    crate::trade_order::TradeText::from_str_inline(value),
                )))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(WireTradeId(None))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(WireTradeId(None))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(WireTradeId(None))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(WireTradeId(None))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(WireTradeId(None))
            }
            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(WireTradeId(None))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(WireTradeId(None))
            }
        }
        deserializer.deserialize_any(TradeIdVisitor)
    }
}

impl<'de> TypedFields<'de> {
    /// Reads `key`'s value straight into its type. An unknown key, or a
    /// value not of the type a flat shape reads, is an error.
    fn read<A: MapAccess<'de>>(&mut self, key: RawKey<'de>, map: &mut A) -> Result<(), A::Error> {
        match key.as_str() {
            "type" => self.kind = Some(map.next_value::<WireStr<'de>>()?.0),
            "price" => self.price = Some(map.next_value()?),
            "side" => self.side = Some(map.next_value::<WireStr<'de>>()?.0),
            "qty_after" => self.qty_after = Some(map.next_value()?),
            "qty_before" => self.qty_before = Some(map.next_value()?),
            "quantity" => self.quantity = Some(map.next_value()?),
            "level" => self.level = Some(map.next_value()?),
            "trade_ts_ns" => self.trade_ts_ns = Some(map.next_value()?),
            "trade_id" => {
                self.parsed_trade_id = map.next_value::<WireTradeId>()?.0;
                self.trade_id = true;
            }
            "bids" => self.bids = Some(map.next_value()?),
            "asks" => self.asks = Some(map.next_value()?),
            _ => return Err(de::Error::custom("not a flat update field")),
        }
        Ok(())
    }

    /// The update, if it is exactly one of the [`FlatUpdate`] shapes.
    fn flat(self) -> Option<FlatUpdate> {
        let kind = self.kind.as_deref()?;
        let present = [
            ("type", true),
            ("price", self.price.is_some()),
            ("side", self.side.is_some()),
            ("qty_after", self.qty_after.is_some()),
            ("qty_before", self.qty_before.is_some()),
            ("quantity", self.quantity.is_some()),
            ("level", self.level.is_some()),
            ("trade_id", self.trade_id),
            ("trade_ts_ns", self.trade_ts_ns.is_some()),
            ("bids", self.bids.is_some()),
            ("asks", self.asks.is_some()),
        ];
        // Only the fields `allowed` names may be present.
        let only = |allowed: &[&str]| {
            present
                .iter()
                .all(|(name, present)| !present || allowed.contains(name))
        };
        if kind.eq_ignore_ascii_case("BookDelta") {
            if !only(&["type", "price", "side", "qty_after", "qty_before", "level"]) {
                return None;
            }
            Some(FlatUpdate::BookDelta {
                side: side_token(self.side.as_deref()?)?,
                price: self.price?,
                qty_before: self.qty_before,
                qty_after: self.qty_after?,
                level: self.level,
            })
        } else if kind.eq_ignore_ascii_case("Trade") {
            if !only(&[
                "type",
                "price",
                "side",
                "quantity",
                "trade_id",
                "trade_ts_ns",
            ]) {
                return None;
            }
            Some(FlatUpdate::Trade {
                side: side_token(self.side.as_deref()?)?,
                price: self.price?,
                quantity: self.quantity?,
                parsed_trade_id: self.parsed_trade_id,
                trade_ts_ns: self.trade_ts_ns,
            })
        } else if kind.eq_ignore_ascii_case("RowBoundary") {
            only(&["type"]).then_some(FlatUpdate::RowBoundary)
        } else if kind.eq_ignore_ascii_case("BookSnapshot") {
            if !only(&["type", "bids", "asks"]) {
                return None;
            }
            Some(FlatUpdate::BookSnapshot {
                bids: checked_levels(self.bids?)?,
                asks: checked_levels(self.asks?)?,
            })
        } else {
            None
        }
    }
}

/// A field name, borrowed from the payload unless it has escapes.
enum RawKey<'de> {
    Borrowed(&'de str),
    Owned(String),
}

impl RawKey<'_> {
    fn as_str(&self) -> &str {
        match self {
            RawKey::Borrowed(key) => key,
            RawKey::Owned(key) => key,
        }
    }

    fn into_owned(self) -> String {
        match self {
            RawKey::Borrowed(key) => key.to_owned(),
            RawKey::Owned(key) => key,
        }
    }
}

impl<'de> Deserialize<'de> for RawKey<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = RawKey<'de>;
            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a field name")
            }
            fn visit_borrowed_str<E: de::Error>(self, key: &'de str) -> Result<RawKey<'de>, E> {
                Ok(RawKey::Borrowed(key))
            }
            fn visit_str<E: de::Error>(self, key: &str) -> Result<RawKey<'de>, E> {
                Ok(RawKey::Owned(key.to_owned()))
            }
            fn visit_string<E: de::Error>(self, key: String) -> Result<RawKey<'de>, E> {
                Ok(RawKey::Owned(key))
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}

/// A key of a `MarketDataUpdate` entry, matched without allocating.
enum UpdateKey {
    Update,
    Other,
}

impl<'de> Deserialize<'de> for UpdateKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl Visitor<'_> for KeyVisitor {
            type Value = UpdateKey;
            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a field name")
            }
            fn visit_str<E: de::Error>(self, key: &str) -> Result<UpdateKey, E> {
                Ok(if key == "update" {
                    UpdateKey::Update
                } else {
                    UpdateKey::Other
                })
            }
        }
        deserializer.deserialize_identifier(KeyVisitor)
    }
}

/// An unsigned integer sent as a JSON number or a decimal string, as the
/// field-by-field parser has always accepted. A field that is present must
/// hold one; `null` is an error, not a missing value.
fn loose_u64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    struct LooseU64;
    impl Visitor<'_> for LooseU64 {
        type Value = u64;
        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("an unsigned integer or a decimal string")
        }
        fn visit_u64<E: de::Error>(self, value: u64) -> Result<u64, E> {
            Ok(value)
        }
        fn visit_i64<E: de::Error>(self, value: i64) -> Result<u64, E> {
            u64::try_from(value).map_err(|_| E::custom(format!("{value} is not a u64")))
        }
        fn visit_str<E: de::Error>(self, value: &str) -> Result<u64, E> {
            value
                .parse()
                .map_err(|_| E::custom(format!("invalid u64 {value}")))
        }
    }
    deserializer.deserialize_any(LooseU64).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_flat(update: &str) -> bool {
        matches!(
            serde_json::from_str::<WireUpdate>(update).unwrap(),
            WireUpdate::Flat(_)
        )
    }

    /// What the exchange recorders send takes the typed path; anything the
    /// field-by-field parser reads differently or rejects does not.
    #[test]
    fn only_the_exact_flat_shapes_skip_the_value_tree() {
        for update in [
            r#"{"price":60338.51,"qty_after":0.0,"side":"buy","type":"BookDelta"}"#,
            r#"{"type":"BookDelta","side":"Ask","price":1,"qty_after":2,"qty_before":3,"level":4}"#,
            r#"{"price":1.0,"quantity":2.0,"side":"sell","trade_id":"9","type":"Trade"}"#,
            r#"{"asks":[{"price":1.0,"quantity":2.0,"order_count":1}],"bids":[],"type":"BookSnapshot"}"#,
            r#"{"type":"RowBoundary"}"#,
            r#"{"type":"rowboundary"}"#,
        ] {
            assert!(is_flat(update), "{update}");
        }
        for update in [
            r#"{"price":1.0,"qtyAfter":2.0,"side":"buy","type":"BookDelta"}"#,
            r#"{"price":"1.0","qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
            r#"{"price":1.0,"qty_after":2.0,"qty_before":null,"side":"buy","type":"BookDelta"}"#,
            r#"{"price":1.0,"qty_after":2.0,"level":1.5,"side":"buy","type":"BookDelta"}"#,
            r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"book_delta"}"#,
            r#"{"price":1.0,"qty_after":2.0,"side":"buy","venue":"x","type":"BookDelta"}"#,
            r#"{"price":1.0,"quantity":2.0,"side":"buy","level":1,"type":"Trade"}"#,
            r#"{"asks":[{"px":1.0,"quantity":2.0}],"bids":[],"type":"BookSnapshot"}"#,
            r#"{"asks":[{"price":1.0,"quantity":2.0,"order_count":4294967296}],"bids":[],"type":"BookSnapshot"}"#,
            r#"{"asks":[],"bids":[],"recorder":true,"type":"BookSnapshot"}"#,
            r#"{"type":"Status"}"#,
            r#"{"type":"row_boundary"}"#,
            r#"{"type":"RowBoundary","message":"x"}"#,
        ] {
            assert!(!is_flat(update), "{update}");
        }
    }

    /// A repeated key keeps its last value, as the `serde_json::Map` the
    /// field-by-field parser reads does.
    #[test]
    fn a_repeated_key_keeps_its_last_value() {
        let update = serde_json::from_str::<WireUpdate>(
            r#"{"price":1.0,"price":3.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        )
        .unwrap();
        assert!(matches!(
            update,
            WireUpdate::Flat(FlatUpdate::BookDelta { price, .. }) if price == 3.0
        ));
        let WireUpdate::Legacy(value) = serde_json::from_str::<WireUpdate>(
            r#"{"price":1.0,"venue":"x","venue":"y","type":"BookDelta"}"#,
        )
        .unwrap() else {
            panic!("an unknown key must leave the flat path");
        };
        assert_eq!(value["venue"], "y");
        assert_eq!(value["price"], 1.0);
    }
}
