//! Tardis Avro event types and encoding into `tardis_market_event.avsc`.

use crate::level_events::{Level, LevelChange};
use apache_avro::types::Value;
use monte_core::Side;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TardisSide {
    Buy,
    Sell,
    Unknown,
}

impl TardisSide {
    pub(crate) fn from_csv(raw: &str) -> Self {
        match raw.trim() {
            "bid" | "buy" | "Bid" | "Buy" | "B" => Self::Buy,
            "ask" | "sell" | "Ask" | "Sell" | "S" => Self::Sell,
            _ => Self::Unknown,
        }
    }

    pub(crate) fn to_side(self) -> Option<Side> {
        match self {
            Self::Buy => Some(Side::Buy),
            Self::Sell => Some(Side::Sell),
            Self::Unknown => None,
        }
    }

    fn avro_enum(self) -> Value {
        match self {
            Self::Buy => Value::Enum(1, "Buy".to_owned()),
            Self::Sell => Value::Enum(2, "Sell".to_owned()),
            Self::Unknown => Value::Enum(3, "Unknown".to_owned()),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum TardisPayload {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        trade_id: Option<String>,
        side: TardisSide,
        price: f64,
        size: f64,
    },
    Bbo {
        bid_price: Option<f64>,
        bid_size: Option<f64>,
        ask_price: Option<f64>,
        ask_size: Option<f64>,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct TardisEvent {
    pub(crate) timestamp_ns: i64,
    pub(crate) received_timestamp_ns: i64,
    pub(crate) exchange: String,
    pub(crate) symbol: String,
    pub(crate) payload: TardisPayload,
}

impl TardisEvent {
    /// Tie-breaker ordering when events share the exact same receive timestamp:
    /// Snapshot (0) < L2Update (1) < Bbo (2) < Trade (3).
    pub(crate) fn sort_rank(&self) -> u8 {
        match self.payload {
            TardisPayload::Snapshot { .. } => 0,
            TardisPayload::L2Update { .. } => 1,
            TardisPayload::Bbo { .. } => 2,
            TardisPayload::Trade { .. } => 3,
        }
    }

    pub(crate) fn to_avro(&self, sequence_number: i64) -> Value {
        let (event_type, payload) = match &self.payload {
            TardisPayload::Snapshot { bids, asks } => (
                Value::Enum(1, "Snapshot".to_owned()),
                Value::Union(
                    0,
                    Box::new(Value::Record(vec![
                        (
                            "bids".to_owned(),
                            Value::Array(bids.iter().map(level_to_avro).collect()),
                        ),
                        (
                            "asks".to_owned(),
                            Value::Array(asks.iter().map(level_to_avro).collect()),
                        ),
                    ])),
                ),
            ),
            TardisPayload::L2Update { changes } => (
                Value::Enum(2, "L2Update".to_owned()),
                Value::Union(
                    1,
                    Box::new(Value::Record(vec![(
                        "changes".to_owned(),
                        Value::Array(changes.iter().map(change_to_avro).collect()),
                    )])),
                ),
            ),
            TardisPayload::Trade {
                trade_id,
                side,
                price,
                size,
            } => (
                Value::Enum(3, "Trade".to_owned()),
                Value::Union(
                    2,
                    Box::new(Value::Record(vec![
                        (
                            "tradeId".to_owned(),
                            opt_string_to_avro(trade_id.as_deref()),
                        ),
                        ("side".to_owned(), side.avro_enum()),
                        ("price".to_owned(), Value::Double(*price)),
                        ("size".to_owned(), Value::Double(*size)),
                    ])),
                ),
            ),
            TardisPayload::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            } => (
                Value::Enum(4, "Bbo".to_owned()),
                Value::Union(
                    3,
                    Box::new(Value::Record(vec![
                        ("bidPrice".to_owned(), opt_double_to_avro(*bid_price)),
                        ("bidSize".to_owned(), opt_double_to_avro(*bid_size)),
                        ("askPrice".to_owned(), opt_double_to_avro(*ask_price)),
                        ("askSize".to_owned(), opt_double_to_avro(*ask_size)),
                    ])),
                ),
            ),
        };

        Value::Record(vec![
            ("eventType".to_owned(), event_type),
            ("sequenceNumber".to_owned(), Value::Long(sequence_number)),
            ("timestampNs".to_owned(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_owned(),
                Value::Long(self.received_timestamp_ns),
            ),
            ("exchange".to_owned(), Value::String(self.exchange.clone())),
            ("symbol".to_owned(), Value::String(self.symbol.clone())),
            ("payload".to_owned(), payload),
        ])
    }
}

fn level_to_avro(level: &Level) -> Value {
    Value::Record(vec![
        ("price".to_owned(), Value::Double(level.price)),
        ("size".to_owned(), Value::Double(level.size)),
    ])
}

fn change_to_avro(change: &LevelChange) -> Value {
    let side = match change.side {
        Side::Buy => TardisSide::Buy,
        Side::Sell => TardisSide::Sell,
    };
    Value::Record(vec![
        ("side".to_owned(), side.avro_enum()),
        ("price".to_owned(), Value::Double(change.price)),
        ("size".to_owned(), Value::Double(change.size)),
    ])
}

fn opt_string_to_avro(value: Option<&str>) -> Value {
    match value {
        Some(text) if !text.is_empty() => Value::Union(1, Box::new(Value::String(text.to_owned()))),
        _ => Value::Union(0, Box::new(Value::Null)),
    }
}

fn opt_double_to_avro(value: Option<f64>) -> Value {
    match value {
        Some(v) if v.is_finite() => Value::Union(1, Box::new(Value::Double(v))),
        _ => Value::Union(0, Box::new(Value::Null)),
    }
}
