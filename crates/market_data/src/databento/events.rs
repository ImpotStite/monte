use crate::live_publish::LiveBookLevel;
use crate::recorder_common::optional_long_value;
use anyhow::{Context, Result};
use apache_avro::types::Value;
use databento::dbn::{
    Action as DbnAction, Cmbp1Msg, MboMsg, Mbp1Msg, Mbp10Msg, Side as DbnSide, TradeMsg,
    UNDEF_PRICE,
};
use monte_core::Side;

#[derive(Clone, Debug)]
pub(super) struct DatabentoBookLevel {
    pub(super) price: f64,
    pub(super) size: f64,
    pub(super) count: i32,
}

impl DatabentoBookLevel {
    fn to_avro(&self) -> Value {
        Value::Record(vec![
            ("price".to_string(), Value::Double(self.price)),
            ("size".to_string(), Value::Double(self.size)),
            ("count".to_string(), Value::Int(self.count)),
        ])
    }
}

#[derive(Clone)]
pub(super) struct DatabentoEvent {
    pub(super) ts_event_ns: i64,
    pub(super) ts_recv_ns: i64,
    pub(super) ts_in_delta: Option<i32>,
    pub(super) publisher_id: i32,
    pub(super) instrument_id: i64,
    pub(super) raw_symbol: String,
    pub(super) source_sequence: Option<i64>,
    pub(super) payload: DatabentoPayload,
}

impl DatabentoEvent {
    pub(super) fn from_mbp1(raw_symbol: &str, msg: &Mbp1Msg) -> Result<Self> {
        let level = &msg.levels[0];
        Ok(Self {
            ts_event_ns: ns_u64_to_i64(msg.hd.ts_event, "ts_event")?,
            ts_recv_ns: ns_u64_to_i64(msg.ts_recv, "ts_recv")?,
            ts_in_delta: Some(msg.ts_in_delta),
            publisher_id: i32::from(msg.hd.publisher_id),
            instrument_id: i64::from(msg.hd.instrument_id),
            raw_symbol: raw_symbol.to_string(),
            source_sequence: Some(i64::from(msg.sequence)),
            payload: DatabentoPayload::Bbo {
                action: dbn_action_code(msg.action()?),
                side: side_from_dbn(msg.side()?),
                event_price: msg.price_f64(),
                event_size: f64::from(msg.size),
                bid_price: level.bid_px_f64(),
                bid_size: f64::from(level.bid_sz),
                bid_count: i32::try_from(level.bid_ct).context("bid count exceeds i32")?,
                ask_price: level.ask_px_f64(),
                ask_size: f64::from(level.ask_sz),
                ask_count: i32::try_from(level.ask_ct).context("ask count exceeds i32")?,
            },
        })
    }

    /// A consolidated top of book. It has no sequence number and no order
    /// counts, which are recorded as absent and zero; the venue holding each
    /// side (`bid_pb`, `ask_pb`) is not recorded.
    pub(super) fn from_cmbp1(raw_symbol: &str, msg: &Cmbp1Msg) -> Result<Self> {
        let level = &msg.levels[0];
        Ok(Self {
            ts_event_ns: ns_u64_to_i64(msg.hd.ts_event, "ts_event")?,
            ts_recv_ns: ns_u64_to_i64(msg.ts_recv, "ts_recv")?,
            ts_in_delta: Some(msg.ts_in_delta),
            publisher_id: i32::from(msg.hd.publisher_id),
            instrument_id: i64::from(msg.hd.instrument_id),
            raw_symbol: raw_symbol.to_string(),
            source_sequence: None,
            payload: DatabentoPayload::Bbo {
                action: dbn_action_code(msg.action()?),
                side: side_from_dbn(msg.side()?),
                event_price: msg.price_f64(),
                event_size: f64::from(msg.size),
                bid_price: level.bid_px_f64(),
                bid_size: f64::from(level.bid_sz),
                bid_count: 0,
                ask_price: level.ask_px_f64(),
                ask_size: f64::from(level.ask_sz),
                ask_count: 0,
            },
        })
    }

    /// A 10-level depth image (`mbp-10`). Empty slots (`UNDEF_PRICE` or zero
    /// size) are omitted so each side carries only populated levels.
    pub(super) fn from_mbp10(raw_symbol: &str, msg: &Mbp10Msg) -> Result<Self> {
        let mut bids = Vec::with_capacity(msg.levels.len());
        let mut asks = Vec::with_capacity(msg.levels.len());
        for level in &msg.levels {
            if level.bid_px != UNDEF_PRICE && level.bid_sz > 0 {
                let price = level.bid_px_f64();
                if price.is_finite() {
                    bids.push(DatabentoBookLevel {
                        price,
                        size: f64::from(level.bid_sz),
                        count: i32::try_from(level.bid_ct).context("bid count exceeds i32")?,
                    });
                }
            }
            if level.ask_px != UNDEF_PRICE && level.ask_sz > 0 {
                let price = level.ask_px_f64();
                if price.is_finite() {
                    asks.push(DatabentoBookLevel {
                        price,
                        size: f64::from(level.ask_sz),
                        count: i32::try_from(level.ask_ct).context("ask count exceeds i32")?,
                    });
                }
            }
        }
        let event_price = if msg.price == UNDEF_PRICE {
            f64::NAN
        } else {
            msg.price_f64()
        };
        Ok(Self {
            ts_event_ns: ns_u64_to_i64(msg.hd.ts_event, "ts_event")?,
            ts_recv_ns: ns_u64_to_i64(msg.ts_recv, "ts_recv")?,
            ts_in_delta: Some(msg.ts_in_delta),
            publisher_id: i32::from(msg.hd.publisher_id),
            instrument_id: i64::from(msg.hd.instrument_id),
            raw_symbol: raw_symbol.to_string(),
            source_sequence: Some(i64::from(msg.sequence)),
            payload: DatabentoPayload::Book {
                action: dbn_action_code(msg.action()?),
                side: side_from_dbn(msg.side()?),
                event_price,
                event_size: f64::from(msg.size),
                bids,
                asks,
            },
        })
    }

    pub(super) fn from_trade(raw_symbol: &str, msg: &TradeMsg) -> Result<Self> {
        Ok(Self {
            ts_event_ns: ns_u64_to_i64(msg.hd.ts_event, "ts_event")?,
            ts_recv_ns: ns_u64_to_i64(msg.ts_recv, "ts_recv")?,
            ts_in_delta: Some(msg.ts_in_delta),
            publisher_id: i32::from(msg.hd.publisher_id),
            instrument_id: i64::from(msg.hd.instrument_id),
            raw_symbol: raw_symbol.to_string(),
            source_sequence: Some(i64::from(msg.sequence)),
            payload: DatabentoPayload::Trade {
                side: side_from_dbn(msg.side()?),
                price: msg.price_f64(),
                size: f64::from(msg.size),
            },
        })
    }

    pub(super) fn from_mbo(raw_symbol: &str, msg: &MboMsg) -> Result<Self> {
        let price = if msg.price == UNDEF_PRICE {
            f64::NAN
        } else {
            msg.price_f64()
        };
        Ok(Self {
            ts_event_ns: ns_u64_to_i64(msg.hd.ts_event, "ts_event")?,
            ts_recv_ns: ns_u64_to_i64(msg.ts_recv, "ts_recv")?,
            ts_in_delta: Some(msg.ts_in_delta),
            publisher_id: i32::from(msg.hd.publisher_id),
            instrument_id: i64::from(msg.hd.instrument_id),
            raw_symbol: raw_symbol.to_string(),
            source_sequence: Some(i64::from(msg.sequence)),
            payload: DatabentoPayload::Mbo {
                action: dbn_action_code(msg.action()?),
                side: side_from_dbn(msg.side()?),
                order_id: msg.order_id.to_string(),
                price,
                size: f64::from(msg.size),
                flags: msg.flags.raw(),
            },
        })
    }

    pub(super) fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = match &self.payload {
            DatabentoPayload::Bbo { .. } => Value::Enum(1, "Bbo".to_string()),
            DatabentoPayload::Trade { .. } => Value::Enum(2, "Trade".to_string()),
            DatabentoPayload::Book { .. } => Value::Enum(3, "Book".to_string()),
            DatabentoPayload::Mbo { .. } => Value::Enum(4, "Mbo".to_string()),
        };
        let payload = match self.payload {
            DatabentoPayload::Bbo {
                action,
                side,
                event_price,
                event_size,
                bid_price,
                bid_size,
                bid_count,
                ask_price,
                ask_size,
                ask_count,
            } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("action".to_string(), Value::String(action)),
                    ("side".to_string(), optional_side_avro_enum(side)),
                    ("eventPrice".to_string(), Value::Double(event_price)),
                    ("eventSize".to_string(), Value::Double(event_size)),
                    ("bidPrice".to_string(), Value::Double(bid_price)),
                    ("bidSize".to_string(), Value::Double(bid_size)),
                    ("bidCount".to_string(), Value::Int(bid_count)),
                    ("askPrice".to_string(), Value::Double(ask_price)),
                    ("askSize".to_string(), Value::Double(ask_size)),
                    ("askCount".to_string(), Value::Int(ask_count)),
                ])),
            ),
            DatabentoPayload::Trade { side, price, size } => Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("side".to_string(), optional_side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                ])),
            ),
            DatabentoPayload::Book {
                action,
                side,
                event_price,
                event_size,
                bids,
                asks,
            } => Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("action".to_string(), Value::String(action)),
                    ("side".to_string(), optional_side_avro_enum(side)),
                    ("eventPrice".to_string(), Value::Double(event_price)),
                    ("eventSize".to_string(), Value::Double(event_size)),
                    (
                        "bids".to_string(),
                        Value::Array(bids.iter().map(DatabentoBookLevel::to_avro).collect()),
                    ),
                    (
                        "asks".to_string(),
                        Value::Array(asks.iter().map(DatabentoBookLevel::to_avro).collect()),
                    ),
                ])),
            ),
            DatabentoPayload::Mbo {
                action,
                side,
                order_id,
                price,
                size,
                flags,
            } => Value::Union(
                3,
                Box::new(Value::Record(vec![
                    ("action".to_string(), Value::String(action)),
                    ("side".to_string(), optional_side_avro_enum(side)),
                    ("orderId".to_string(), Value::String(order_id)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("flags".to_string(), Value::Int(i32::from(flags))),
                ])),
            ),
        };
        let ts_in_delta = match self.ts_in_delta {
            Some(delta) => Value::Union(1, Box::new(Value::Int(delta))),
            None => Value::Union(0, Box::new(Value::Null)),
        };
        Value::Record(vec![
            ("eventType".to_string(), event_type),
            ("sequenceNumber".to_string(), Value::Long(sequence_number)),
            (
                "sourceSequence".to_string(),
                optional_long_value(self.source_sequence),
            ),
            ("tsEventNs".to_string(), Value::Long(self.ts_event_ns)),
            ("tsRecvNs".to_string(), Value::Long(self.ts_recv_ns)),
            ("tsInDelta".to_string(), ts_in_delta),
            ("publisherId".to_string(), Value::Int(self.publisher_id)),
            ("instrumentId".to_string(), Value::Long(self.instrument_id)),
            ("rawSymbol".to_string(), Value::String(self.raw_symbol)),
            ("payload".to_string(), payload),
        ])
    }

    pub(super) fn sort_rank(&self) -> i32 {
        match &self.payload {
            DatabentoPayload::Bbo { .. }
            | DatabentoPayload::Book { .. }
            | DatabentoPayload::Mbo { .. } => 0,
            DatabentoPayload::Trade { .. } => 1,
        }
    }
}

#[derive(Clone)]
pub(super) enum DatabentoPayload {
    Bbo {
        action: String,
        side: Option<Side>,
        event_price: f64,
        event_size: f64,
        bid_price: f64,
        bid_size: f64,
        bid_count: i32,
        ask_price: f64,
        ask_size: f64,
        ask_count: i32,
    },
    Book {
        action: String,
        side: Option<Side>,
        event_price: f64,
        event_size: f64,
        bids: Vec<DatabentoBookLevel>,
        asks: Vec<DatabentoBookLevel>,
    },
    Trade {
        side: Option<Side>,
        price: f64,
        size: f64,
    },
    Mbo {
        action: String,
        side: Option<Side>,
        order_id: String,
        price: f64,
        size: f64,
        flags: u8,
    },
}

pub(super) fn ns_u64_to_i64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).with_context(|| format!("Databento {field} exceeds i64"))
}

pub(super) fn optional_side_avro_enum(side: Option<Side>) -> Value {
    match side {
        Some(Side::Buy) => Value::Enum(1, "Buy".to_string()),
        Some(Side::Sell) => Value::Enum(2, "Sell".to_string()),
        None => Value::Enum(3, "Unknown".to_string()),
    }
}

#[derive(Clone, Copy, Debug)]
struct DatabentoBboSideState {
    bid_price: f64,
    ask_price: f64,
}

#[derive(Clone, Copy, Debug)]
struct DatabentoTradeSideState {
    price: f64,
    side: Side,
}

#[derive(Default)]
pub(crate) struct DatabentoTradeSideInferer {
    bbo: Option<DatabentoBboSideState>,
    last_trade: Option<DatabentoTradeSideState>,
}

impl DatabentoTradeSideInferer {
    pub(crate) fn observe_bbo(&mut self, bid_price: f64, ask_price: f64) {
        if bid_price.is_finite()
            && ask_price.is_finite()
            && bid_price > 0.0
            && ask_price > 0.0
            && bid_price <= ask_price
        {
            self.bbo = Some(DatabentoBboSideState {
                bid_price,
                ask_price,
            });
        }
    }

    pub(crate) fn side_for_trade(&mut self, source_side: Option<Side>, price: f64) -> Option<Side> {
        let side = source_side.or_else(|| self.infer_side(price));
        if let Some(side) = side {
            self.last_trade = Some(DatabentoTradeSideState { price, side });
        }
        side
    }

    fn infer_side(&self, price: f64) -> Option<Side> {
        if !price.is_finite() {
            return None;
        }
        if let Some(bbo) = self.bbo {
            if price >= bbo.ask_price {
                return Some(Side::Buy);
            }
            if price <= bbo.bid_price {
                return Some(Side::Sell);
            }
        }
        if let Some(last_trade) = self.last_trade {
            if price > last_trade.price {
                return Some(Side::Buy);
            }
            if price < last_trade.price {
                return Some(Side::Sell);
            }
            return Some(last_trade.side);
        }
        self.bbo.map(|bbo| {
            if price >= (bbo.bid_price + bbo.ask_price) / 2.0 {
                Side::Buy
            } else {
                Side::Sell
            }
        })
    }
}

/// Whether a trade archived with `publisher_id` is the market data of an
/// instrument recorded from `dataset`. Live publishing and replay both ask.
pub(crate) fn carries_trade(dataset: &monte_venues::databento::Dataset, publisher_id: i32) -> bool {
    u16::try_from(publisher_id).is_ok_and(|publisher_id| dataset.takes_trade(publisher_id))
}

pub(super) fn side_from_dbn(side: DbnSide) -> Option<Side> {
    match side {
        DbnSide::Bid => Some(Side::Buy),
        DbnSide::Ask => Some(Side::Sell),
        DbnSide::None => None,
    }
}

pub(super) fn dbn_action_code(action: DbnAction) -> String {
    let code = match action {
        DbnAction::Add => "A",
        DbnAction::Cancel => "C",
        DbnAction::Clear => "R",
        DbnAction::Fill => "F",
        DbnAction::Modify => "M",
        DbnAction::Trade => "T",
        DbnAction::None => "N",
    };
    code.to_string()
}

pub(super) fn finite_positive_level(price: f64, size: f64) -> Option<LiveBookLevel> {
    (price.is_finite() && size > 0.0).then(|| LiveBookLevel::new(price, size))
}
