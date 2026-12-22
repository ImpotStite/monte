use super::{ArchivedChange, ArchivedLevel, ArchivedPayload, ArchivedRecord, ArchivedSide};
use crate::avro_decode::{
    CompiledSchema, DecodeResult, enum_index_out_of_range, read_bytes, read_double, read_long,
    skip_varint, union_index_out_of_range,
};
use crate::replay::avro_layout::{
    Layout::{self, *},
    array, optional,
};

const SIDE: Layout = Enum(&["Reserved0", "Buy", "Sell", "Unknown"]);
const LEVEL: Layout = Record(&[("price", Double), ("size", Double)]);
const SNAPSHOT: Layout = Record(&[("bids", Array(&LEVEL)), ("asks", Array(&LEVEL))]);
const CHANGE: Layout = Record(&[("side", SIDE), ("price", Double), ("size", Double)]);
const UPDATE: Layout = Record(&[("changes", Array(&CHANGE))]);
const TRADE: Layout = Record(&[
    ("tradeId", Union(&[Null, String])),
    ("side", SIDE),
    ("price", Double),
    ("size", Double),
]);
const QUOTE: Layout = Union(&[Null, Double]);
const BBO: Layout = Record(&[
    ("bidPrice", QUOTE),
    ("bidSize", QUOTE),
    ("askPrice", QUOTE),
    ("askSize", QUOTE),
]);
const EVENT: Layout = Record(&[
    (
        "eventType",
        Enum(&["Reserved0", "Snapshot", "L2Update", "Trade", "Bbo"]),
    ),
    ("sequenceNumber", Long),
    ("timestampNs", Long),
    ("receivedTimestampNs", Long),
    ("exchange", String),
    ("symbol", String),
    ("payload", Union(&[SNAPSHOT, UPDATE, TRADE, BBO])),
]);

pub(super) fn compile(schema: &CompiledSchema) -> Option<()> {
    EVENT.matches(schema).then_some(())
}

fn level(input: &mut &[u8]) -> DecodeResult<ArchivedLevel> {
    Ok(ArchivedLevel {
        price: read_double(input)?,
        size: read_double(input)?,
    })
}

fn side(input: &mut &[u8]) -> DecodeResult<ArchivedSide> {
    match read_long(input)? {
        0 => Ok(ArchivedSide::Reserved0),
        1 => Ok(ArchivedSide::Buy),
        2 => Ok(ArchivedSide::Sell),
        3 => Ok(ArchivedSide::Unknown),
        i => Err(enum_index_out_of_range(i)),
    }
}

pub(super) fn decode(
    _: &(),
    _: &CompiledSchema,
    input: &mut &[u8],
) -> DecodeResult<ArchivedRecord> {
    skip_varint(input)?; // eventType
    skip_varint(input)?; // sequenceNumber
    let timestamp_ns = read_long(input)?;
    let received_timestamp_ns = read_long(input)?;
    read_bytes(input)?; // exchange
    read_bytes(input)?; // symbol
    let payload = match read_long(input)? {
        0 => ArchivedPayload::Snapshot {
            bids: array(input, level)?,
            asks: array(input, level)?,
        },
        1 => ArchivedPayload::L2Update {
            changes: array(input, |buf| {
                Ok(ArchivedChange {
                    side: side(buf)?,
                    price: read_double(buf)?,
                    size: read_double(buf)?,
                })
            })?,
        },
        2 => {
            optional(input, |buf| read_bytes(buf).map(|_| ()))?; // tradeId
            ArchivedPayload::Trade {
                side: side(input)?,
                price: read_double(input)?,
                size: read_double(input)?,
            }
        }
        3 => ArchivedPayload::Bbo {
            bid_price: optional(input, read_double)?,
            bid_size: optional(input, read_double)?,
            ask_price: optional(input, read_double)?,
            ask_size: optional(input, read_double)?,
        },
        i => return Err(union_index_out_of_range(i)),
    };
    Ok(ArchivedRecord {
        timestamp_ns,
        received_timestamp_ns,
        payload,
    })
}

#[test]
fn events_match_named_fields_across_exchanges() {
    for market in [
        "binance-futures/events/MONUSDT",
        "bybit/events/MONUSDT",
        "okex-swap/events/MON-USDT-SWAP",
        "hyperliquid/events/MON",
    ] {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data_trds/tardis")
            .join(market)
            .join("2026/12/01/1796083200000000000_1796083260000000000.avro");
        crate::replay::avro_layout::check_rows(&path, compile, decode);
    }
}
