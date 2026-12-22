use super::{ArchivedBookLevel, ArchivedRecord, DatabentoRawEventKind};
use crate::avro_decode::{
    CompiledSchema, DecodeResult, enum_index_out_of_range, read_bytes, read_double, read_long,
    read_rows_while_with, skip_varint, take, union_index_out_of_range,
};
use crate::databento::{ArchivedMboSnapshot, ArchivedSnapshotOrder, ArchivedSnapshotSide};
use crate::replay::avro_layout::{
    Layout::{self, *},
    array, int, optional, string,
};
use monte_core::Side;
use std::path::Path;

const SIDE: Layout = Enum(&["Reserved0", "Buy", "Sell", "Unknown"]);
const BBO: Layout = Record(&[
    ("action", String),
    ("side", SIDE),
    ("eventPrice", Double),
    ("eventSize", Double),
    ("bidPrice", Double),
    ("bidSize", Double),
    ("bidCount", Int),
    ("askPrice", Double),
    ("askSize", Double),
    ("askCount", Int),
]);
const TRADE: Layout = Record(&[("side", SIDE), ("price", Double), ("size", Double)]);
const LEVEL: Layout = Record(&[("price", Double), ("size", Double), ("count", Int)]);
const BOOK: Layout = Record(&[
    ("action", String),
    ("side", SIDE),
    ("eventPrice", Double),
    ("eventSize", Double),
    ("bids", Array(&LEVEL)),
    ("asks", Array(&LEVEL)),
]);
const MBO: Layout = Record(&[
    ("action", String),
    ("side", SIDE),
    ("orderId", String),
    ("price", Double),
    ("size", Double),
    ("flags", Int),
]);

const LEGACY: Layout = Record(&[
    ("eventType", Enum(&["Reserved0", "Bbo", "Trade"])),
    ("sequenceNumber", Long),
    ("sourceSequence", Union(&[Null, Long])),
    ("tsEventNs", Long),
    ("tsRecvNs", Long),
    ("publisherId", Int),
    ("instrumentId", Long),
    ("rawSymbol", String),
    ("payload", Union(&[BBO, TRADE])),
]);
const EVENT: Layout = Record(&[
    (
        "eventType",
        Enum(&["Reserved0", "Bbo", "Trade", "Book", "Mbo"]),
    ),
    ("sequenceNumber", Long),
    ("sourceSequence", Union(&[Null, Long])),
    ("tsEventNs", Long),
    ("tsRecvNs", Long),
    ("tsInDelta", Union(&[Null, Int])),
    ("publisherId", Int),
    ("instrumentId", Long),
    ("rawSymbol", String),
    ("payload", Union(&[BBO, TRADE, BOOK, MBO])),
]);

pub(super) enum Plan {
    Legacy,
    Current,
}

pub(super) fn compile(schema: &CompiledSchema) -> Option<Plan> {
    if EVENT.matches(schema) {
        Some(Plan::Current)
    } else if LEGACY.matches(schema) {
        Some(Plan::Legacy)
    } else {
        None
    }
}

fn side(input: &mut &[u8]) -> DecodeResult<Option<Side>> {
    match read_long(input)? {
        1 => Ok(Some(Side::Buy)),
        2 => Ok(Some(Side::Sell)),
        3 => Ok(None),
        i => Err(enum_index_out_of_range(i)),
    }
}

fn level(input: &mut &[u8]) -> DecodeResult<ArchivedBookLevel> {
    let price = read_double(input)?;
    let size = read_double(input)?;
    skip_varint(input)?; // count
    Ok(ArchivedBookLevel { price, size })
}

fn skip_event_fields(input: &mut &[u8]) -> DecodeResult<()> {
    read_bytes(input)?; // action
    skip_varint(input)?; // side
    take(input, 16)?; // eventPrice and eventSize
    Ok(())
}

pub(super) fn decode(
    plan: &Plan,
    _: &CompiledSchema,
    input: &mut &[u8],
) -> DecodeResult<ArchivedRecord> {
    skip_varint(input)?; // eventType
    let sequence_number = read_long(input)?;
    optional(input, skip_varint)?; // sourceSequence
    let ts_event_ns = read_long(input)?;
    let ts_recv_ns = read_long(input)?;
    if matches!(plan, Plan::Current) {
        optional(input, skip_varint)?; // tsInDelta
    }
    let publisher_id = int(input)?;
    skip_varint(input)?; // instrumentId
    read_bytes(input)?; // rawSymbol
    let payload = match read_long(input)? {
        0 => {
            skip_event_fields(input)?;
            let bid = level(input)?;
            let ask = level(input)?;
            DatabentoRawEventKind::Bbo {
                bid_price: bid.price,
                bid_size: bid.size,
                ask_price: ask.price,
                ask_size: ask.size,
            }
        }
        1 => DatabentoRawEventKind::Trade {
            side: side(input)?,
            price: read_double(input)?,
            size: read_double(input)?,
        },
        2 if matches!(plan, Plan::Current) => {
            skip_event_fields(input)?;
            DatabentoRawEventKind::Book {
                bids: array(input, level)?,
                asks: array(input, level)?,
            }
        }
        3 if matches!(plan, Plan::Current) => DatabentoRawEventKind::Mbo {
            action: string(input)?,
            side: side(input)?,
            order_id: string(input)?,
            price: read_double(input)?,
            size: read_double(input)?,
            flags: int(input)?,
        },
        i => return Err(union_index_out_of_range(i)),
    };
    Ok(ArchivedRecord {
        sequence_number,
        ts_event_ns,
        ts_recv_ns,
        publisher_id,
        payload,
    })
}

const ORDER: Layout = Record(&[
    ("side", Enum(&["Buy", "Sell"])),
    ("price", Double),
    ("orderId", String),
    ("size", Double),
    ("queueSequence", Long),
]);
const SNAPSHOT: Layout = Record(&[
    ("snapshotTimestampNs", Long),
    ("sequenceNumber", Long),
    ("rawSymbol", String),
    ("nextQueueSequence", Long),
    ("orders", Array(&ORDER)),
]);

fn snapshot(_: &(), _: &CompiledSchema, input: &mut &[u8]) -> DecodeResult<ArchivedMboSnapshot> {
    let snapshot_timestamp_ns = read_long(input)?;
    let sequence_number = read_long(input)?;
    read_bytes(input)?; // rawSymbol
    let next_queue_sequence = read_long(input)?;
    let orders = array(input, |buf| {
        Ok(ArchivedSnapshotOrder {
            side: match read_long(buf)? {
                0 => ArchivedSnapshotSide::Buy,
                1 => ArchivedSnapshotSide::Sell,
                i => return Err(enum_index_out_of_range(i)),
            },
            price: read_double(buf)?,
            order_id: string(buf)?,
            size: read_double(buf)?,
            queue_sequence: read_long(buf)?,
        })
    })?;
    Ok(ArchivedMboSnapshot {
        snapshot_timestamp_ns,
        sequence_number,
        next_queue_sequence,
        orders,
    })
}

pub(super) fn read_snapshots_while(
    path: &Path,
    consume: impl FnMut(ArchivedMboSnapshot) -> anyhow::Result<bool>,
) -> anyhow::Result<()> {
    read_rows_while_with(
        path,
        |schema| SNAPSHOT.matches(schema).then_some(()),
        snapshot,
        consume,
    )
}

#[cfg(test)]
pub(crate) fn check_databento_events(path: &Path) {
    crate::replay::avro_layout::check_rows(path, compile, decode);
}

#[cfg(test)]
pub(crate) fn check_databento_snapshots(path: &Path) {
    crate::replay::avro_layout::check_rows(
        path,
        |schema| SNAPSHOT.matches(schema).then_some(()),
        snapshot,
    );
}

#[test]
fn legacy_and_current_events_match_named_fields() {
    for file in [
        "db/equsm/events/SPY/2026/09/18/1789741800000000000_1789741859962540540.avro",
        "db/equsm/events/ANT/2026/11/23/1795445100000000000_1795445105000000000.avro",
        "xnas/dbcmbp1/events/ANT/2026/11/23/1795445100000000000_1795445105000000000.avro",
    ] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data")
            .join(file);
        check_databento_events(&path);
    }
}
