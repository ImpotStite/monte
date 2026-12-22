use super::{ArchivedRecord, HyperliquidLevel, HyperliquidRawEventKind, TradeUsers};
use crate::avro_decode::{
    CompiledSchema, DecodeResult, block_len, read_bytes, read_double, read_long, read_str,
    skip_varint, union_index_out_of_range,
};
use crate::replay::avro_layout::{
    Layout::{self, *},
    SIDE, optional, side,
};
use crate::replay::parse_hex_bytes;

const LEVEL: Layout = Record(&[("price", Double), ("size", Double), ("numOrders", Long)]);
const BOOK: Layout = Record(&[("bids", Array(&LEVEL)), ("asks", Array(&LEVEL))]);
const BBO: Layout = Record(&[
    ("bid", Union(&[Null, LEVEL])),
    ("ask", Union(&[Null, LEVEL])),
]);
const TRADE: Layout = Record(&[
    ("side", SIDE),
    ("price", Double),
    ("size", Double),
    ("hash", String),
    ("tradeId", String),
    ("users", Array(&String)),
]);
const EVENT: Layout = Record(&[
    ("eventType", Enum(&["Reserved0", "L2Book", "Bbo", "Trade"])),
    ("sequenceNumber", Long),
    ("timestampNs", Long),
    ("receivedTimestampNs", Long),
    ("payload", Union(&[BOOK, BBO, TRADE])),
]);

pub(super) fn compile(schema: &CompiledSchema) -> Option<()> {
    EVENT.matches(schema).then_some(())
}

fn level(input: &mut &[u8]) -> DecodeResult<HyperliquidLevel> {
    Ok(HyperliquidLevel {
        price: read_double(input)?,
        size: read_double(input)?,
        num_orders: read_long(input)?,
    })
}

fn levels(input: &mut &[u8]) -> DecodeResult<Vec<HyperliquidLevel>> {
    let mut levels = Vec::new();
    loop {
        let count = block_len(input)?;
        if count == 0 {
            return Ok(levels);
        }
        // Every level takes at least two doubles and a varint.
        levels.reserve(count.min(input.len() / 17));
        for _ in 0..count {
            levels.push(level(input)?);
        }
    }
}

fn users(input: &mut &[u8]) -> DecodeResult<TradeUsers> {
    let mut users = [None; 2];
    let mut slots = users.iter_mut();
    loop {
        let count = block_len(input)?;
        if count == 0 {
            let [buyer, seller] = users;
            return Ok(TradeUsers { buyer, seller });
        }
        for _ in 0..count {
            if let Some(slot) = slots.next() {
                *slot = parse_hex_bytes(read_str(input)?);
            } else {
                read_bytes(input)?;
            }
        }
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
    let payload = match read_long(input)? {
        0 => HyperliquidRawEventKind::L2Book {
            bids: levels(input)?,
            asks: levels(input)?,
        },
        1 => HyperliquidRawEventKind::Bbo {
            bid: optional(input, level)?,
            ask: optional(input, level)?,
        },
        2 => {
            let side = side(input)?;
            let price = read_double(input)?;
            let size = read_double(input)?;
            let hash = parse_hex_bytes(read_str(input)?);
            read_bytes(input)?; // tradeId
            HyperliquidRawEventKind::Trade {
                side,
                price,
                size,
                hash,
                users: users(input)?,
            }
        }
        i => return Err(union_index_out_of_range(i)),
    };
    Ok(ArchivedRecord {
        timestamp_ns,
        received_timestamp_ns,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorded_books_quotes_and_trades_match_named_fields() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data/hyperliquid/events/BTC/2026/10/26")
            .join("1792981807686950167_1792981880000000000.avro");
        crate::replay::avro_layout::check_rows(&path, compile, decode);
    }

    #[test]
    fn arrays_accept_multiple_blocks_and_reject_truncation() {
        let mut bytes = Vec::new();
        for size in [1.0f64, 2.0] {
            bytes.push(2); // one level in this block
            bytes.extend_from_slice(&100.0f64.to_le_bytes());
            bytes.extend_from_slice(&size.to_le_bytes());
            bytes.push(4);
        }
        assert!(levels(&mut bytes.as_slice()).is_err());
        bytes.push(0);
        let result = levels(&mut bytes.as_slice()).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[1].size, 2.0);
    }
}
