use super::{
    ArchivedOrderCanceled, ArchivedOrderCreated, ArchivedPayload, ArchivedRecord,
    ArchivedSourceEventType, ArchivedTrade,
};
use crate::avro_decode::{
    CompiledSchema, DecodeResult, Hex, UnscaledDecimal, enum_index_out_of_range, read_bytes,
    read_long, skip_varint, take, union_index_out_of_range,
};
use crate::replay::avro_layout::{
    Layout::{self, *},
    SIDE, optional, side,
};

const CREATED: Layout = Record(&[
    ("orderId", Long),
    ("owner", Fixed(20)),
    ("side", SIDE),
    ("priceRaw", Long),
    ("price", Bytes),
    ("sizeRaw", Fixed(13)),
    ("size", Bytes),
    ("flippedId", Long),
    ("flippedPriceRaw", Long),
    ("flippedPrice", Bytes),
]);
const CANCELED: Layout = Record(&[
    ("orderId", Long),
    ("owner", Fixed(20)),
    ("side", SIDE),
    ("priceRaw", Long),
    ("price", Bytes),
    ("sizeRaw", Fixed(13)),
    ("size", Bytes),
]);
const TRADE: Layout = Record(&[
    ("orderId", Long),
    ("side", SIDE),
    ("maker", Fixed(20)),
    ("taker", Fixed(20)),
    ("priceRaw", Fixed(33)),
    ("price", Bytes),
    ("filledSizeRaw", Fixed(13)),
    ("filledSize", Bytes),
    ("remainingSizeRaw", Fixed(13)),
    ("remainingSize", Bytes),
    ("notional", Bytes),
]);
const FIELDS: &[(&str, Layout)] = &[
    (
        "eventType",
        Enum(&["Reserved0", "OrderCreated", "OrderCanceled", "Trade"]),
    ),
    (
        "sourceEventType",
        Enum(&[
            "OrderCreated",
            "FlipOrderCreated",
            "FlippedOrderCreated",
            "OrderCanceled",
            "Trade",
        ]),
    ),
    ("blockNumber", Long),
    ("transactionIndex", Long),
    ("logIndex", Long),
    ("timestampNs", Long),
    ("transactionHash", Fixed(32)),
    ("payload", Union(&[CREATED, CANCELED, TRADE])),
    ("receivedTimestampNs", Union(&[Null, Long])),
];

pub(super) struct Plan {
    has_receive_time: bool,
}

pub(super) fn compile(schema: &CompiledSchema) -> Option<Plan> {
    // Earlier incremental files lack only the trailing receive timestamp.
    if Record(FIELDS).matches(schema) {
        Some(Plan {
            has_receive_time: true,
        })
    } else if Record(&FIELDS[..FIELDS.len() - 1]).matches(schema) {
        Some(Plan {
            has_receive_time: false,
        })
    } else {
        None
    }
}

fn unsigned(input: &mut &[u8]) -> DecodeResult<u64> {
    u64::try_from(read_long(input)?).map_err(serde::de::Error::custom)
}

fn decimal(input: &mut &[u8]) -> DecodeResult<UnscaledDecimal> {
    Ok(UnscaledDecimal::from_bytes(read_bytes(input)?))
}

fn fixed(input: &mut &[u8], len: usize) -> DecodeResult<UnscaledDecimal> {
    Ok(UnscaledDecimal::from_bytes(take(input, len)?))
}

pub(super) fn decode(
    plan: &Plan,
    _: &CompiledSchema,
    input: &mut &[u8],
) -> DecodeResult<ArchivedRecord> {
    skip_varint(input)?; // eventType
    let source = match read_long(input)? {
        0 => ArchivedSourceEventType::OrderCreated,
        1 => ArchivedSourceEventType::FlipOrderCreated,
        2 => ArchivedSourceEventType::FlippedOrderCreated,
        3 => ArchivedSourceEventType::OrderCanceled,
        4 => ArchivedSourceEventType::Trade,
        i => return Err(enum_index_out_of_range(i)),
    };
    let block_number = unsigned(input)?;
    let transaction_index = Some(unsigned(input)?);
    let log_index = unsigned(input)?;
    let timestamp_ns = read_long(input)?;
    let transaction_hash = Hex::from_bytes(take(input, 32)?);
    let payload = match read_long(input)? {
        0 => ArchivedPayload::OrderCreated(ArchivedOrderCreated {
            order_id: read_long(input)?,
            owner: Hex::from_bytes(take(input, 20)?),
            side: side(input)?,
            price_raw: read_long(input)?,
            price: decimal(input)?,
            size_raw: fixed(input, 13)?,
            size: decimal(input)?,
            flipped_id: Some(read_long(input)?),
            flipped_price_raw: Some(read_long(input)?),
            flipped_price: Some(decimal(input)?),
        }),
        1 => ArchivedPayload::OrderCanceled(ArchivedOrderCanceled {
            order_id: read_long(input)?,
            owner: Hex::from_bytes(take(input, 20)?),
            side: side(input)?,
            price_raw: read_long(input)?,
            price: decimal(input)?,
            size_raw: fixed(input, 13)?,
            size: decimal(input)?,
        }),
        2 => ArchivedPayload::Trade(ArchivedTrade {
            order_id: read_long(input)?,
            side: side(input)?,
            maker: Hex::from_bytes(take(input, 20)?),
            taker: Hex::from_bytes(take(input, 20)?),
            price_raw: fixed(input, 33)?,
            price: decimal(input)?,
            filled_size_raw: fixed(input, 13)?,
            filled_size: decimal(input)?,
            remaining_size_raw: fixed(input, 13)?,
            remaining_size: decimal(input)?,
            notional: decimal(input)?,
        }),
        i => return Err(union_index_out_of_range(i)),
    };
    let received_timestamp_ns = if plan.has_receive_time {
        optional(input, read_long)?
    } else {
        None
    };
    Ok(ArchivedRecord {
        source_event_type: Some(source),
        block_number,
        transaction_index,
        log_index,
        timestamp_ns,
        transaction_hash,
        payload,
        received_timestamp_ns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorded_incrementals_match_named_fields() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data/kuru/incremental")
            .join("0x065c9d28e428a0db40191a54d33d5b7c71a9c394/2026/06/03")
            .join("1780478100000000000_1780478999000000000.avro");
        crate::replay::avro_layout::check_rows(&path, compile, decode);

        // Re-encode a few of the same records with the current writer's
        // trailing receive time, including nulls between populated values.
        use apache_avro::{Reader, Schema, Writer, types::Value};
        let schema =
            Schema::parse_str(include_str!("../../../schemas/kuru_market_event.avsc")).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        let reader = Reader::new(std::fs::File::open(path).unwrap()).unwrap();
        for (i, row) in reader.take(8).enumerate() {
            let Value::Record(mut fields) = row.unwrap() else {
                panic!("expected record")
            };
            let received = if i % 2 == 0 {
                Value::Union(1, Box::new(Value::Long(123456789)))
            } else {
                Value::Union(0, Box::new(Value::Null))
            };
            fields.push(("receivedTimestampNs".into(), received));
            writer.append(Value::Record(fields)).unwrap();
        }
        let current =
            std::env::temp_dir().join(format!("kuru-receive-{}.avro", std::process::id()));
        std::fs::write(&current, writer.into_inner().unwrap()).unwrap();
        crate::replay::avro_layout::check_rows(&current, compile, decode);
        std::fs::remove_file(current).unwrap();
    }

    #[test]
    fn rejects_negative_chain_positions_and_unknown_sides() {
        assert!(unsigned(&mut &[1][..]).is_err());
        assert!(side(&mut &[0][..]).is_err());
        assert!(side(&mut &[6][..]).is_err());
    }
}
