//! Direct decoder for the known KURU2 incremental layout. Check the entire
//! writer layout once per file. Other layouts use ReplayEvent's named fields.
use super::{ReplayEvent, StoredEventType, StoredSide};
use crate::avro_decode::{
    CompiledSchema, DecodeError, DecodeResult, Node, enum_index_out_of_range, read_bool,
    read_bytes, read_long, read_str, union_index_out_of_range,
};
use std::sync::Arc;

pub(super) fn compile(schema: &CompiledSchema) -> Option<()> {
    use Node::*;
    let plan = &schema.plan;
    let Record(fields) = &plan[schema.root] else {
        return None;
    };
    let mut fields = fields.iter();
    let mut field = |expected: &str| {
        let (name, index) = fields.next()?;
        (name == expected).then(|| &plan[*index])
    };
    let nullable = |node: &Node| {
        let Union(branches) = node else { return None };
        let [null, value] = branches.as_slice() else {
            return None;
        };
        matches!(plan[*null], Null).then(|| &plan[*value])
    };
    let matches = matches!(field("timestampNs")?, Long)
        && matches!(field("blockNumber")?, Long)
        && matches!(field("transactionIndex")?, Long)
        && matches!(field("logIndex")?, Long)
        && matches!(field("recordIndex")?, Int)
        && matches!(field("transactionHash")?, String)
        && matches!(field("eventType")?, Enum(v) if v == &["BookLive", "BookDelete", "OperationSentinel", "Trade", "PassiveBandUpdated"])
        && matches!(nullable(field("accountId")?)?, Long)
        && matches!(nullable(field("executor")?)?, String)
        && matches!(nullable(field("clientOrderId")?)?, String)
        && matches!(field("userId")?, Long)
        && matches!(field("slotIdx")?, Int)
        && matches!(nullable(field("side")?)?, Enum(v) if v == &["Buy", "Sell"])
        && matches!(field("priceRaw")?, Long)
        && matches!(field("sizeRaw")?, String)
        && matches!(field("orderId")?, String)
        && matches!(field("outcome")?, Int)
        && matches!(field("operationIndex")?, Int)
        && matches!(field("minSizeAfterBlock")?, Long)
        && matches!(field("makerFeePps")?, Int)
        && matches!(nullable(field("remainingSizeRaw")?)?, String)
        && matches!(nullable(field("tradeId")?)?, String)
        && matches!(field("passive")?, Boolean)
        && matches!(field("matchEnd")?, Boolean)
        && matches!(field("replacementSlot")?, Int)
        && matches!(nullable(field("effectiveTakerFeePps")?)?, Int)
        && matches!(nullable(field("builder")?)?, String)
        && matches!(nullable(field("builderFeePps")?)?, Int)
        && matches!(nullable(field("quoteAtLow")?)?, String)
        && matches!(nullable(field("totalShares")?)?, String)
        && matches!(nullable(field("receivedTimestampNs")?)?, Long)
        && fields.next().is_none();
    matches.then_some(())
}

fn optional<T>(
    input: &mut &[u8],
    read: impl FnOnce(&mut &[u8]) -> DecodeResult<T>,
) -> DecodeResult<Option<T>> {
    match read_long(input)? {
        0 => Ok(None),
        1 => read(input).map(Some),
        index => Err(union_index_out_of_range(index)),
    }
}

fn skip_string(input: &mut &[u8]) -> DecodeResult<()> {
    optional(input, |bytes| read_bytes(bytes).map(|_| ()))?;
    Ok(())
}

fn int(input: &mut &[u8]) -> DecodeResult<i32> {
    i32::try_from(read_long(input)?).map_err(serde::de::Error::custom)
}

fn decimal<T: std::str::FromStr>(input: &mut &[u8]) -> DecodeResult<T>
where
    T::Err: std::fmt::Display,
{
    let s = read_str(input)?;
    s.parse().map_err(|err| {
        DecodeError::new(format!(
            "invalid decimal {} {s:?}: {err}",
            std::any::type_name::<T>()
        ))
    })
}

pub(super) fn decode(_: &(), _: &CompiledSchema, input: &mut &[u8]) -> DecodeResult<ReplayEvent> {
    Ok(ReplayEvent {
        timestamp_ns: read_long(input)?,
        block_number: read_long(input)?,
        transaction_index: read_long(input)?,
        log_index: read_long(input)?,
        record_index: int(input)?,
        transaction_hash: Arc::from(read_str(input)?),
        event_type: match read_long(input)? {
            0 => StoredEventType::BookLive,
            1 => StoredEventType::BookDelete,
            2 => StoredEventType::OperationSentinel,
            3 => StoredEventType::Trade,
            4 => StoredEventType::PassiveBandUpdated,
            i => return Err(enum_index_out_of_range(i)),
        },
        account_id: optional(input, read_long)?,
        user_id: {
            skip_string(input)?; // executor
            skip_string(input)?; // clientOrderId
            read_long(input)?
        },
        slot_idx: int(input)?,
        side: optional(input, |bytes| match read_long(bytes)? {
            0 => Ok(StoredSide::Buy),
            1 => Ok(StoredSide::Sell),
            i => Err(enum_index_out_of_range(i)),
        })?,
        price_raw: read_long(input)?,
        size_raw: decimal(input)?,
        order_id: decimal(input)?,
        outcome: int(input)?,
        operation_index: int(input)?,
        min_size_after_block: read_long(input)?,
        maker_fee_pps: int(input)?,
        remaining_size_raw: optional(input, decimal)?,
        trade_id: optional(input, decimal)?,
        passive: read_bool(input)?,
        match_end: read_bool(input)?,
        replacement_slot: int(input)?,
        effective_taker_fee_pps: optional(input, int)?,
        builder_fee_pps: {
            skip_string(input)?; // builder
            optional(input, int)?
        },
        quote_at_low: optional(input, decimal)?,
        total_shares: optional(input, decimal)?,
        received_timestamp_ns: optional(input, read_long)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::avro_decode::{read_all, read_rows_with};
    use std::path::Path;

    #[test]
    fn direct_rows_match_named_fields_on_recorded_data() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data/kuru2/incremental")
            .join("0xc9de998e272d59a19cea3783c8dd44f87a86405d/2026/12/04")
            .join("1796396400000000000_1796397300000000000.avro");
        let expected: Vec<ReplayEvent> = read_all(&path).unwrap();
        assert!(!expected.is_empty());
        let mut index = 0;
        read_rows_with(
            &path,
            |schema| {
                assert!(compile(schema).is_some());
                Some(())
            },
            decode,
            |row| {
                assert_eq!(row, expected[index], "row {index}");
                index += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(index, expected.len());
    }

    #[test]
    fn invalid_branch_and_out_of_range_values_are_errors() {
        assert!(optional(&mut &[4][..], int).is_err());
        assert!(int(&mut &[0x80, 0x80, 0x80, 0x80, 0x10][..]).is_err());
        assert!(decimal::<u64>(&mut &b"\x04-1"[..]).is_err());
        assert!(decimal::<u128>(&mut &b"\x04xx"[..]).is_err());
    }
}
