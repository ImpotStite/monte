use crate::avro_decode::{CompiledSchema, DecodeResult, read_bytes, read_long, skip_varint};
use crate::pyth::ArchivedTick;
use crate::replay::avro_layout::{
    Layout::{self, *},
    int, optional, string,
};

const OPTIONAL_LONG: Layout = Union(&[Null, Long]);
const EVENT: Layout = Record(&[
    ("eventType", Enum(&["Reserved0", "Quote"])),
    ("sequenceNumber", Long),
    ("tsUpdateNs", Long),
    ("tsFeedNs", OPTIONAL_LONG),
    ("tsLocalRecvNs", OPTIONAL_LONG),
    ("priceFeedId", Int),
    ("symbol", String),
    ("channel", String),
    ("exponent", Int),
    ("price", OPTIONAL_LONG),
    ("bestBidPrice", OPTIONAL_LONG),
    ("bestAskPrice", OPTIONAL_LONG),
    ("confidence", OPTIONAL_LONG),
    ("publisherCount", Union(&[Null, Int])),
    ("marketSession", Union(&[Null, String])),
    ("updateMarketSession", Union(&[Null, String])),
]);

pub(super) fn compile(schema: &CompiledSchema) -> Option<()> {
    EVENT.matches(schema).then_some(())
}

pub(super) fn decode(_: &(), _: &CompiledSchema, input: &mut &[u8]) -> DecodeResult<ArchivedTick> {
    skip_varint(input)?; // eventType
    let sequence_number = read_long(input)?;
    let ts_update_ns = read_long(input)?;
    let ts_feed_ns = optional(input, read_long)?;
    let ts_local_recv_ns = optional(input, read_long)?;
    let price_feed_id = int(input)?;
    read_bytes(input)?; // symbol
    read_bytes(input)?; // channel
    Ok(ArchivedTick {
        sequence_number,
        ts_update_ns,
        ts_feed_ns,
        ts_local_recv_ns,
        price_feed_id,
        exponent: int(input)?,
        price: optional(input, read_long)?,
        best_bid_price: optional(input, read_long)?,
        best_ask_price: optional(input, read_long)?,
        confidence: optional(input, read_long)?,
        publisher_count: optional(input, int)?,
        market_session: optional(input, string)?,
        update_market_session: optional(input, string)?,
    })
}

#[test]
fn ticks_match_named_fields_across_the_session_boundary() {
    for id in [346, 1398] {
        for file in [
            "1795467540000000000_1795467600000000000.avro",
            "1795467600000000000_1795467630000000000.avro",
        ] {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../tests/fixtures/market_data/pyth/events")
                .join(format!("{id}/2026/11/23/{file}"));
            crate::replay::avro_layout::check_rows(&path, compile, decode);
        }
    }
}
