use std::sync::LazyLock;

static INCREMENTAL: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(include_str!("../../schemas/kuru_market_event.avsc"))
        .expect("valid Kuru incremental schema")
});
static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(include_str!("../../schemas/kuru_orderbook_snapshot.avsc"))
        .expect("valid Kuru snapshot schema")
});

pub(super) fn incremental_schema() -> &'static Schema {
    &INCREMENTAL
}

pub(super) fn snapshot_schema() -> &'static Schema {
    &SNAPSHOT
}

use super::*;
use crate::onchain::unreceived_field;

pub(super) fn build_incremental_avro(event: &DecodedEvent, params: &MarketParams) -> Result<Value> {
    let event_type = match &event.payload {
        EventPayload::OrderCreated { .. } => Value::Enum(1, "OrderCreated".to_string()),
        EventPayload::OrderCanceled { .. } => Value::Enum(2, "OrderCanceled".to_string()),
        EventPayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
    };
    let source_event_type = match &event.payload {
        EventPayload::OrderCreated {
            source_event_type, ..
        } => source_event_type.avro_enum(),
        EventPayload::OrderCanceled { .. } => SourceEventType::OrderCanceled.avro_enum(),
        EventPayload::Trade { .. } => SourceEventType::Trade.avro_enum(),
    };

    let payload = match &event.payload {
        EventPayload::OrderCreated {
            source_event_type: _,
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
            flipped_id,
            flipped_price_raw,
        } => Value::Union(
            0,
            Box::new(Value::Record(vec![
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("owner".to_string(), Value::Fixed(20, owner.to_vec())),
                ("side".to_string(), side.avro_enum()),
                ("priceRaw".to_string(), Value::Long(*price_raw as i64)),
                (
                    "price".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(
                        &BigUint::from(*price_raw),
                        &BigUint::from(params.price_precision),
                    )),
                ),
                ("sizeRaw".to_string(), decimal_value_from_biguint(size_raw)),
                (
                    "size".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(size_raw, &params.size_precision)),
                ),
                ("flippedId".to_string(), Value::Long(*flipped_id as i64)),
                (
                    "flippedPriceRaw".to_string(),
                    Value::Long(*flipped_price_raw as i64),
                ),
                (
                    "flippedPrice".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(
                        &BigUint::from(*flipped_price_raw),
                        &BigUint::from(params.price_precision),
                    )),
                ),
            ])),
        ),
        EventPayload::OrderCanceled {
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
        } => Value::Union(
            1,
            Box::new(Value::Record(vec![
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("owner".to_string(), Value::Fixed(20, owner.to_vec())),
                ("side".to_string(), side.avro_enum()),
                ("priceRaw".to_string(), Value::Long(*price_raw as i64)),
                (
                    "price".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(
                        &BigUint::from(*price_raw),
                        &BigUint::from(params.price_precision),
                    )),
                ),
                ("sizeRaw".to_string(), decimal_value_from_biguint(size_raw)),
                (
                    "size".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(size_raw, &params.size_precision)),
                ),
            ])),
        ),
        EventPayload::Trade {
            order_id,
            side,
            maker,
            taker,
            price_raw,
            filled_size_raw,
            remaining_size_raw,
        } => {
            let price_scale = pow10_biguint(18);
            let notional_scale = &params.size_precision * &price_scale;
            let notional_raw = filled_size_raw * price_raw;
            Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("orderId".to_string(), Value::Long(*order_id as i64)),
                    ("side".to_string(), side.avro_enum()),
                    ("maker".to_string(), Value::Fixed(20, maker.to_vec())),
                    ("taker".to_string(), Value::Fixed(20, taker.to_vec())),
                    (
                        "priceRaw".to_string(),
                        decimal_value_from_biguint(price_raw),
                    ),
                    (
                        "price".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(price_raw, &price_scale)),
                    ),
                    (
                        "filledSizeRaw".to_string(),
                        decimal_value_from_biguint(filled_size_raw),
                    ),
                    (
                        "filledSize".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(
                            filled_size_raw,
                            &params.size_precision,
                        )),
                    ),
                    (
                        "remainingSizeRaw".to_string(),
                        decimal_value_from_biguint(remaining_size_raw),
                    ),
                    (
                        "remainingSize".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(
                            remaining_size_raw,
                            &params.size_precision,
                        )),
                    ),
                    (
                        "notional".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(
                            &notional_raw,
                            &notional_scale,
                        )),
                    ),
                ])),
            )
        }
    };

    Ok(Value::Record(vec![
        ("eventType".to_string(), event_type),
        ("sourceEventType".to_string(), source_event_type),
        (
            "blockNumber".to_string(),
            Value::Long(event.block_number as i64),
        ),
        (
            "transactionIndex".to_string(),
            Value::Long(event.transaction_index as i64),
        ),
        ("logIndex".to_string(), Value::Long(event.log_index as i64)),
        ("timestampNs".to_string(), Value::Long(event.timestamp_ns)),
        (
            "transactionHash".to_string(),
            Value::Fixed(32, event.transaction_hash.to_vec()),
        ),
        ("payload".to_string(), payload),
        unreceived_field(),
    ]))
}

pub(super) fn build_snapshot_avro(
    snapshot_timestamp_ns: i64,
    snapshot_block_number: u64,
    orders: &HashMap<u64, ActiveOrder>,
    last_position: Option<&PersistedPosition>,
    params: &MarketParams,
) -> Result<Value> {
    let mut bids: Vec<&ActiveOrder> = orders
        .values()
        .filter(|order| matches!(order.side, Side::Buy))
        .collect();
    bids.sort_by(|left, right| {
        right
            .price_raw
            .cmp(&left.price_raw)
            .then_with(|| left.order_id.cmp(&right.order_id))
    });

    let mut asks: Vec<&ActiveOrder> = orders
        .values()
        .filter(|order| matches!(order.side, Side::Sell))
        .collect();
    asks.sort_by(|left, right| {
        left.price_raw
            .cmp(&right.price_raw)
            .then_with(|| left.order_id.cmp(&right.order_id))
    });

    let bids = bids
        .into_iter()
        .map(|order| snapshot_order_value(order, params))
        .collect::<Result<Vec<_>>>()?;
    let asks = asks
        .into_iter()
        .map(|order| snapshot_order_value(order, params))
        .collect::<Result<Vec<_>>>()?;

    Ok(Value::Record(vec![
        (
            "snapshotTimestampNs".to_string(),
            Value::Long(snapshot_timestamp_ns),
        ),
        (
            "snapshotBlockNumber".to_string(),
            Value::Union(1, Box::new(Value::Long(snapshot_block_number as i64))),
        ),
        (
            "lastBlockNumber".to_string(),
            match last_position {
                Some(position) => {
                    Value::Union(1, Box::new(Value::Long(position.block_number as i64)))
                }
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        (
            "lastTransactionHash".to_string(),
            match last_position {
                Some(position) => Value::Union(
                    1,
                    Box::new(Value::Fixed(
                        32,
                        parse_hash32(&position.transaction_hash_hex)?.to_vec(),
                    )),
                ),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        (
            "lastLogIndex".to_string(),
            match last_position {
                Some(position) => Value::Union(1, Box::new(Value::Long(position.log_index as i64))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        ("bids".to_string(), Value::Array(bids)),
        ("asks".to_string(), Value::Array(asks)),
        unreceived_field(),
    ]))
}

pub(super) fn snapshot_order_value(order: &ActiveOrder, params: &MarketParams) -> Result<Value> {
    Ok(Value::Record(vec![
        ("orderId".to_string(), Value::Long(order.order_id as i64)),
        ("owner".to_string(), Value::Fixed(20, order.owner.to_vec())),
        ("priceRaw".to_string(), Value::Long(order.price_raw as i64)),
        (
            "price".to_string(),
            decimal_value_from_biguint(&round_to_scale_6(
                &BigUint::from(order.price_raw),
                &BigUint::from(params.price_precision),
            )),
        ),
        (
            "sizeRaw".to_string(),
            decimal_value_from_biguint(&order.size_raw),
        ),
        (
            "size".to_string(),
            decimal_value_from_biguint(&round_to_scale_6(&order.size_raw, &params.size_precision)),
        ),
    ]))
}
