use super::*;

#[test]
fn decodes_flipped_order_created_as_order_created() {
    let data_words = abi_words(
        "0x\
         0000000000000000000000000000000000000000000000000000000002ec7130\
         0000000000000000000000000000000000000000000000000000000000000000\
         000000000000000000000000f7fb0e8ee62d9fcb03400da745ca6e7bf3ca4a09\
         000000000000000000000000000000000000000000000000000001e264acb54f\
         000000000000000000000000000000000000000000000000000000000024eb2c\
         000000000000000000000000000000000000000000000000000000000024ed20\
         0000000000000000000000000000000000000000000000000000000000000001",
    )
    .unwrap();

    let payload =
        decode_flip_order_created_payload(&data_words, FLIPPED_ORDER_CREATED_TOPIC0).unwrap();
    match payload {
        EventPayload::OrderCreated {
            source_event_type,
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
            flipped_id,
            flipped_price_raw,
        } => {
            assert_eq!(source_event_type, SourceEventType::FlippedOrderCreated);
            assert_eq!(order_id, 49_049_904);
            assert_eq!(
                address_hex(&owner),
                "0xf7fb0e8ee62d9fcb03400da745ca6e7bf3ca4a09"
            );
            assert_eq!(side, Side::Buy);
            assert_eq!(price_raw, 2_419_500);
            assert_eq!(size_raw, BigUint::from(2_071_863_276_879u64));
            assert_eq!(flipped_id, 0);
            assert_eq!(flipped_price_raw, 2_420_000);
        }
        _ => panic!("expected normalized OrderCreated payload"),
    }
}

#[test]
fn snapshot_metadata_uses_last_applied_market_position() {
    let params = MarketParams {
        price_precision: 100_000_000,
        size_precision: BigUint::from(1_000_000_000u64),
    };
    let mut orders: HashMap<u64, ActiveOrder> = HashMap::new();
    let last_position = Some(PersistedPosition {
        block_number: 82779718,
        transaction_index: 2,
        log_index: 2,
        transaction_hash_hex: format!("0x{}", "11".repeat(32)),
        block_hash_hex: None,
    });

    let value = build_snapshot_avro(
        1_782_061_500_000_000_000,
        9_900_001,
        &orders,
        last_position.as_ref(),
        &params,
    )
    .unwrap();
    let fields = match value {
        Value::Record(fields) => fields,
        other => panic!("expected snapshot record, got {other:?}"),
    };
    assert_eq!(optional_long(&fields, "lastBlockNumber"), Some(82779718));
    assert_eq!(optional_long(&fields, "lastLogIndex"), Some(2));

    // A later snapshot must not restore an order removed by crossing evidence.
    orders.insert(
        1,
        ActiveOrder {
            order_id: 1,
            owner: [0; 20],
            side: Side::Buy,
            price_raw: 101,
            size_raw: BigUint::from(2u64),
            last_block_number: 1,
            last_transaction_hash: [0; 32],
            last_log_index: 0,
            last_timestamp_ns: 1,
        },
    );
    let event = DecodedEvent {
        block_number: 2,
        transaction_index: 0,
        log_index: 0,
        timestamp_ns: 2,
        transaction_hash: [0; 32],
        block_hash: None,
        payload: EventPayload::OrderCreated {
            source_event_type: SourceEventType::OrderCreated,
            order_id: 2,
            owner: [0; 20],
            side: Side::Sell,
            price_raw: 100,
            size_raw: BigUint::from(2u64),
            flipped_id: 0,
            flipped_price_raw: 0,
        },
    };
    remove_crossed_orders(&mut orders, &event, &params, "KURU1.MONUSDC").unwrap();
    assert!(orders.is_empty());

    let book = normalizer_from_active_orders(orders.values(), &params).unwrap();
    let update = book
        .book_snapshot(2, monte_core::InstrumentId::from("KURU1.MONUSDC"))
        .unwrap();
    let monte_engine::MarketDataUpdatePayload::Snapshot(
        monte_engine::SnapshotUpdate::BookSnapshot(snapshot),
    ) = &update.payload
    else {
        panic!("expected a book snapshot");
    };
    assert!(snapshot.bids.is_empty());
}

/// As `replay_never_starts_from_a_book_not_yet_received` in `crystal::tests`,
/// for the replay KURU1 has to itself.
#[test]
fn replay_never_starts_from_a_book_not_yet_received() {
    use crate::onchain::engine::set_received_timestamp;
    use crate::onchain::files::{WindowFile, publish};
    use crate::replay::HistoricalReplayRun;

    const MS: i64 = 1_000_000;
    const MINUTE: i64 = 60_000 * MS;
    let base = 1_800_000_000_000_000_000_i64;
    let address = format!("0x{}", "11".repeat(20));
    let params = MarketParams {
        price_precision: 100_000_000,
        size_precision: BigUint::from(1_000_000_000u64),
    };
    let order = |order_id: u64| ActiveOrder {
        order_id,
        owner: [0; 20],
        side: Side::Buy,
        price_raw: 2_000_000,
        size_raw: BigUint::from(1_000_000_000u64),
        last_block_number: 1,
        last_transaction_hash: [0; 32],
        last_log_index: 0,
        last_timestamp_ns: 1,
    };
    // When each packet replays after `base`, in ms. Order 2 is in a block
    // stamped 1s before `base` and received 500ms after it.
    let replay = |name: &str, received_ms: Option<i64>, earlier: bool| {
        let root = std::env::temp_dir().join(format!("kuru-seed-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let dir = |dataset: &str| root.join("kuru").join(dataset).join(&address);
        crate::replay::recorded_markets::write_legacy_market(
            &dir("incremental"),
            "kuru",
            "KURU1.MONUSDC",
            json!({}),
            json!({}),
        );
        let write = |dataset: &str, mut row: Value, received: Option<i64>, start_ns: i64| {
            set_received_timestamp(&mut row, received).unwrap();
            let file = WindowFile {
                market_dir: dir(dataset),
                start_ns,
                end_ns: start_ns + MINUTE,
                schema: match dataset {
                    "snapshot" => avro::snapshot_schema(),
                    _ => avro::incremental_schema(),
                },
                rows: &[row],
                metadata: &[],
            };
            publish(&file, apache_avro::Codec::Null, None).unwrap();
        };
        let snapshot = |stamp: i64, block: u64, ids: &[u64]| {
            let orders = ids.iter().map(|id| (*id, order(*id))).collect();
            let position = PersistedPosition {
                block_number: block,
                transaction_index: 0,
                log_index: 0,
                transaction_hash_hex: format!("0x{}", "11".repeat(32)),
                block_hash_hex: None,
            };
            build_snapshot_avro(stamp, block, &orders, Some(&position), &params).unwrap()
        };
        let created = |stamp: i64, block_number: u64, order_id: u64| {
            let event = DecodedEvent {
                block_number,
                transaction_index: 0,
                log_index: 0,
                timestamp_ns: stamp,
                transaction_hash: [0; 32],
                block_hash: None,
                payload: EventPayload::OrderCreated {
                    source_event_type: SourceEventType::OrderCreated,
                    order_id,
                    owner: [0; 20],
                    side: Side::Buy,
                    price_raw: 2_000_000,
                    size_raw: BigUint::from(1_000_000_000u64),
                    flipped_id: 0,
                    flipped_price_raw: 0,
                },
            };
            avro::build_incremental_avro(&event, &params).unwrap()
        };
        let received = received_ms.map(|ms| base + ms * MS);
        let before = base - MINUTE;
        // Kuru replay reads events from a while before its snapshot.
        write(
            "incremental",
            created(before - 1_000 * MS, 900, 1),
            None,
            before - MINUTE,
        );
        write(
            "incremental",
            created(base - 1_000 * MS, 1_010, 2),
            received,
            before,
        );
        write(
            "incremental",
            created(base + 10_000 * MS, 1_020, 3),
            None,
            base,
        );
        if earlier {
            write(
                "snapshot",
                snapshot(before, 1_000, &[1]),
                received.map(|_| before),
                before,
            );
        }
        write("snapshot", snapshot(base, 1_010, &[1, 2]), received, base);

        let run = HistoricalReplayRun::from_paths(
            Some(root.clone()),
            [monte_core::InstrumentId::from("KURU1.MONUSDC")],
            base as u64,
            (base + MINUTE) as u64,
        )
        .unwrap();
        let mut stream = run.load_continuous_packet_stream(MINUTE as u64).unwrap();
        let times: Vec<_> = stream
            .by_ref()
            .map(|packet| (packet.timestamp() as i64 - base) / MS)
            .collect();
        stream.take_error().unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        times
    };

    assert_eq!(replay("earlier", Some(500), true), [500, 10_000]);
    assert_eq!(replay("alone", Some(500), false), [500, 10_000]);
    assert_eq!(replay("received", Some(0), true), [0, 10_000]);
    assert_eq!(replay("backfill", None, true), [0, 10_000]);
}

fn optional_long(fields: &[(String, Value)], name: &str) -> Option<i64> {
    let value = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))?;
    match value {
        Value::Union(_, value) => match value.as_ref() {
            Value::Long(value) => Some(*value),
            Value::Null => None,
            other => panic!("expected optional long for {name}, got {other:?}"),
        },
        other => panic!("expected optional long for {name}, got {other:?}"),
    }
}
