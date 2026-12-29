use super::*;
use std::fs;

fn event(timestamp_ns: i64, block_number: i64, event_type: StoredEventType) -> StoredEvent {
    StoredEvent {
        timestamp_ns,
        block_number,
        transaction_index: Some(0),
        log_index: 3,
        transaction_hash: Some("0xhash".into()),
        event_type,
        side: StoredSide::Buy,
        price_raw: "26819000".into(),
        order_id: "26819000:2199023255554".into(),
        size_raw: Some("2000000".into()),
        fill_raw: None,
        remaining_raw: None,
        received_raw: None,
        maker: String::new(),
        received_timestamp_ns: None,
    }
}

fn snapshot(timestamp_ns: i64, block_number: i64) -> StoredSnapshot {
    StoredSnapshot {
        received_timestamp_ns: None,
        snapshot_timestamp_ns: timestamp_ns,
        block_number,
        block_hash: format!("0x{block_number:x}"),
        orders: vec![StoredSnapshotOrder {
            side: StoredSide::Sell,
            price_raw: "26839000".into(),
            order_id: "26839000:7".into(),
            size_raw: "14364374437372559884288".into(),
        }],
    }
}

#[test]
fn window_files_round_trip_events_and_every_snapshot() {
    let dir = std::env::temp_dir().join(format!("crystal_store_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let addr = "0xabc";
    let start = 1_699_999_200_000_000_000;
    let window = (start, start + 900_000_000_000);
    let events = vec![
        event(start + 1, 10, StoredEventType::OrderPlaced),
        StoredEvent {
            fill_raw: Some("600000".into()),
            remaining_raw: Some("1400000".into()),
            received_raw: Some("22000000000000000000".into()),
            size_raw: None,
            maker: "0xowner".into(),
            ..event(start + 2, 11, StoredEventType::Fill)
        },
    ];
    let path = write_test_file(&dir, "incremental", addr, &events, window);
    assert!(path.starts_with(incremental_partition_root(&dir, addr)));
    assert_eq!(read_incremental_file(&path).unwrap(), events);

    // A window's snapshot file holds one snapshot per minute.
    let snapshots: Vec<_> = (0..15)
        .map(|minute| snapshot(start + minute * 60_000_000_000, 10 + minute))
        .collect();
    let path = write_test_file(&dir, "snapshot", addr, &snapshots, window);
    assert!(path.starts_with(snapshot_partition_root(&dir, addr)));
    assert_eq!(read_snapshot_file(&path).unwrap(), snapshots);
    let _ = fs::remove_dir_all(&dir);
}

/// The schema before `receivedRaw`. Archives written against it are still on
/// disk, so reading one must yield no received amount rather than fail.
const LEGACY_INCREMENTAL_SCHEMA: &str = r#"{"type":"record","name":"CrystalMarketEvent","namespace":"monte.crystal.incremental.v1","fields":[{"name":"timestampNs","type":"long"},{"name":"blockNumber","type":"long"},{"name":"transactionIndex","type":["null","long"],"default":null},{"name":"logIndex","type":"long"},{"name":"transactionHash","type":["null","string"],"default":null},{"name":"eventType","type":{"type":"enum","name":"CrystalEventType","symbols":["OrderPlaced","OrderCanceled","OrderDecreased","Fill"]}},{"name":"side","type":{"type":"enum","name":"CrystalSide","symbols":["Buy","Sell"]}},{"name":"priceRaw","type":"string"},{"name":"orderId","type":"string"},{"name":"sizeRaw","type":["null","string"],"default":null},{"name":"fillRaw","type":["null","string"],"default":null},{"name":"remainingRaw","type":["null","string"],"default":null},{"name":"maker","type":"string","default":""}]}"#;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LegacyStoredEvent {
    timestamp_ns: i64,
    block_number: i64,
    transaction_index: Option<i64>,
    log_index: i64,
    transaction_hash: Option<String>,
    event_type: StoredEventType,
    side: StoredSide,
    price_raw: String,
    order_id: String,
    size_raw: Option<String>,
    fill_raw: Option<String>,
    remaining_raw: Option<String>,
    maker: String,
}

#[test]
fn a_fill_recorded_before_the_field_reads_back_with_no_received_amount() {
    let dir = std::env::temp_dir().join(format!("crystal_legacy_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("legacy.avro");

    let schema = Schema::parse_str(LEGACY_INCREMENTAL_SCHEMA).unwrap();
    let mut writer = apache_avro::Writer::new(&schema, fs::File::create(&path).unwrap());
    writer
        .append_ser(LegacyStoredEvent {
            timestamp_ns: 1,
            block_number: 10,
            transaction_index: Some(0),
            log_index: 3,
            transaction_hash: Some("0xhash".into()),
            event_type: StoredEventType::Fill,
            side: StoredSide::Buy,
            price_raw: "20000000".into(),
            order_id: "5".into(),
            size_raw: None,
            fill_raw: Some("600000".into()),
            remaining_raw: Some("1400000".into()),
            maker: "0xowner".into(),
        })
        .unwrap();
    writer.flush().unwrap();

    let rows = read_incremental_file(&path).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].received_raw, None);
    let (event, _, maker) = from_stored_event(&rows[0]).unwrap();
    assert_eq!(maker, "0xowner");
    let CrystalOrderEvent::Fill {
        fill_raw,
        received_raw,
        ..
    } = event
    else {
        panic!("expected a fill, got {event:?}");
    };
    assert_eq!(fill_raw, 600_000);
    assert_eq!(received_raw, None);
    let _ = fs::remove_dir_all(&dir);
}
