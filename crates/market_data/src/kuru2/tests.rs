use super::events::{DecodedRecord, Kuru2Event, LogContext, TradeFees};
use super::store::{
    INCREMENTAL, SNAPSHOT, StoredBand, StoredSide, StoredSnapshot, StoredSnapshotOrder,
    from_stored_event, read_incremental_file, read_snapshot_file, to_stored_event, write_test_file,
};
use super::*;
use monte_venues::kuru2::packed::{BookRecord, BookRecordKind, Outcome, PassiveBand, TradeRecord};

/// Two real markets, as their definitions describe them.
fn test_config() -> Kuru2Config {
    let config: Kuru2Config = serde_json::from_value(serde_json::json!({"markets": [
        {
            "symbol": "MONUSDC",
            "address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
            "base_decimals": 18,
            "quote_decimals": 6,
            "price_precision": 100_000_000,
            "size_precision": "10000000000",
            "tick_size": 100,
            "passive_spread_ticks": 100
        },
        {
            "symbol": "WETHUSDC",
            "address": "0x8121EE960066e4344A213F9aC7502395502aEe7a",
            "base_decimals": 18,
            "quote_decimals": 6,
            "price_precision": 10_000,
            "size_precision": "10000000000",
            "tick_size": 100,
            "passive_spread_ticks": 100
        }
    ]}))
    .unwrap();
    config.validate().unwrap();
    config
}

#[test]
fn a_market_scales_prices_and_sizes_and_names_its_instrument() {
    let config = test_config();
    let mon = &config.markets[0];
    assert_eq!(mon.instrument(), "KURU2.MONUSDC");
    assert_eq!(mon.base_size_multiplier(), 100_000_000);
    assert_eq!(mon.price(2_061_500), 0.020615);
    assert_eq!(mon.size(25_000_000_000), 2.5);
}

#[test]
fn config_rejects_a_size_precision_that_does_not_divide_the_base_unit() {
    let mut market = test_config().markets[0].clone();
    market.size_precision = "3".to_owned();
    assert!(market.validate().is_err());
    market.size_precision = "10000000000".to_owned();
    market.symbol = "MON/USDC".to_owned();
    assert!(market.validate().is_err());
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("kuru2-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn ctx() -> LogContext {
    LogContext {
        timestamp_ns: 1_760_000_000_000_000_000,
        block_number: 113_639_500,
        transaction_index: 4,
        log_index: 9,
        transaction_hash: "0xabcd".to_owned(),
        account_id: Some(4),
        executor: Some("0x59e6538f278a9ca33533cf64d7c63ecd59a3d556".to_owned()),
        client_order_id: Some(format!("0x{}", "11".repeat(32))),
    }
}

fn records() -> Vec<DecodedRecord> {
    let book = |kind, outcome| BookRecord {
        user_id: 4,
        slot_idx: 55,
        is_buy: false,
        kind,
        outcome,
        price: 2_061_600,
        size: 9_701_202_949_166,
        order_id: 396_558,
        operation_index: 6,
        min_size_after_block: 0,
        maker_fee_pps: 1_000,
    };
    let events = vec![
        Kuru2Event::Book(book(BookRecordKind::Live, Outcome::Rested)),
        Kuru2Event::Book(book(BookRecordKind::Delete, Outcome::Cancelled)),
        Kuru2Event::Book(book(BookRecordKind::Sentinel, Outcome::PostOnlyNotPlaced)),
        Kuru2Event::Trade(
            TradeRecord {
                user_id: 4,
                slot_idx: 61,
                maker_is_buy: true,
                passive: false,
                match_end: true,
                outcome: Outcome::Filled,
                price: 2_081_500,
                fill_size: 197_841_228_949,
                order_id: 309_457,
                operation_index: 0,
                updated_size: 9_410_614_211_839,
                maker_fee_pps: 1_000,
                replacement_slot: 0xff,
                trade_id: 2_082,
            },
            TradeFees {
                effective_taker_fee_pps: 2_000,
                builder: format!("0x{}", "00".repeat(20)),
                builder_fee_pps: 0,
            },
        ),
    ];
    let mut records: Vec<DecodedRecord> = events
        .into_iter()
        .enumerate()
        .map(|(index, event)| DecodedRecord {
            ctx: ctx(),
            record_index: index as u32,
            event,
        })
        .collect();
    records.push(DecodedRecord {
        ctx: LogContext {
            account_id: None,
            executor: None,
            client_order_id: None,
            ..ctx()
        },
        record_index: 0,
        event: Kuru2Event::PassiveBand(PassiveBand {
            low_price: 2_000_000,
            base_at_high: 5,
            quote_at_low: 7,
            total_shares: u128::from(u64::MAX) + 1,
        }),
    });
    records
}

/// Every record kind survives an Avro file and comes back as it was decoded
/// when read through the full `StoredEvent` representation.
#[test]
fn every_record_kind_round_trips_through_an_archive_file() {
    let dir = scratch("records");
    let rows: Vec<_> = records().iter().map(to_stored_event).collect();
    let path = write_test_file(&dir, "incremental", "0xmarket", &rows, (0, 900_000_000_000));
    let read = read_incremental_file(&path).unwrap();
    assert_eq!(read, rows);
    let decoded: Vec<DecodedRecord> = read
        .iter()
        .map(|row| from_stored_event(row).unwrap())
        .collect();
    assert_eq!(decoded, records());
    // The writer validates against the schema, so these resolve too.
    for row in &rows {
        apache_avro::to_value(row)
            .unwrap()
            .resolve(&INCREMENTAL)
            .unwrap();
    }
}

/// Replay's compact `ReplayEvent` projection decodes every record kind from an
/// Avro archive with exact parity against `from_stored_event`, except for the
/// three intentionally skipped columns (`executor`, `clientOrderId`, `builder`).
#[test]
fn replay_event_round_trips_all_record_kinds_with_parity() {
    let dir = scratch("replay-records");
    let rows: Vec<_> = records().iter().map(to_stored_event).collect();
    let path = write_test_file(&dir, "incremental", "0xmarket", &rows, (0, 900_000_000_000));

    let replay_rows: Vec<super::replay::ReplayEvent> = crate::avro_decode::read_all(&path).unwrap();
    let replay_decoded: Vec<DecodedRecord> = replay_rows
        .iter()
        .map(|row| super::replay::from_replay_event(row).unwrap())
        .collect();

    let expected: Vec<DecodedRecord> = rows
        .iter()
        .map(|row| {
            let mut rec = from_stored_event(row).unwrap();
            rec.ctx.executor = None;
            rec.ctx.client_order_id = None;
            if let Kuru2Event::Trade(_, fees) = &mut rec.event {
                fees.builder.clear();
            }
            rec
        })
        .collect();
    assert_eq!(replay_decoded, expected);
}

#[test]
fn replay_event_deserializer_rejects_invalid_numeric_strings() {
    let base = serde_json::to_value(to_stored_event(&records()[3])).unwrap();
    let invalid_cases: &[(&str, &str)] = &[
        ("sizeRaw", "not-a-number"),
        ("sizeRaw", "-1"),
        ("sizeRaw", ""),
        ("sizeRaw", "340282366920938463463374607431768211456"), // u128::MAX + 1
        ("orderId", "abc"),
        ("orderId", "-5"),
        ("orderId", ""),
        ("orderId", "18446744073709551616"), // u64::MAX + 1
        ("remainingSizeRaw", "bad-rem"),
        ("tradeId", "bad-trade"),
        ("quoteAtLow", "-10"),
        ("totalShares", "340282366920938463463374607431768211456"),
    ];
    for &(field, bad_value) in invalid_cases {
        let mut val = base.clone();
        val[field] = serde_json::Value::String(bad_value.to_owned());
        let err = serde_json::from_value::<super::replay::ReplayEvent>(val)
            .err()
            .unwrap_or_else(|| panic!("expected {field}={bad_value:?} to fail deserialization"));
        let msg = err.to_string();
        let expected_quoted = format!("{bad_value:?}");
        assert!(
            msg.contains(&expected_quoted),
            "expected error for {field}={bad_value:?} to mention {expected_quoted}, got: {msg}"
        );
    }
}

#[test]
fn replay_event_defaults_omitted_optional_fields() {
    let mut val = serde_json::to_value(to_stored_event(&records()[0])).unwrap();
    let obj = val.as_object_mut().unwrap();
    for field in [
        "remainingSizeRaw",
        "tradeId",
        "quoteAtLow",
        "totalShares",
        "receivedTimestampNs",
        "executor",
        "clientOrderId",
        "builder",
    ] {
        obj.remove(field);
    }
    let replay_row: super::replay::ReplayEvent = serde_json::from_value(val).unwrap();
    let decoded = super::replay::from_replay_event(&replay_row).unwrap();
    let mut expected = records().into_iter().next().unwrap();
    expected.ctx.executor = None;
    expected.ctx.client_order_id = None;
    assert_eq!(decoded, expected);
}

#[test]
fn a_snapshot_round_trips_through_an_archive_file() {
    let dir = scratch("snapshot");
    let snapshot = StoredSnapshot {
        received_timestamp_ns: None,
        snapshot_timestamp_ns: 60_000_000_000,
        block_number: 113_639_600,
        block_hash: "0xfeed".to_owned(),
        orders: vec![StoredSnapshotOrder {
            side: StoredSide::Sell,
            price_raw: 2_061_600,
            order_id: "396558".to_owned(),
            user_id: 4,
            slot_idx: 55,
            size_raw: "9701202949166".to_owned(),
            min_size_after_block: 0,
            maker_fee_pps: 1_000,
        }],
        passive_bands: vec![StoredBand {
            low_price: 2_000_000,
            base_at_high: "5".to_owned(),
            quote_at_low: "7".to_owned(),
            total_shares: "11".to_owned(),
        }],
    };
    apache_avro::to_value(&snapshot)
        .unwrap()
        .resolve(&SNAPSHOT)
        .unwrap();
    let path = write_test_file(
        &dir,
        "snapshot",
        "0xmarket",
        std::slice::from_ref(&snapshot),
        (0, 900_000_000_000),
    );
    assert_eq!(read_snapshot_file(&path).unwrap(), vec![snapshot]);
}

/// A writer stopped while publishing a window leaves one market a window ahead
/// of another. Each book comes from its own newest snapshot; recording resumes
/// after the laggard's block, and the leader is reported ahead so the engine
/// holds it back through its own.
#[test]
fn recovery_reads_each_market_at_its_own_newest_snapshot() {
    use super::venue::recover;
    use crate::onchain::SeedBlock;

    let dir = scratch("recover");
    let markets = test_config().markets[..2].to_vec();
    let snapshot = |ts: i64, block: i64, order_id: &str| StoredSnapshot {
        received_timestamp_ns: None,
        snapshot_timestamp_ns: ts,
        block_number: block,
        block_hash: format!("0x{block:x}"),
        orders: vec![StoredSnapshotOrder {
            side: StoredSide::Buy,
            price_raw: 100,
            order_id: order_id.to_owned(),
            user_id: 4,
            slot_idx: 0,
            size_raw: "1".to_owned(),
            min_size_after_block: 0,
            maker_fee_pps: 0,
        }],
        passive_bands: Vec::new(),
    };
    let window = |n: i64| (n * 900_000_000_000, (n + 1) * 900_000_000_000);
    let leader = markets[0].address.to_ascii_lowercase();
    let laggard = markets[1].address.to_ascii_lowercase();
    write_test_file(
        &dir,
        "snapshot",
        &leader,
        &[snapshot(window(0).0, 10, "11")],
        window(0),
    );
    write_test_file(
        &dir,
        "snapshot",
        &leader,
        &[snapshot(window(1).0, 20, "12")],
        window(1),
    );
    write_test_file(
        &dir,
        "snapshot",
        &laggard,
        &[snapshot(window(0).0, 10, "21")],
        window(0),
    );

    let seed = recover(&dir, &markets, i64::MAX).unwrap().unwrap();
    assert_eq!(seed.at, SeedBlock::At(10));
    assert_eq!(seed.ahead, [(0, 20)]);
    let order_ids: Vec<String> = seed
        .state
        .books
        .iter()
        .map(|book| book.stored_snapshot(0, 10, "").orders[0].order_id.clone())
        .collect();
    assert_eq!(order_ids, ["12", "21"]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every market is fetched in one `eth_getLogs`, so a pass costs one request
/// however many markets there are.
#[test]
fn every_market_is_fetched_in_one_log_filter() {
    use crate::onchain::OnchainVenue;
    let config = test_config();
    let expected: Vec<String> = config
        .markets
        .iter()
        .map(|market| market.address.to_ascii_lowercase())
        .collect();
    let rpc = crate::evm_rpc::EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let filters = venue::Kuru2Venue::new(config, rpc).log_filters();
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0]["address"], serde_json::json!(expected));
    assert_eq!(expected.len(), 2);
}

/// The chain's aggregate view cannot rebuild the book, so a wrong one stays in
/// use, and is reported at every check until the two agree.
#[tokio::test]
async fn a_book_that_differs_from_the_chain_is_reported_and_kept() {
    use super::venue::Kuru2Venue;
    use crate::evm_rpc::EvmRpcClient;
    use crate::onchain::{BlockRef, OnchainVenue};
    // `getL2Book`: where each array starts, then one bid and no asks.
    let words = [128_u64, 192, 256, 288, 1, 1_000_000, 1, 500, 0, 0];
    let view: String = words.iter().map(|word| format!("{word:064x}")).collect();
    let url = crate::test_env::serve_json(move |_, request| {
        let result = format!("0x{view}");
        (
            200,
            serde_json::json!({"jsonrpc": "2.0", "id": request["id"], "result": result}),
        )
    })
    .await;
    let mut config = test_config();
    config.markets.truncate(1);
    let venue = Kuru2Venue::new(config, EvmRpcClient::new(url, None, 5).unwrap());
    let mut state = venue.empty_state();
    let at = BlockRef {
        number: 100,
        hash: format!("0x{:064x}", 100),
        timestamp_ns: crate::recorder_common::now_timestamp_ns().unwrap(),
    };
    let recording = crate::events::recording::Recording::start();
    for _ in 0..2 {
        let outcome = venue.verify(&mut state, &at).await.unwrap();
        assert!(!outcome.state_changed);
        let mut events = recording.take();
        // The HTTP client logs too.
        events.retain(|event| event.contains_key("event"));
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["event"], "market_data.book.unrepaired");
        assert_eq!(events[0]["level"], "ERROR");
        assert_eq!(
            (&*events[0]["venue"], &*events[0]["symbol"]),
            ("kuru2", "MONUSDC")
        );
        assert!(events[0]["detail"].contains("(1000000, 500)"), "{events:?}");
    }
}
