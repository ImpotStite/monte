use super::*;
use monte_core::{InstrumentId, Side};

fn market() -> CrystalMarket {
    CrystalMarket {
        symbol: "MONUSDC".into(),
        address: format!("0x{}", "11".repeat(20)),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: "1000000000000000000000".into(),
        distance: 100,
        max_levels: 100,
    }
}

#[test]
fn decodes_mainnet_empty_book_at_block_106363482() {
    let record: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/crystal_monusdc_live_block.json"
    ))
    .unwrap();
    assert_eq!(record["block_number"].as_u64().unwrap(), 106363482);
    assert_eq!(
        record["router_address"].as_str().unwrap(),
        "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD"
    );
    let market: CrystalMarket = serde_json::from_value(record["market"].clone()).unwrap();
    let snapshot = decode_snapshot(
        &market,
        record["timestamp_ns"].as_i64().unwrap().try_into().unwrap(),
        record["snapshot"].as_str().unwrap(),
    )
    .unwrap();
    assert!(snapshot.bids.is_empty());
    assert!(snapshot.asks.is_empty());
    assert!(record["trades"].as_array().unwrap().is_empty());
}

fn word(value: u128) -> String {
    format!("{value:064x}")
}

fn snapshot() -> String {
    // Price .02 USDC/MON = 20,000,000 raw. Bid has 2 USDC = 100 MON.
    // Ask .021 USDC/MON has 50 MON.
    format!(
        "0x{}{}{}{}{}{:032x}{:032x}{}{:032x}{:032x}",
        word(20_000_000),
        word(21_000_000),
        word(128),
        word(192),
        word(32),
        20_000_000_u128,
        2_000_000_u128,
        word(32),
        21_000_000_u128,
        50 * 10_u128.pow(18)
    )
}

#[test]
fn snapshot_normalizes_bid_quote_and_ask_base() {
    let book = decode_snapshot(&market(), 123, &snapshot()).unwrap();
    assert_eq!(book.timestamp, 123);
    assert_eq!(book.instrument.as_str(), "CRYSTAL.MONUSDC");
    assert!((book.bids[0].price - 0.02).abs() < 1e-12);
    assert!((book.bids[0].quantity() - 100.0).abs() < 1e-10);
    assert!((book.asks[0].price - 0.021).abs() < 1e-12);
    assert_eq!(book.asks[0].quantity(), 50.0);
}

#[test]
fn empty_snapshot_and_different_token_decimals() {
    let raw = format!(
        "0x{}{}{}{}{}{}",
        word(0),
        word(0),
        word(128),
        word(160),
        word(0),
        word(0)
    );
    let book = decode_snapshot(&market(), 0, &raw).unwrap();
    assert!(book.bids.is_empty() && book.asks.is_empty());
    let mut btc = market();
    btc.base_decimals = 8;
    btc.scale_factor = "1000".into();
    assert!((btc.price(1_000_000) - 100_000.0).abs() < 1e-8);
}

#[test]
fn malformed_abi_and_bad_configuration_fail() {
    assert!(decode_snapshot(&market(), 0, "0x00").is_err());
    let bad_offset = snapshot().replacen(&word(128), &word(129), 1);
    assert!(decode_snapshot(&market(), 0, &bad_offset).is_err());
    let mut invalid = market();
    invalid.scale_factor = "0".into();
    assert!(snapshot_call(&invalid).is_err());
    invalid = market();
    invalid.symbol = "../MON".into();
    assert!(invalid.validate().is_err());
    invalid = market();
    invalid.address = format!("0x{}", "00".repeat(20));
    assert!(invalid.validate().is_err());
}

#[test]
fn calldata_uses_router_signature_and_exact_price_buckets() {
    let call = snapshot_call(&market()).unwrap();
    assert_eq!(call.len(), 2 + 8 + 4 * 64);
    assert_eq!(&call[10 + 2 * 64..10 + 3 * 64], word(1));
    // Verify hashing against constants in the upstream Solidity source.
    assert_eq!(
        decode::topic("Fill(address,address,uint256,uint256)"),
        "0xa195980963150be5fcca4acd6a80bf5a9de7f9c862258501b7c705e7d2c2d2f4"
    );
}

#[test]
fn order_by_order_archive_round_trip() {
    use super::store::{
        StoredEvent, StoredEventType, StoredSide, StoredSnapshot, StoredSnapshotOrder,
        write_test_file,
    };
    use monte_engine::{MarketDataUpdatePayload, TradeOrderUpdate};

    let dir = std::env::temp_dir().join(format!(
        "crystal-obo-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let market = market();
    let address = market.address.to_ascii_lowercase();
    let config = CrystalConfig {
        router_address: format!("0x{}", "22".repeat(20)),
        markets: vec![market.clone()],
    };
    write_sidecars(&dir, &config);

    let base = 1_800_000_000_000_000_000_i64;
    // Seed snapshot at block 1000: bid id 5 (100 base), ask id 6 (50 base).
    let snapshot = StoredSnapshot {
        received_timestamp_ns: None,
        snapshot_timestamp_ns: base,
        block_number: 1000,
        block_hash: "0xseed".into(),
        orders: vec![
            StoredSnapshotOrder {
                side: StoredSide::Buy,
                price_raw: "20000000".into(),
                order_id: "5".into(),
                size_raw: "2000000".into(),
            },
            StoredSnapshotOrder {
                side: StoredSide::Sell,
                price_raw: "21000000".into(),
                order_id: "6".into(),
                size_raw: (50u128 * 10u128.pow(18)).to_string(),
            },
        ],
    };
    write_test_file(
        &dir,
        "snapshot",
        &address,
        std::slice::from_ref(&snapshot),
        (
            snapshot.snapshot_timestamp_ns,
            snapshot.snapshot_timestamp_ns,
        ),
    );

    let event = |block: i64, log: i64, event_type, side, price: &str, id: &str| StoredEvent {
        timestamp_ns: base + block * 1_000_000_000,
        block_number: 1000 + block,
        transaction_index: Some(0),
        log_index: log,
        transaction_hash: Some(format!("0x{block:x}")),
        event_type,
        side,
        price_raw: price.into(),
        order_id: id.into(),
        size_raw: None,
        fill_raw: None,
        remaining_raw: None,
        received_raw: None,
        maker: String::new(),
        received_timestamp_ns: None,
    };
    let events = vec![
        // block 1001: place a new bid id 7.
        StoredEvent {
            size_raw: Some("975000".into()),
            ..event(
                1,
                0,
                StoredEventType::OrderPlaced,
                StoredSide::Buy,
                "19500000",
                "7",
            )
        },
        // block 1002: taker sell fills 30 base of bid id 5, leaving 70.
        StoredEvent {
            fill_raw: Some("600000".into()),
            remaining_raw: Some("1400000".into()),
            maker: "0xowner".into(),
            ..event(
                2,
                0,
                StoredEventType::Fill,
                StoredSide::Buy,
                "20000000",
                "5",
            )
        },
        // block 1003: cancel ask id 6.
        StoredEvent {
            size_raw: Some((50u128 * 10u128.pow(18)).to_string()),
            ..event(
                3,
                0,
                StoredEventType::OrderCanceled,
                StoredSide::Sell,
                "21000000",
                "6",
            )
        },
    ];
    let range_ns = (
        events[0].timestamp_ns,
        events[events.len() - 1].timestamp_ns,
    );
    write_test_file(&dir, "incremental", &address, &events, range_ns);

    let source = replay::CrystalHistoricalSource;
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let packets = source
        .load_packets(
            &dir,
            &instrument,
            base as u64,
            (base + 10 * 1_000_000_000) as u64,
            false,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();

    // Seed snapshot packet, then one packet per incremental event.
    assert_eq!(packets.len(), 4);
    let seed = packets[0].updates()[0].as_book_snapshot().unwrap();
    assert_eq!(seed.bids.len(), 1);
    assert_eq!(seed.asks.len(), 1);
    assert!((seed.bids[0].quantity() - 100.0).abs() < 1e-9);

    // The fill packet carries a combined trade+order update.
    let fill = &packets[2].updates()[0];
    let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(f)) = &fill.payload else {
        panic!("expected crystal fill");
    };
    assert_eq!(f.taker_side, Side::Sell);
    assert!((f.filled_size - 30.0).abs() < 1e-9);
    assert!((f.remaining_size - 70.0).abs() < 1e-9);
    assert_eq!(f.maker, "0xowner");
    // This row predates `receivedRaw`, so replay reports no fee rather than
    // a zero one.
    assert_eq!(f.received_size_raw, None);
    assert_eq!(f.fee_quote, None);

    // Replay the stream into a Feed and confirm the resulting order-by-order book.
    let mut feed = monte_feed::Feed::new("CRYSTAL.MONUSDC");
    for packet in &packets {
        for update in packet.updates() {
            if let Some(snapshot) = update.as_book_snapshot() {
                feed = monte_feed::Feed::from_levels(
                    "CRYSTAL.MONUSDC",
                    snapshot.bids.clone(),
                    snapshot.asks.clone(),
                );
            } else if let Some(obu) = update.as_order_book_update() {
                feed.apply_order_book_update(obu);
            }
        }
    }
    assert!((feed.buy_book().quantity_at(0.02) - 70.0).abs() < 1e-9);
    assert!((feed.buy_book().quantity_at(0.0195) - 50.0).abs() < 1e-9);
    assert!((feed.sell_book().quantity_at(0.021)).abs() < 1e-9);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn overlapping_files_after_a_restart_replay_each_log_once() {
    use super::store::write_test_file;
    use super::store::{StoredEvent, StoredEventType, StoredSide, StoredSnapshot};

    let dir = std::env::temp_dir().join(format!("crystal-overlap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let market = market();
    let address = market.address.to_ascii_lowercase();
    std::fs::create_dir_all(&dir).unwrap();
    let config = CrystalConfig {
        router_address: format!("0x{}", "22".repeat(20)),
        markets: vec![market],
    };
    write_sidecars(&dir, &config);

    let base = 1_800_000_000_000_000_000_i64;
    let snapshot = StoredSnapshot {
        received_timestamp_ns: None,
        snapshot_timestamp_ns: base,
        block_number: 1000,
        block_hash: "0xseed".into(),
        orders: vec![],
    };
    write_test_file(
        &dir,
        "snapshot",
        &address,
        std::slice::from_ref(&snapshot),
        (
            snapshot.snapshot_timestamp_ns,
            snapshot.snapshot_timestamp_ns,
        ),
    );
    let placed = |block: i64, log: i64, id: &str| StoredEvent {
        timestamp_ns: base + block * 1_000_000_000,
        block_number: 1000 + block,
        transaction_index: Some(0),
        log_index: log,
        transaction_hash: None,
        event_type: StoredEventType::OrderPlaced,
        side: StoredSide::Buy,
        price_raw: "20000000".into(),
        order_id: id.into(),
        size_raw: Some("1000000".into()),
        fill_raw: None,
        remaining_raw: None,
        received_raw: None,
        maker: String::new(),
        received_timestamp_ns: None,
    };
    // One OrdersUpdated log can carry several entries with the same position.
    let batch = vec![placed(1, 0, "7"), placed(1, 0, "8")];
    let load = |root: &std::path::Path| {
        write_sidecars(root, &config);
        replay::CrystalHistoricalSource
            .load_packets(
                root,
                &InstrumentId::from("CRYSTAL.MONUSDC"),
                base as u64,
                (base + 10 * 1_000_000_000) as u64,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap()
    };
    let second = 1_000_000_000;
    let mut recut = batch.clone();
    recut.push(placed(3, 4, "9"));
    // The same events published once, as the expected replay.
    let single = dir.join("single");
    write_test_file(
        &single,
        "snapshot",
        &address,
        std::slice::from_ref(&snapshot),
        (
            snapshot.snapshot_timestamp_ns,
            snapshot.snapshot_timestamp_ns,
        ),
    );
    write_test_file(
        &single,
        "incremental",
        &address,
        &recut,
        (base, base + 4 * second),
    );

    write_test_file(
        &dir,
        "incremental",
        &address,
        &batch,
        (base, base + 2 * second),
    );
    // A restart before the checkpoint re-cuts the batch from the same block
    // into a longer range, so the same logs land in a second file.
    write_test_file(
        &dir,
        "incremental",
        &address,
        &recut,
        (base, base + 4 * second),
    );

    let packets = load(&dir);
    let updates: usize = packets.iter().map(|packet| packet.updates().len()).sum();
    // Seed snapshot plus three order placements, none of them doubled.
    assert_eq!(updates, 4);
    assert_eq!(packets, load(&single));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A continuous replay runs an on-chain feed on the times its recorder
/// received each block, as live trading does: two blocks sharing a block
/// second replay as two packets, a block received after its replay window ends
/// is replayed in the next window rather than lost, and a block re-fetched
/// after a restart, with no receive time, never steps the feed back.
#[test]
fn a_continuous_replay_runs_on_receive_time() {
    use super::store::write_test_file;
    use super::store::{StoredEvent, StoredEventType, StoredSide, StoredSnapshot};
    use crate::replay::HistoricalReplayRun;

    let dir = std::env::temp_dir().join(format!("crystal-received-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let market = market();
    let address = market.address.to_ascii_lowercase();
    std::fs::create_dir_all(&dir).unwrap();
    let config = CrystalConfig {
        router_address: format!("0x{}", "22".repeat(20)),
        markets: vec![market],
    };
    write_sidecars(&dir, &config);

    const MS: i64 = 1_000_000;
    let base = 1_800_000_000_000_000_000_i64;
    let snapshot = StoredSnapshot {
        received_timestamp_ns: None,
        snapshot_timestamp_ns: base,
        block_number: 1000,
        block_hash: "0xseed".into(),
        orders: vec![],
    };
    write_test_file(
        &dir,
        "snapshot",
        &address,
        std::slice::from_ref(&snapshot),
        (base, base),
    );
    let placed = |block: i64, second: i64, received_ms: Option<i64>, id: &str| StoredEvent {
        timestamp_ns: base + second * 1_000 * MS,
        block_number: 1000 + block,
        transaction_index: Some(0),
        log_index: 0,
        transaction_hash: None,
        event_type: StoredEventType::OrderPlaced,
        side: StoredSide::Buy,
        price_raw: "20000000".into(),
        order_id: id.into(),
        size_raw: Some("1000000".into()),
        fill_raw: None,
        remaining_raw: None,
        received_raw: None,
        maker: String::new(),
        received_timestamp_ns: received_ms.map(|ms| base + ms * MS),
    };
    let rows = vec![
        placed(1, 10, Some(11_000), "1"),
        // Two blocks in the same block second, received 400ms apart.
        placed(2, 58, Some(58_400), "2"),
        placed(3, 58, Some(58_800), "3"),
        // Produced inside the first window, received after it ends.
        placed(4, 59, Some(61_000), "4"),
        // Re-fetched after a restart: no receive time, and a block time
        // before the last receive time.
        placed(5, 60, None, "5"),
        placed(6, 70, None, "6"),
    ];
    write_test_file(
        &dir,
        "incremental",
        &address,
        &rows,
        (base, base + 120 * 1_000 * MS),
    );

    let replay = HistoricalReplayRun::from_paths(
        Some(dir.clone()),
        [InstrumentId::from("CRYSTAL.MONUSDC")],
        base as u64,
        (base + 120 * 1_000 * MS) as u64,
    )
    .unwrap();
    let mut stream = replay
        .load_continuous_packet_stream((60 * 1_000 * MS) as u64)
        .unwrap();
    let packets: Vec<_> = stream.by_ref().collect();
    stream.take_error().unwrap();

    let ms = |packet: &monte_engine::MarketDataPacket| (packet.timestamp() as i64 - base) / MS;
    let order_ids = |packet: &monte_engine::MarketDataPacket| {
        packet
            .updates()
            .iter()
            .filter_map(|update| update.as_order_book_update())
            .map(|update| {
                update
                    .order_id
                    .as_str()
                    .trim_start_matches("20000000:")
                    .to_owned()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        packets.iter().map(ms).collect::<Vec<_>>(),
        vec![0, 11_000, 58_400, 58_800, 61_000, 61_000, 70_000]
    );
    assert_eq!(
        packets.iter().skip(1).map(order_ids).collect::<Vec<_>>(),
        vec![
            vec!["1"],
            vec!["2"],
            vec!["3"],
            vec!["4"],
            vec!["5"],
            vec!["6"]
        ]
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A snapshot is stamped on block time but can hold a block received after its
/// stamp. A replay starting there must not show that block sooner: it shows the
/// book once it was received, whether or not the segment before is there too.
#[test]
fn replay_never_starts_from_a_book_not_yet_received() {
    use super::store::{
        StoredEvent, StoredEventType, StoredSide, StoredSnapshot, StoredSnapshotOrder,
        write_test_file,
    };
    use crate::replay::HistoricalReplayRun;

    const MS: i64 = 1_000_000;
    const MINUTE: i64 = 60_000 * MS;
    let base = 1_800_000_000_000_000_000_i64;
    let market = market();
    let address = market.address.to_ascii_lowercase();
    let config = CrystalConfig {
        router_address: format!("0x{}", "22".repeat(20)),
        markets: vec![market],
    };
    // Each packet's time after `base`, in ms, and how many bids it leaves,
    // replaying from `base`. Order 1 is known all along. Order 2 is in a block
    // stamped 1s before `base` and received 500ms after it.
    let replay = |name: &str, received_ms: Option<i64>, earlier: bool| {
        let dir = std::env::temp_dir().join(format!("crystal-seed-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        write_sidecars(&dir, &config);
        let received_timestamp_ns = received_ms.map(|ms| base + ms * MS);
        let snapshot = |stamp: i64, block_number, received_timestamp_ns, ids: &[&str]| {
            StoredSnapshot {
                snapshot_timestamp_ns: stamp,
                block_number,
                block_hash: "0xseed".into(),
                orders: ids
                    .iter()
                    .map(|id| StoredSnapshotOrder {
                        side: StoredSide::Buy,
                        price_raw: "20000000".into(),
                        order_id: (*id).into(),
                        size_raw: "1000000".into(),
                    })
                    .collect(),
                received_timestamp_ns,
            }
        };
        let placed = |stamp: i64, block_number, received_timestamp_ns, id: &str| StoredEvent {
            timestamp_ns: stamp,
            block_number,
            transaction_index: Some(0),
            log_index: 0,
            transaction_hash: None,
            event_type: StoredEventType::OrderPlaced,
            side: StoredSide::Buy,
            price_raw: "20000000".into(),
            order_id: id.into(),
            size_raw: Some("1000000".into()),
            fill_raw: None,
            remaining_raw: None,
            received_raw: None,
            maker: String::new(),
            received_timestamp_ns,
        };
        let before = (base - MINUTE, base);
        let after = (base, base + MINUTE);
        if earlier {
            let received = received_ms.map(|_| base - MINUTE + 200 * MS);
            let row = snapshot(base - MINUTE, 1_000, received, &["1"]);
            write_test_file(&dir, "snapshot", &address, &[row], before);
            let row = placed(base - 1_000 * MS, 1_010, received_timestamp_ns, "2");
            write_test_file(&dir, "incremental", &address, &[row], before);
        }
        let row = snapshot(base, 1_010, received_timestamp_ns, &["1", "2"]);
        write_test_file(&dir, "snapshot", &address, &[row], after);
        let received = received_ms.map(|_| base + 11_500 * MS);
        let row = placed(base + 10_000 * MS, 1_020, received, "3");
        write_test_file(&dir, "incremental", &address, &[row], after);

        let run = HistoricalReplayRun::from_paths(
            Some(dir.clone()),
            [InstrumentId::from("CRYSTAL.MONUSDC")],
            base as u64,
            after.1 as u64,
        )
        .unwrap();
        let mut stream = run.load_continuous_packet_stream(MINUTE as u64).unwrap();
        let mut bids = 0;
        let packets: Vec<_> = stream
            .by_ref()
            .map(|packet| {
                for update in packet.updates() {
                    match update.as_order_book_update() {
                        Some(_) => bids += 1,
                        None => {
                            let levels = &update.as_book_snapshot().unwrap().bids;
                            bids = levels.iter().map(|level| level.orders().len()).sum();
                        }
                    }
                }
                ((packet.timestamp() as i64 - base) / MS, bids)
            })
            .collect();
        stream.take_error().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        packets
    };

    // No book until the snapshot was received, whatever else is on disk.
    let late = [(500, 2), (11_500, 3)];
    assert_eq!(replay("alone", Some(500), false), late);
    assert_eq!(replay("earlier", Some(500), true), late);
    // Received by the start, or never received live: used as it is.
    let whole = |at| [(at, 2), (11_500, 3)];
    assert_eq!(replay("received", Some(0), true), whole(0));
    assert_eq!(replay("backfill", None, true), [(0, 2), (10_000, 3)]);
}

/// Write each of `config`'s markets' sidecar into its market directory under
/// `root`, as the migration wrote them for segments without a header.
pub(super) fn write_sidecars(root: &std::path::Path, config: &CrystalConfig) {
    for market in &config.markets {
        crate::replay::recorded_markets::write_legacy_market(
            &store::incremental_partition_root(root, &market.address.to_ascii_lowercase()),
            "crystal",
            &market.instrument(),
            serde_json::to_value(market).unwrap(),
            serde_json::json!({"router_address": config.router_address}),
        );
    }
}
