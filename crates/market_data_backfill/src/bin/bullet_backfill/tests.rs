//! Invented-data unit and integration tests for `bullet_backfill`.

use crate::backfill::{
    BackfillConfig, DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS, MAX_BOOK_LEVELS_PER_SIDE,
    MAX_DEPTH_PER_SIDE, run_backfill,
};
use crate::client::{
    BulletArchiveClient, BulletArchiveOrigin, MAX_RETRY_AFTER, fetch_capped_bytes,
    parse_retry_after,
};
use apache_avro::Codec;
use monte_core::InstrumentId;
use monte_market_data::replay::HistoricalMarketDataReader;
use parquet::basic::{ConvertedType, DecimalType, LogicalType, Repetition, Type as PhysicalType};
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const US_PER_SEC: i64 = 1_000_000;
const US_PER_HOUR: i64 = 3_600 * US_PER_SEC;
/// 2026-12-20 00:00:00 UTC in microseconds.
const DAY_BASE_US: i64 = 1_797_724_800 * US_PER_SEC;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("monte-bullet-bf-{name}-{nanos}"));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn decimal_bytes(val_scaled: i128) -> FixedLenByteArray {
    FixedLenByteArray::from(val_scaled.to_be_bytes().to_vec())
}

fn write_markets_and_manifest(archive_root: &Path, l2_dates: &[&str], trade_dates: &[&str]) {
    let v1 = archive_root.join("v1");
    fs::create_dir_all(&v1).unwrap();
    fs::write(
        v1.join("markets.json"),
        r#"{
          "version": 1,
          "markets": [
            {"marketId": 1, "symbol": "BTC-USD", "baseAsset": "BTC", "quoteAsset": "USD", "tickSize": "1", "stepSize": "0.0001"}
          ]
        }"#,
    )
    .unwrap();
    let manifest = serde_json::json!({
        "version": 1,
        "datasets": {
            "l2": l2_dates,
            "trades": trade_dates,
        }
    });
    fs::write(
        v1.join("manifest.json"),
        serde_json::to_string(&manifest).unwrap(),
    )
    .unwrap();
}

#[allow(clippy::type_complexity)]
fn write_l2_parquet(path: &Path, rows: &[(i64, &str, u64, &str, &str, f64, f64)]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![
                Arc::new(
                    Type::primitive_type_builder("ts_event", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::TIMESTAMP_MICROS)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("epoch", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("sequence", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("event_type", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("side", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("price", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("size", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
            ])
            .build()
            .unwrap(),
    );
    let file = File::create(path).unwrap();
    let mut writer =
        SerializedFileWriter::new(file, schema, Arc::new(WriterProperties::builder().build()))
            .unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let ts: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let ep: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.1)).collect();
    let sq: Vec<i64> = rows.iter().map(|r| r.2 as i64).collect();
    let et: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.3)).collect();
    let sd: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.4)).collect();
    let px: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.5 * 1e9).round() as i128))
        .collect();
    let sz: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.6 * 1e9).round() as i128))
        .collect();

    macro_rules! write_col {
        ($ty:ty, $vals:expr) => {{
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<$ty>().write_batch(&$vals, None, None).unwrap();
            col.close().unwrap();
        }};
    }
    write_col!(parquet::data_type::Int64Type, ts);
    write_col!(parquet::data_type::ByteArrayType, ep);
    write_col!(parquet::data_type::Int64Type, sq);
    write_col!(parquet::data_type::ByteArrayType, et);
    write_col!(parquet::data_type::ByteArrayType, sd);
    write_col!(parquet::data_type::FixedLenByteArrayType, px);
    write_col!(parquet::data_type::FixedLenByteArrayType, sz);
    rg.close().unwrap();
    writer.close().unwrap();
}

fn write_trades_parquet(path: &Path, rows: &[(i64, i64, &str, f64, f64, bool)]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![
                Arc::new(
                    Type::primitive_type_builder("ts_event", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::TIMESTAMP_MICROS)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("trade_id", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("symbol", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("price", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("size", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("is_buyer_maker", PhysicalType::BOOLEAN)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                ),
            ])
            .build()
            .unwrap(),
    );
    let file = File::create(path).unwrap();
    let mut writer =
        SerializedFileWriter::new(file, schema, Arc::new(WriterProperties::builder().build()))
            .unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let ts: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let tid: Vec<i64> = rows.iter().map(|r| r.1).collect();
    let sym: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.2)).collect();
    let px: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.3 * 1e9).round() as i128))
        .collect();
    let sz: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.4 * 1e9).round() as i128))
        .collect();
    let bm: Vec<bool> = rows.iter().map(|r| r.5).collect();

    macro_rules! write_col {
        ($ty:ty, $vals:expr) => {{
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<$ty>().write_batch(&$vals, None, None).unwrap();
            col.close().unwrap();
        }};
    }
    write_col!(parquet::data_type::Int64Type, ts);
    write_col!(parquet::data_type::Int64Type, tid);
    write_col!(parquet::data_type::ByteArrayType, sym);
    write_col!(parquet::data_type::FixedLenByteArrayType, px);
    write_col!(parquet::data_type::FixedLenByteArrayType, sz);
    write_col!(parquet::data_type::BoolType, bm);
    rg.close().unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn conflates_to_100ms_caps_at_100_levels_and_replays_cleanly() {
    let dir = temp_dir("conflate_top100");
    let archive = dir.join("archive");
    let out_root = dir.join("out");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let mut l2 = Vec::new();
    for i in 0..105 {
        l2.push((
            DAY_BASE_US,
            "ep1",
            1,
            "snapshot",
            "bid",
            1000.0 + i as f64,
            1.0,
        ));
    }
    l2.push((DAY_BASE_US, "ep1", 1, "snapshot", "ask", 1200.0, 2.0));
    l2.push((DAY_BASE_US, "ep1", 1, "snapshot", "ask", 1201.0, 3.0));
    l2.push((DAY_BASE_US + 20_000, "ep1", 2, "delta", "bid", 1105.0, 5.0));
    l2.push((DAY_BASE_US + 60_000, "ep1", 3, "delta", "bid", 1105.0, 4.0));
    l2.push((
        DAY_BASE_US + 9 * US_PER_SEC,
        "ep1",
        4,
        "delta",
        "ask",
        1200.0,
        1.5,
    ));

    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &l2,
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(DAY_BASE_US + 50_000, 9001, "BTC-USD", 1105.0, 1.0, true)],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let cfg = BackfillConfig {
        market_data_root: out_root.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: DAY_BASE_US * 1_000,
        write_end_ns: (DAY_BASE_US + 15 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS,
        overwrite: false,
    };
    let summary = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(summary.markets_written, 1);
    assert_eq!(summary.trades_written, 1);
    assert_eq!(summary.l2_updates_written, 1);
    assert_eq!(summary.holes, 0);

    let reader = HistoricalMarketDataReader::new(Some(out_root.clone())).unwrap();
    let packets = reader
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (DAY_BASE_US * 1_000) as u64,
            ((DAY_BASE_US + 15 * US_PER_SEC) * 1_000) as u64,
        )
        .unwrap();
    let mut seen_snap_bids = Vec::new();
    let mut seen_trades = 0usize;
    for pkt in &packets {
        for upd in pkt.updates() {
            if let Some(snap) = upd.as_book_snapshot() {
                assert!(snap.bids.len() <= MAX_DEPTH_PER_SIDE);
                seen_snap_bids.push(snap.bids.len());
            }
            if upd.as_trade_update().is_some() {
                seen_trades += 1;
            }
        }
    }
    assert_eq!(seen_trades, 1);
    assert!(seen_snap_bids.iter().all(|&n| n == 100));
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn mid_hour_snapshot_and_hourly_comparison_mark_holes_and_keep_trades() {
    let dir = temp_dir("holes_and_hourly_check");
    let archive = dir.join("archive");
    let out_root = dir.join("out");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let h0 = DAY_BASE_US;
    let h1 = DAY_BASE_US + US_PER_HOUR;
    let l2 = vec![
        // 00:00:00 normal hourly snapshot
        (h0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
        (h0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
        // 00:00:05 delta
        (h0 + 5 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 3.0),
        // 00:01:05 mid-hour snapshot (>1s after hour) -> 60s hole from 00:00:05 to 00:01:05!
        (
            h0 + 65 * US_PER_SEC,
            "ep1",
            10,
            "snapshot",
            "bid",
            102.0,
            4.0,
        ),
        (
            h0 + 65 * US_PER_SEC,
            "ep1",
            10,
            "snapshot",
            "ask",
            103.0,
            4.0,
        ),
        // 00:59:50 delta (<30s before 01:00:00, so the 01:00:00 diff is a normal hourly mismatch)
        (h1 - 10 * US_PER_SEC, "ep1", 19, "delta", "bid", 102.0, 4.0),
        // 01:00:00.050 normal hourly snapshot (<=1s after hour) with a deliberate mismatch (bid 102=5 instead of 4)
        (h1 + 50_000, "ep1", 20, "snapshot", "bid", 102.0, 5.0),
        (h1 + 50_000, "ep1", 20, "snapshot", "ask", 103.0, 4.0),
    ];
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &l2,
    );
    // Trade inside the 60s hole must be kept!
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(h0 + 30 * US_PER_SEC, 42, "BTC-USD", 101.0, 0.5, true)],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let cfg = BackfillConfig {
        market_data_root: out_root.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: h0 * 1_000,
        write_end_ns: (h1 + 10 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(3600),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let summary = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(summary.holes, 1);
    assert_eq!(summary.hole_total_ns, 60 * 1_000_000_000);
    assert_eq!(summary.trades_written, 1);
    assert_eq!(summary.hourly_snapshots_checked, 1);
    assert_eq!(summary.hourly_snapshot_mismatches, 1);
    assert_eq!(summary.hourly_snapshot_top100_mismatches, 1);

    let reader = HistoricalMarketDataReader::new(Some(out_root.clone())).unwrap();
    let packets = reader
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (h0 * 1_000) as u64,
            ((h1 + 10 * US_PER_SEC) * 1_000) as u64,
        )
        .unwrap();
    let empty_snaps = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter(|u| {
            u.as_book_snapshot()
                .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
        })
        .count();
    assert_eq!(empty_snaps, 1);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn back_to_back_ranges_across_two_days_match_single_range_without_overwrite() {
    let dir = temp_dir("back_to_back_two_days");
    let archive = dir.join("archive");
    write_markets_and_manifest(
        &archive,
        &["2026-12-20", "2026-12-21"],
        &["2026-12-20", "2026-12-21"],
    );

    let d1_end = DAY_BASE_US + 24 * US_PER_HOUR;
    let a_us = d1_end - 900 * US_PER_SEC; // 23:45:00 Dec 20
    let b_us = d1_end; // 00:00:00 Dec 21 (midnight boundary)
    let c_us = d1_end + 900 * US_PER_SEC; // 00:15:00 Dec 21

    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (
                a_us - 300 * US_PER_SEC,
                "ep1",
                1,
                "snapshot",
                "bid",
                100.0,
                1.0,
            ),
            (
                a_us - 300 * US_PER_SEC,
                "ep1",
                1,
                "snapshot",
                "ask",
                101.0,
                1.0,
            ),
            (a_us + 10 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 2.5),
            // Just before midnight: with 106ms delay, recv_ns crosses into Dec 21 [b, c)!
            (b_us - 50_000, "ep1", 3, "delta", "ask", 101.0, 3.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (a_us + 20 * US_PER_SEC, 1, "BTC-USD", 100.0, 0.2, true),
            (b_us - 20_000, 2, "BTC-USD", 101.0, 0.3, false),
        ],
    );
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[
            (b_us + 10_000, "ep1", 4, "snapshot", "bid", 100.0, 2.5),
            (b_us + 10_000, "ep1", 4, "snapshot", "ask", 101.0, 3.0),
            (b_us + 12 * US_PER_SEC, "ep1", 5, "delta", "bid", 100.0, 4.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[(b_us + 15 * US_PER_SEC, 3, "BTC-USD", 100.0, 0.4, true)],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let split_root = dir.join("split");
    let whole_root = dir.join("whole");

    // Import [a, b) then [b, c) with overwrite=false (no segment collision!).
    let cfg_ab = BackfillConfig {
        market_data_root: split_root.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: a_us * 1_000,
        write_end_ns: b_us * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 106,
        overwrite: false,
    };
    let cfg_bc = BackfillConfig {
        write_start_ns: b_us * 1_000,
        write_end_ns: c_us * 1_000,
        ..cfg_ab.clone()
    };
    let cfg_ac = BackfillConfig {
        market_data_root: whole_root.clone(),
        write_start_ns: a_us * 1_000,
        write_end_ns: c_us * 1_000,
        ..cfg_ab.clone()
    };

    run_backfill(&mut client, &cfg_ab).await.unwrap();
    run_backfill(&mut client, &cfg_bc).await.unwrap();
    run_backfill(&mut client, &cfg_ac).await.unwrap();

    let inst = InstrumentId::from("BULLET.BTCUSDCP");
    let p_split = HistoricalMarketDataReader::new(Some(split_root))
        .unwrap()
        .load_packets(&inst, (a_us * 1_000) as u64, (c_us * 1_000) as u64)
        .unwrap();
    let p_whole = HistoricalMarketDataReader::new(Some(whole_root))
        .unwrap()
        .load_packets(&inst, (a_us * 1_000) as u64, (c_us * 1_000) as u64)
        .unwrap();
    assert_eq!(
        p_split, p_whole,
        "split [a,b)+[b,c) must replay identically to [a,c)"
    );
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn missing_trades_while_l2_exists_errors_using_manifest() {
    let dir = temp_dir("missing_trades_manifest");
    let archive = dir.join("archive");
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (DAY_BASE_US, "ep1", 1, "snapshot", "bid", 100.0, 1.0),
            (DAY_BASE_US, "ep1", 1, "snapshot", "ask", 101.0, 1.0),
        ],
    );

    // 1. Not listed in manifest -> "not published yet"
    write_markets_and_manifest(&archive, &["2026-12-20"], &[]);
    let mut client =
        BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive.clone())).unwrap();
    let cfg = BackfillConfig {
        market_data_root: dir.join("out1"),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: DAY_BASE_US * 1_000,
        write_end_ns: (DAY_BASE_US + 60 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let err1 = run_backfill(&mut client, &cfg).await.unwrap_err();
    assert!(
        format!("{err1:#}").contains("not published yet"),
        "got: {err1:#}"
    );

    // 2. Listed in manifest -> "missing"
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
    let err2 = run_backfill(&mut client, &cfg).await.unwrap_err();
    assert!(format!("{err2:#}").contains("is missing"), "got: {err2:#}");
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn rejects_wrong_symbol_in_trades_and_enforces_http_caps() {
    let dir = temp_dir("wrong_sym_and_caps");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(DAY_BASE_US + 1_000, 1, "SOL-USD", 100.0, 1.0, false)],
    );
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let cfg = BackfillConfig {
        market_data_root: dir.join("out"),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: DAY_BASE_US * 1_000,
        write_end_ns: (DAY_BASE_US + 60 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let err = run_backfill(&mut client, &cfg).await.unwrap_err();
    assert!(format!("{err:#}").contains("SOL-USD"), "got: {err:#}");

    let ok_val = reqwest::header::HeaderValue::from_static("60");
    assert_eq!(
        parse_retry_after(Some(&ok_val)).unwrap(),
        Some(Duration::from_secs(60))
    );
    let big_val = reqwest::header::HeaderValue::from_static("9999");
    assert!(parse_retry_after(Some(&big_val)).is_err());
    assert_eq!(MAX_RETRY_AFTER, Duration::from_secs(300));

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    async fn serve(raw: &'static [u8]) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let h = tokio::spawn(async move {
            if let Ok((mut s, _)) = listener.accept().await {
                let mut buf = [0u8; 512];
                let _ = s.read(&mut buf).await;
                let _ = s.write_all(raw).await;
                let _ = s.shutdown().await;
            }
        });
        (format!("http://{addr}/v1/markets.json"), h)
    }
    let http = reqwest::Client::new();
    let (u1, h1) =
        serve(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n").await;
    assert!(fetch_capped_bytes(&http, &u1, 32).await.is_err());
    h1.await.unwrap();

    let (u2, h2) = serve(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n28\r\n0123456789012345678901234567890123456789\r\n0\r\n\r\n",
    )
    .await;
    assert!(fetch_capped_bytes(&http, &u2, 32).await.is_err());
    h2.await.unwrap();

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn range_ending_inside_hole_marks_invalidation_via_next_day_lookahead_and_trailing_threshold()
{
    // Part A: hole crosses midnight into next day's v1/l2 file (mid-hour snapshot at 00:05:00 Dec 21).
    let dir = temp_dir("end_inside_hole_next_day");
    let archive = dir.join("archive");
    write_markets_and_manifest(
        &archive,
        &["2026-12-20", "2026-12-21"],
        &["2026-12-20", "2026-12-21"],
    );
    let d1_end = DAY_BASE_US + 24 * US_PER_HOUR;
    let start_us = d1_end - 900 * US_PER_SEC; // 23:45:00 Dec 20
    let last_good_us = d1_end - 300 * US_PER_SEC; // 23:55:00 Dec 20
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (start_us, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
            (start_us, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
            (last_good_us, "ep1", 2, "delta", "bid", 100.0, 3.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(d1_end - 60 * US_PER_SEC, 10, "BTC-USD", 100.5, 0.5, true)],
    );
    // Next day's first row is a mid-hour recovery snapshot at 00:05:00 Dec 21 (> 1s after hour).
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[
            (
                d1_end + 300 * US_PER_SEC,
                "ep1",
                10,
                "snapshot",
                "bid",
                102.0,
                1.0,
            ),
            (
                d1_end + 300 * US_PER_SEC,
                "ep1",
                10,
                "snapshot",
                "ask",
                103.0,
                1.0,
            ),
        ],
    );

    let out_a = dir.join("out_a");
    let mut client =
        BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive.clone())).unwrap();
    let cfg_a = BackfillConfig {
        market_data_root: out_a.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: start_us * 1_000,
        write_end_ns: d1_end * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let sum_a = run_backfill(&mut client, &cfg_a).await.unwrap();
    assert_eq!(sum_a.holes, 1);
    assert_eq!(sum_a.hole_total_ns, 300 * 1_000_000_000);
    assert_eq!(sum_a.trailing_holes, 0);
    assert_eq!(sum_a.trades_written, 1);

    let reader_a = HistoricalMarketDataReader::new(Some(out_a)).unwrap();
    let pkts_a = reader_a
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (start_us * 1_000) as u64,
            (d1_end * 1_000) as u64,
        )
        .unwrap();
    let empty_snaps: Vec<i64> = pkts_a
        .iter()
        .flat_map(|p| p.updates())
        .filter(|u| {
            u.as_book_snapshot()
                .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
        })
        .map(|u| u.timestamp() as i64)
        .collect();
    assert_eq!(empty_snaps.len(), 1);
    // Replayed timestamp is receivedTimestampNs: bucket end (+100ms) + synthetic delay (+100ms) + 1ns.
    assert_eq!(empty_snaps[0], last_good_us * 1_000 + 200_000_001);
    let valid_snaps_after = pkts_a
        .iter()
        .flat_map(|p| p.updates())
        .filter(|u| {
            u.timestamp() as i64 > empty_snaps[0]
                && u.as_book_snapshot()
                    .is_some_and(|s| !s.bids.is_empty() || !s.asks.is_empty())
        })
        .count();
    assert_eq!(valid_snaps_after, 0);

    // Part B: no later row at all and last row is > 30 s before write_end_ns -> trailing hole assumed.
    fs::remove_file(archive.join("v1/l2/symbol=BTC-USD/date=2026-12-21.parquet")).unwrap();
    let out_b = dir.join("out_b");
    let cfg_b = BackfillConfig {
        market_data_root: out_b,
        ..cfg_a
    };
    let sum_b = run_backfill(&mut client, &cfg_b).await.unwrap();
    assert_eq!(sum_b.holes, 1);
    assert_eq!(sum_b.trailing_holes, 1);
    assert_eq!(sum_b.hole_total_ns, 300 * 1_000_000_000);

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn recovery_inside_the_same_100ms_bucket_replays_after_the_old_book() {
    // The old book's last update and the new book arrive 9 ms apart, in one 100 ms bucket.
    for new_epoch in ["ep1", "ep2"] {
        let dir = temp_dir(&format!("same_bucket_recovery_{new_epoch}"));
        let archive = dir.join("archive");
        write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
        let start_us = DAY_BASE_US + 600 * US_PER_SEC;
        let old_us = start_us + 2 * US_PER_SEC + 10_000;
        let new_us = old_us + 9_000;
        let later_us = new_us + 20_000; // still the same bucket
        write_l2_parquet(
            &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
            &[
                (DAY_BASE_US, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
                (DAY_BASE_US, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
                (old_us, "ep1", 2, "delta", "bid", 100.0, 3.0),
                (new_us, new_epoch, 9, "snapshot", "bid", 102.0, 1.0),
                (new_us, new_epoch, 9, "snapshot", "ask", 103.0, 1.0),
                (later_us, new_epoch, 10, "delta", "bid", 102.0, 5.0),
            ],
        );
        write_trades_parquet(
            &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
            &[(start_us, 10, "BTC-USD", 100.5, 0.5, true)],
        );
        let end_us = start_us + 10 * US_PER_SEC;
        let received_us = |ts_us: i64| ts_us + 100_000;
        // Also cut the import between the old book and the new one.
        for (part, cuts) in [
            ("whole", vec![start_us, end_us]),
            ("split", vec![start_us, received_us(old_us) + 5_000, end_us]),
        ] {
            let root = dir.join(part);
            for range in cuts.windows(2) {
                let mut client =
                    BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive.clone()))
                        .unwrap();
                let cfg = BackfillConfig {
                    market_data_root: root.clone(),
                    symbols: vec!["BTC-USD".to_owned()],
                    write_start_ns: range[0] * 1_000,
                    write_end_ns: range[1] * 1_000,
                    segment_duration: Duration::from_secs(900),
                    codec: Codec::Null,
                    synthetic_delay_ms: 100,
                    overwrite: false,
                };
                run_backfill(&mut client, &cfg).await.unwrap();
            }
            let packets = HistoricalMarketDataReader::new(Some(root))
                .unwrap()
                .load_packets(
                    &InstrumentId::from("BULLET.BTCUSDCP"),
                    (start_us * 1_000) as u64,
                    (end_us * 1_000) as u64,
                )
                .unwrap();
            let books: Vec<(i64, Option<f64>)> = packets
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| {
                    let snapshot = u.as_book_snapshot()?;
                    let best_bid = snapshot.bids.first().map(|level| level.price);
                    Some((u.timestamp() as i64, best_bid))
                })
                .collect();
            let new_book_ns = received_us(new_us) * 1_000;
            let ended = books
                .iter()
                .position(|(_, bid)| bid.is_none())
                .expect("the old book is ended");
            assert!(books[ended].0 <= new_book_ns + 1, "{new_epoch} {part}");
            assert_eq!(books[ended + 1].1, Some(102.0), "{new_epoch} {part}");
            assert!(
                (new_book_ns..=new_book_ns + 2).contains(&books[ended + 1].0),
                "{new_epoch} {part}: {books:?}"
            );
            assert!(books[ended + 1].0 > books[ended].0, "{new_epoch} {part}");
        }
        fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn quiet_opening_emits_the_pre_hole_book_before_invalidation_and_recovery() {
    let dir = temp_dir("quiet_opening_before_hole");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
    let start_us = DAY_BASE_US + 500_000;
    let unchanged_us = DAY_BASE_US + 600_000;
    let recovery_us = DAY_BASE_US + 1_200_000;
    let end_us = DAY_BASE_US + 3 * US_PER_SEC;
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (DAY_BASE_US, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
            (DAY_BASE_US, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
            (unchanged_us, "ep1", 2, "delta", "bid", 100.0, 2.0),
            (recovery_us, "ep1", 3, "snapshot", "bid", 102.0, 1.0),
            (recovery_us, "ep1", 3, "snapshot", "ask", 103.0, 1.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[],
    );

    let out_root = dir.join("out");
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let summary = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_root.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: start_us * 1_000,
            write_end_ns: end_us * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(summary.holes, 1);
    assert_eq!(summary.snapshots_written, 3);

    let packets = HistoricalMarketDataReader::new(Some(out_root))
        .unwrap()
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (start_us * 1_000) as u64,
            (end_us * 1_000) as u64,
        )
        .unwrap();
    let books: Vec<(i64, Option<f64>, Option<f64>)> = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| {
            let snapshot = u.as_book_snapshot()?;
            Some((
                u.timestamp() as i64,
                snapshot.bids.first().map(|level| level.price),
                snapshot.asks.first().map(|level| level.price),
            ))
        })
        .collect();
    assert_eq!(books.len(), 3, "{books:?}");
    assert_eq!(books[0], (start_us * 1_000, Some(100.0), Some(101.0)));
    assert_eq!(books[1].1, None);
    assert_eq!(books[1].2, None);
    assert_eq!(books[2].1, Some(102.0));
    assert_eq!(books[2].2, Some(103.0));
    assert!(books.windows(2).all(|pair| pair[0].0 < pair[1].0));

    fs::remove_dir_all(dir).unwrap();
}

/// Import `range_us` of `rows` and `trades`, all timed from the start of the day, and return
/// each replayed row as (receive time, kind, bid size at 100).
async fn replay_rows(
    name: &str,
    rows: &[(i64, &str, u64, &str, &str, f64, f64)],
    trades: &[(i64, i64, &str, f64, f64, bool)],
    range_us: std::ops::Range<i64>,
) -> anyhow::Result<Vec<(i64, &'static str, Option<f64>)>> {
    let dir = temp_dir(name);
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
    let mut rows = rows.to_vec();
    rows.iter_mut().for_each(|row| row.0 += DAY_BASE_US);
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &rows,
    );
    let mut trades = trades.to_vec();
    trades.iter_mut().for_each(|trade| trade.0 += DAY_BASE_US);
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &trades,
    );
    let (start_ns, end_ns) = (
        (DAY_BASE_US + range_us.start) * 1_000,
        (DAY_BASE_US + range_us.end) * 1_000,
    );
    let root = dir.join("out");
    let result = run_backfill(
        &mut BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive))?,
        &BackfillConfig {
            market_data_root: root.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: start_ns,
            write_end_ns: end_ns,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS,
            overwrite: false,
        },
    )
    .await;
    let replayed = result.and_then(|_| {
        Ok(HistoricalMarketDataReader::new(Some(root))?
            .load_packets(
                &InstrumentId::from("BULLET.BTCUSDCP"),
                start_ns as u64,
                end_ns as u64,
            )?
            .iter()
            .flat_map(|packet| packet.updates())
            .map(|update| {
                let at_us = update.timestamp() as i64 / 1_000 - DAY_BASE_US;
                let Some(snapshot) = update.as_book_snapshot() else {
                    let is_trade = update.as_trade_update().is_some();
                    return (at_us, if is_trade { "trade" } else { "delta" }, None);
                };
                let kind = if update.header.venue_timestamp_ns.is_some() {
                    "snapshot"
                } else {
                    "image"
                };
                let bid = snapshot.bids.iter().find(|level| level.price == 100.0);
                (at_us, kind, bid.map(|level| level.quantity()))
            })
            .collect())
    });
    fs::remove_dir_all(dir)?;
    replayed
}

#[tokio::test]
async fn minute_image_waits_for_the_update_that_includes_the_latest_trade() {
    let rows = [
        (0, "ep1", 1, "snapshot", "bid", 100.0, 10.0),
        (0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
        (55_000_000, "ep1", 2, "delta", "ask", 101.0, 3.0),
        (59_850_000, "ep1", 3, "delta", "bid", 100.0, 4.0),
    ];
    // Received 44 ms before the minute. The update that includes it follows 6 ms after.
    let trades = [(59_850_000, 10, "BTC-USD", 100.0, 6.0, true)];
    let expected = [
        (59_956_000, "trade", None),
        (60_006_000, "delta", None),
        (60_006_000, "image", Some(4.0)),
    ];
    let whole = replay_rows("image_waits", &rows, &trades, 0..61_000_000)
        .await
        .unwrap();
    assert_eq!(whole[whole.len() - 3..], expected);
    // An import that starts just after the trade writes the same rows from there on.
    let late = replay_rows("image_waits_late", &rows, &trades, 59_970_000..61_000_000)
        .await
        .unwrap();
    assert_eq!(late[0], (59_970_000, "image", Some(10.0)));
    assert_eq!(late[1..], expected[1..]);
}

#[tokio::test]
async fn full_snapshots_are_at_least_eight_seconds_apart() {
    let rows = [
        (0, "ep1", 1, "snapshot", "bid", 100.0, 1.0),
        (0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
        // A new book ends a hole at 7.95 s and restarts the count.
        (7_950_000, "ep2", 9, "snapshot", "bid", 100.0, 2.0),
        (7_950_000, "ep2", 9, "snapshot", "ask", 101.0, 2.0),
        (8_010_000, "ep2", 10, "delta", "bid", 100.0, 3.0),
        (15_850_000, "ep2", 11, "delta", "bid", 100.0, 4.0),
        (16_010_000, "ep2", 12, "delta", "bid", 100.0, 5.0),
    ];
    let trades = [(1_000_000, 10, "BTC-USD", 100.0, 0.1, true)];
    let replayed = replay_rows("snapshots_eight_seconds", &rows, &trades, 0..20_000_000)
        .await
        .unwrap();
    assert_eq!(
        replayed[replayed.len() - 4..],
        [
            (8_056_000, "snapshot", Some(2.0)),
            (8_206_000, "delta", None),
            (16_006_000, "delta", None),
            (16_206_000, "snapshot", Some(5.0)),
        ]
    );
}

#[tokio::test]
async fn too_many_book_levels_stop_the_import() {
    let mut rows = vec![
        (0, "ep1", 1, "snapshot", "bid", 1.0, 1.0),
        (0, "ep1", 1, "snapshot", "ask", 2e6, 1.0),
    ];
    // Each group stays under the per-group cap, but the bids add up past the book's.
    for i in 0..MAX_BOOK_LEVELS_PER_SIDE {
        let group = 1 + (i / 150_000) as i64;
        let price = 2.0 + i as f64;
        rows.push((
            group * US_PER_SEC,
            "ep1",
            1 + group as u64,
            "delta",
            "bid",
            price,
            1.0,
        ));
    }
    let trades = [(1_000_000, 10, "BTC-USD", 100.0, 0.1, true)];
    let error = replay_rows("too_many_levels", &rows, &trades, 0..5_000_000)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("levels per side"), "{error}");
}

#[tokio::test]
async fn range_entirely_inside_hole_has_no_valid_book() {
    let dir = temp_dir("entirely_inside_hole");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let h0 = DAY_BASE_US;
    let h1 = h0 + US_PER_HOUR;
    // Valid book at 00:00:00 and 00:55:00, then hole until 01:40:00 (>1s after hour).
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (h0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
            (h0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
            (h1 - 300 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 4.0),
            (
                h1 + 2400 * US_PER_SEC,
                "ep1",
                10,
                "snapshot",
                "bid",
                102.0,
                1.0,
            ),
            (
                h1 + 2400 * US_PER_SEC,
                "ep1",
                10,
                "snapshot",
                "ask",
                103.0,
                1.0,
            ),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(h1 + 600 * US_PER_SEC, 77, "BTC-USD", 101.5, 0.25, false)],
    );

    let out = dir.join("out");
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    // Request [01:00, 01:30): completely inside the [00:55, 01:40) hole.
    let cfg = BackfillConfig {
        market_data_root: out.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: h1 * 1_000,
        write_end_ns: (h1 + 1800 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let summary = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(summary.holes, 1);
    assert_eq!(summary.hole_total_ns, 1800 * 1_000_000_000);
    assert_eq!(summary.trades_written, 1);
    assert_eq!(summary.l2_updates_written, 0);

    let reader = HistoricalMarketDataReader::new(Some(out)).unwrap();
    let pkts = reader
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (h1 * 1_000) as u64,
            ((h1 + 1800 * US_PER_SEC) * 1_000) as u64,
        )
        .unwrap();
    let mut valid_book_events = 0usize;
    let mut empty_snaps = 0usize;
    let mut trades = 0usize;
    for p in &pkts {
        for u in p.updates() {
            if let Some(s) = u.as_book_snapshot() {
                if s.bids.is_empty() && s.asks.is_empty() {
                    empty_snaps += 1;
                } else {
                    valid_book_events += 1;
                }
            } else if u.as_book_update().is_some() {
                valid_book_events += 1;
            } else if u.as_trade_update().is_some() {
                trades += 1;
            }
        }
    }
    assert_eq!(valid_book_events, 0);
    assert_eq!(empty_snaps, 1);
    assert_eq!(trades, 1);

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn two_ranges_split_inside_hole_replay_same_as_single_range() {
    let dir = temp_dir("split_inside_hole");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let h0 = DAY_BASE_US;
    let a_us = h0 + 2700 * US_PER_SEC; // 00:45:00
    let b_us = h0 + 4500 * US_PER_SEC; // 01:15:00 (inside the hole)
    let c_us = h0 + 6300 * US_PER_SEC; // 01:45:00
    let hole_start_us = h0 + 3590 * US_PER_SEC; // 00:59:50
    let hole_end_us = h0 + 5400 * US_PER_SEC; // 01:30:00 (mid-hour recovery snapshot)

    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (h0, "ep1", 1, "snapshot", "bid", 100.0, 1.0),
            (h0, "ep1", 1, "snapshot", "ask", 101.0, 1.0),
            (a_us + 10 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 2.0),
            (hole_start_us, "ep1", 3, "delta", "ask", 101.0, 3.0),
            (hole_end_us, "ep1", 10, "snapshot", "bid", 105.0, 4.0),
            (hole_end_us, "ep1", 10, "snapshot", "ask", 106.0, 5.0),
            (
                hole_end_us + 20 * US_PER_SEC,
                "ep1",
                11,
                "delta",
                "bid",
                105.0,
                6.0,
            ),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (a_us + 30 * US_PER_SEC, 1, "BTC-USD", 100.5, 0.1, true),
            (b_us - 60 * US_PER_SEC, 2, "BTC-USD", 102.0, 0.2, false),
            (b_us + 60 * US_PER_SEC, 3, "BTC-USD", 103.0, 0.3, true),
            (
                hole_end_us + 30 * US_PER_SEC,
                4,
                "BTC-USD",
                105.5,
                0.4,
                false,
            ),
        ],
    );

    let out_single = dir.join("single");
    let out_split = dir.join("split");
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();

    run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_single.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: a_us * 1_000,
            write_end_ns: c_us * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();

    // Split right inside the hole at b_us, without overwrite.
    run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_split.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: a_us * 1_000,
            write_end_ns: b_us * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_split.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: b_us * 1_000,
            write_end_ns: c_us * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();

    fn replay_trace(root: PathBuf, start_ns: u64, end_ns: u64) -> Vec<String> {
        let reader = HistoricalMarketDataReader::new(Some(root)).unwrap();
        let pkts = reader
            .load_packets(&InstrumentId::from("BULLET.BTCUSDCP"), start_ns, end_ns)
            .unwrap();
        let mut out = Vec::new();
        let mut currently_invalid = false;
        for p in &pkts {
            for u in p.updates() {
                if let Some(s) = u.as_book_snapshot() {
                    if s.bids.is_empty() && s.asks.is_empty() {
                        if !currently_invalid {
                            currently_invalid = true;
                            out.push(format!("INVALID@{}", u.timestamp()));
                        }
                    } else {
                        currently_invalid = false;
                        out.push(format!("SNAP@{}|{:?}|{:?}", u.timestamp(), s.bids, s.asks));
                    }
                } else if let Some(d) = u.as_book_update() {
                    out.push(format!("DELTA@{}|{:?}", u.timestamp(), d));
                } else if let Some(t) = u.as_trade_update() {
                    out.push(format!("TRADE@{}|{:?}", u.timestamp(), t));
                }
            }
        }
        out
    }

    let t_single = replay_trace(out_single, (a_us * 1_000) as u64, (c_us * 1_000) as u64);
    let t_split = replay_trace(out_split, (a_us * 1_000) as u64, (c_us * 1_000) as u64);
    assert_eq!(t_single, t_split);
    assert!(t_single.iter().any(|s| s.starts_with("INVALID@")));
    assert_eq!(
        t_single.iter().filter(|s| s.starts_with("TRADE@")).count(),
        4
    );

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn clamped_partial_segments_and_mid_minute_start_replay_identically() {
    let dir = temp_dir("clamped_partial_segments");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let t0 = DAY_BASE_US + 12 * US_PER_HOUR; // 12:00:00
    let t_mid = t0 + 420 * US_PER_SEC; // 12:07:00
    let t_end = t0 + 900 * US_PER_SEC; // 12:15:00
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (t0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
            (t0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
            (t0 + 20 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 3.0),
            (t0 + 45 * US_PER_SEC, "ep1", 3, "delta", "ask", 101.0, 4.0),
            (t_mid + 5 * US_PER_SEC, "ep1", 4, "delta", "bid", 100.0, 5.0),
            (t_end - 5 * US_PER_SEC, "ep1", 5, "delta", "ask", 101.0, 6.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (t0 + 100 * US_PER_SEC, 1, "BTC-USD", 100.5, 0.1, true),
            (t_mid + 10 * US_PER_SEC, 2, "BTC-USD", 100.5, 0.2, false),
        ],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let out_split = dir.join("split");
    let out_whole = dir.join("whole");

    // 12:00-12:07 and 12:07-12:15 with 900s segments must clamp filenames and not collide.
    run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_split.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: t0 * 1_000,
            write_end_ns: t_mid * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_split.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: t_mid * 1_000,
            write_end_ns: t_end * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_whole.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: t0 * 1_000,
            write_end_ns: t_end * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();

    let seg_dir = out_split.join("bullet/perp/events/BTC-USD/2026/12/20");
    assert!(
        seg_dir
            .join(format!("{}_{}.avro", t0 * 1_000, t_mid * 1_000))
            .exists()
    );
    assert!(
        seg_dir
            .join(format!("{}_{}.avro", t_mid * 1_000, t_end * 1_000))
            .exists()
    );

    let inst = InstrumentId::from("BULLET.BTCUSDCP");
    let p_split = HistoricalMarketDataReader::new(Some(out_split))
        .unwrap()
        .load_packets(&inst, (t0 * 1_000) as u64, (t_end * 1_000) as u64)
        .unwrap();
    let p_whole = HistoricalMarketDataReader::new(Some(out_whole))
        .unwrap()
        .load_packets(&inst, (t0 * 1_000) as u64, (t_end * 1_000) as u64)
        .unwrap();
    assert_eq!(p_split, p_whole);

    // Mid-minute start (12:00:30) must begin with a full opening snapshot before any L2Update.
    let out_mid = dir.join("mid_min");
    let mid_start = t0 + 30 * US_PER_SEC;
    run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_mid.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: mid_start * 1_000,
            write_end_ns: (t0 + 60 * US_PER_SEC) * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    let p_mid = HistoricalMarketDataReader::new(Some(out_mid))
        .unwrap()
        .load_packets(
            &inst,
            (mid_start * 1_000) as u64,
            ((t0 + 60 * US_PER_SEC) * 1_000) as u64,
        )
        .unwrap();
    let first_upd = p_mid[0].updates().first().expect("first update");
    let first_snap = first_upd
        .as_book_snapshot()
        .expect("mid-minute start must begin with a full snapshot");
    assert!(!first_snap.bids.is_empty() && !first_snap.asks.is_empty());
    assert_eq!(first_upd.timestamp(), (mid_start * 1_000) as u64);

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn invalidation_only_range_preserves_hole_marker_and_empty_archive_writes_nothing() {
    let dir = temp_dir("invalidation_only_and_empty");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let h0 = DAY_BASE_US;
    let h1 = h0 + US_PER_HOUR;
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (h0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
            (h0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
            (
                h1 + 2400 * US_PER_SEC,
                "ep1",
                10,
                "snapshot",
                "bid",
                102.0,
                1.0,
            ),
            (
                h1 + 2400 * US_PER_SEC,
                "ep1",
                10,
                "snapshot",
                "ask",
                103.0,
                1.0,
            ),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    // Inside hole [01:00, 01:30) with ZERO trades -> still writes the empty Snapshot marker.
    let out_inv = dir.join("inv_only");
    let sum = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_inv.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: h1 * 1_000,
            write_end_ns: (h1 + 1800 * US_PER_SEC) * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(sum.holes, 1);
    assert_eq!(sum.segments_written, 1);
    assert_eq!(sum.snapshots_written, 1);

    // Date with no archive data at all -> writes no files.
    let out_empty = dir.join("empty_day");
    let d_empty = DAY_BASE_US + 5 * 24 * US_PER_HOUR;
    let sum_empty = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out_empty.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: d_empty * 1_000,
            write_end_ns: (d_empty + 900 * US_PER_SEC) * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(sum_empty.segments_written, 0);
    assert_eq!(sum_empty.markets_written, 0);
    assert!(!out_empty.exists());

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn missing_middle_day_same_epoch_and_silent_hourly_mismatch_mark_holes() {
    let dir = temp_dir("missing_middle_day_and_silent_mismatch");
    let archive = dir.join("archive");
    write_markets_and_manifest(
        &archive,
        &["2026-12-20", "2026-12-21", "2026-12-22"],
        &["2026-12-20", "2026-12-21", "2026-12-22"],
    );
    let d0 = DAY_BASE_US;
    let d1 = d0 + 24 * US_PER_HOUR;
    let d2 = d1 + 24 * US_PER_HOUR;

    // Day 0: normal book at 23:00 and 23:55, plus a silent (>30s) hourly mismatch at 01:00.
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (d0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
            (d0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
            // >30s silence before 01:00:00 hourly snapshot that differs -> treated as a hole!
            (d0 + US_PER_HOUR, "ep1", 2, "snapshot", "bid", 100.0, 9.0),
            (d0 + US_PER_HOUR, "ep1", 2, "snapshot", "ask", 101.0, 2.0),
            (d1 - 300 * US_PER_SEC, "ep1", 3, "delta", "bid", 100.0, 5.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[],
    );
    // Day 1 (2026-12-21): MISSING v1/l2!
    // Day 2 (2026-12-22): normal hourly snapshot at 00:00:00 in the SAME epoch "ep1".
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-22.parquet"),
        &[
            (d2, "ep1", 100, "snapshot", "bid", 110.0, 1.0),
            (d2, "ep1", 100, "snapshot", "ask", 111.0, 1.0),
            (d2 + 50 * US_PER_SEC, "ep1", 101, "delta", "bid", 110.0, 2.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-22.parquet"),
        &[],
    );

    let out = dir.join("out");
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let sum = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: out.clone(),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: d0 * 1_000,
            write_end_ns: (d2 + 60 * US_PER_SEC) * 1_000,
            segment_duration: Duration::from_secs(3600),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(sum.holes, 2); // 1 silent hourly mismatch + 1 missing day
    assert_eq!(sum.hourly_snapshot_mismatches, 0);
    assert_eq!(
        sum.missing_l2_dates,
        vec![chrono::NaiveDate::from_ymd_opt(2026, 12, 21).unwrap()]
    );

    // Day 1 (2026-12-21) must have NO valid book events at all (no carried-forward quiet images).
    let reader = HistoricalMarketDataReader::new(Some(out)).unwrap();
    let p_day1 = reader
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (d1 * 1_000) as u64,
            (d2 * 1_000) as u64,
        )
        .unwrap();
    let valid_in_day1 = p_day1
        .iter()
        .flat_map(|p| p.updates())
        .filter(|u| {
            u.as_book_update().is_some()
                || u.as_book_snapshot()
                    .is_some_and(|s| !s.bids.is_empty() || !s.asks.is_empty())
        })
        .count();
    assert_eq!(valid_in_day1, 0);

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn first_archive_day_and_mid_range_new_listing_import_normally() {
    let dir = temp_dir("first_day_and_new_listing");
    let archive = dir.join("archive");
    write_markets_and_manifest(
        &archive,
        &["2026-12-20", "2026-12-21"],
        &["2026-12-20", "2026-12-21"],
    );
    let d0 = DAY_BASE_US;
    let d1 = d0 + 24 * US_PER_HOUR;

    // 1. First archive day (2026-12-20; seed-only Dec 19 missing is normal, no error/hole).
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (d0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
            (d0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
            (d0 + 50 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 3.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[],
    );

    let mut client =
        BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive.clone())).unwrap();
    let sum_first = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: dir.join("out_first"),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: d0 * 1_000,
            write_end_ns: (d0 + 60 * US_PER_SEC) * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(sum_first.holes, 0);
    assert!(sum_first.missing_l2_dates.is_empty());
    assert_eq!(sum_first.markets_written, 1);

    // 2. Market first listed on Day 1 (2026-12-21) while range covers Day 0..Day 1.
    fs::remove_file(archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet")).unwrap();
    fs::remove_file(archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet")).unwrap();
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[
            (d1, "ep1", 1, "snapshot", "bid", 200.0, 1.0),
            (d1, "ep1", 1, "snapshot", "ask", 201.0, 1.0),
            (d1 + 2 * US_PER_SEC, "ep1", 2, "delta", "bid", 200.0, 2.0),
            (d1 + 50 * US_PER_SEC, "ep1", 3, "delta", "ask", 201.0, 3.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[],
    );
    let sum_mid = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: dir.join("out_mid_listing"),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: (d1 - 600 * US_PER_SEC) * 1_000,
            write_end_ns: (d1 + 60 * US_PER_SEC) * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(sum_mid.markets_written, 1);
    assert_eq!(sum_mid.l2_updates_written, 1);

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn recorded_instruments_comment_boundary_trade_and_parquet_caps() {
    // 1. parse_recorded_instruments matches load_recorded comment handling.
    let ok = crate::parse_recorded_instruments(
        r#"{"instruments":[{"symbol":"BTC-USD","comment":"Bitcoin"}]}"#,
    )
    .unwrap();
    assert_eq!(ok, vec!["BTC-USD".to_owned()]);
    assert!(
        crate::parse_recorded_instruments(
            r#"{"instruments":[{"symbol":"BTC-USD","comment":123}]}"#
        )
        .is_err()
    );
    assert!(
        crate::parse_recorded_instruments(
            r#"{"instruments":[{"symbol":"BTC-USD","extra":"nope"}]}"#
        )
        .is_err()
    );

    // 2. End-boundary trade when write_end_ns is 1 ns after trade's synthetic receive time.
    let dir = temp_dir("boundary_trade_and_caps");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
    let t0 = DAY_BASE_US;
    let tr_us = t0 + 5 * US_PER_SEC;
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (t0, "ep1", 1, "snapshot", "bid", 100.0, 1.0),
            (t0, "ep1", 1, "snapshot", "ask", 101.0, 1.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(tr_us, 1, "BTC-USD", 100.5, 0.5, false)],
    );
    let mut client =
        BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive.clone())).unwrap();
    let delay_ms = 100u64;
    let end_ns = tr_us * 1_000 + (delay_ms as i64) * 1_000_000 + 1;
    let sum = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: dir.join("out_boundary"),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: t0 * 1_000,
            write_end_ns: end_ns,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: delay_ms,
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(sum.trades_written, 1);

    // 3. Epoch length cap in v1/l2.
    let long_epoch = "e".repeat(crate::parquet_reader::MAX_EPOCH_LEN + 1);
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(t0, &long_epoch, 1, "snapshot", "bid", 100.0, 1.0)],
    );
    let err = run_backfill(
        &mut client,
        &BackfillConfig {
            market_data_root: dir.join("out_cap"),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: t0 * 1_000,
            write_end_ns: (t0 + 60 * US_PER_SEC) * 1_000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 100,
            overwrite: false,
        },
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("epoch length"), "got: {err:#}");

    fs::remove_dir_all(dir).unwrap();
}

fn midnight_case(name: &str, recovery_offset: i64) -> (PathBuf, BackfillConfig) {
    let dir = temp_dir(name);
    let archive = dir.join("archive");
    let days = ["2026-12-20", "2026-12-21"];
    write_markets_and_manifest(&archive, &days, &days);
    let midnight = DAY_BASE_US + 24 * US_PER_HOUR;
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(
            midnight - 1200 * US_PER_SEC,
            "ep",
            1,
            "snapshot",
            "bid",
            100.0,
            1.0,
        )],
    );
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[
            (
                midnight + recovery_offset,
                "ep",
                2,
                "snapshot",
                "bid",
                100.0,
                1.0,
            ),
            (
                midnight + recovery_offset,
                "ep",
                2,
                "snapshot",
                "ask",
                101.0,
                2.0,
            ),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (midnight - 60 * US_PER_SEC, 1, "BTC-USD", 100.0, 0.2, true),
            (midnight - 10_000, 2, "BTC-USD", 100.0, 0.1, true),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[(midnight + US_PER_SEC, 3, "BTC-USD", 100.0, 0.3, true)],
    );
    (
        archive,
        BackfillConfig {
            market_data_root: dir.join("out"),
            symbols: vec!["BTC-USD".to_owned()],
            write_start_ns: (midnight - 1200 * US_PER_SEC) * 1000,
            write_end_ns: (midnight + 301 * US_PER_SEC) * 1000,
            segment_duration: Duration::from_secs(900),
            codec: Codec::Null,
            synthetic_delay_ms: 106,
            overwrite: false,
        },
    )
}

#[tokio::test]
async fn midnight_recovery_invalidates_before_late_trades() {
    let (archive, cfg) = midnight_case("late_trade", 300 * US_PER_SEC);
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let sum = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(sum.trades_written, 3);
    assert_eq!(sum.holes, 1);
    fs::remove_dir_all(cfg.market_data_root.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn midnight_requires_previous_trade_file_for_delayed_receives() {
    let (archive, mut cfg) = midnight_case("missing_previous", 0);
    cfg.write_start_ns = (DAY_BASE_US + 24 * US_PER_HOUR) * 1000;
    fs::remove_file(archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet")).unwrap();
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let err = run_backfill(&mut client, &cfg).await.unwrap_err();
    assert!(err.to_string().contains("2026-12-20"));
    fs::remove_dir_all(cfg.market_data_root.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn midnight_lookahead_compares_entire_hourly_snapshot() {
    let (archive, mut cfg) = midnight_case("hourly_lookup", 0);
    cfg.write_end_ns = (DAY_BASE_US + 24 * US_PER_HOUR - 120 * US_PER_SEC) * 1000;
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let sum = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(sum.holes, 1);
    assert_eq!(sum.snapshots_written, 2);

    // An unchanged hourly image after the same silence is a quiet book.
    let root = cfg.market_data_root.parent().unwrap();
    write_l2_parquet(
        &root.join("archive/v1/l2/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[(
            DAY_BASE_US + 24 * US_PER_HOUR,
            "ep",
            2,
            "snapshot",
            "bid",
            100.0,
            1.0,
        )],
    );
    cfg.market_data_root = root.join("quiet");
    let quiet = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(quiet.holes, 0);
    assert!(quiet.snapshots_written > 2);
    fs::remove_dir_all(cfg.market_data_root.parent().unwrap()).unwrap();
}
