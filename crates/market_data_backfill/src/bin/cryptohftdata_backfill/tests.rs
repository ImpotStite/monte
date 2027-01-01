//! Unit and integration tests for `cryptohftdata_backfill`.
//!
//! Synthetic test-data notice:
//! CryptoHFTData's terms (https://www.cryptohftdata.com/terms) forbid
//! redistributing or republishing its market data, with no exception for small
//! samples. All Parquet files in these tests are generated on the fly in
//! temporary directories with a fixed deterministic seed and invented prices,
//! sizes, timestamps, and IDs. They mirror only the schema and general feed
//! behavior of CryptoHFTData's `aster_futures` files.

use crate::backfill::{
    BackfillConfig, MarketBackfillSummary, SupportedExchange, backfill_aster_market,
};
use crate::client::{
    CryptoHftDataClient, CryptoHftDataOrigin, DownloadStreamError, MAX_RETRY_AFTER,
    stream_response_to_temp,
};
use crate::parquet_reader::OrderbookMessageReader;
use apache_avro::{Codec, Reader as AvroReader, types::Value as AvroValue};
use chrono::{TimeZone, Utc};
use monte_core::{InstrumentId, Side};
use monte_feed::{MarketDataUpdatePayload, PublicTradeUpdate};
use monte_market_data::replay::HistoricalMarketDataReader;
use monte_venues::aster::MarketDefinition;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::ByteArray;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;

/// Fixed seed used for all synthetic prices/sizes/IDs in this module.
const SYNTHETIC_SEED: u64 = 0x5EED_C0DE_2026_1226;

static TEMP_DIR_SEQ: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "monte-cryptohftdata-test-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp test dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Deterministic PRNG (SplitMix64) so invented prices and sizes are identical
/// across runs without extra dependencies.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn qty_str(&mut self) -> String {
        let millis = 100 + (self.next_u64() % 900);
        format!("{}.{:03}", millis / 1000, millis % 1000)
    }
}

#[derive(Clone)]
struct SyntheticObRow {
    received_time: i64,
    event_time: i64,
    transaction_time: Option<i64>,
    symbol: &'static str,
    event_type: &'static str,
    first_update_id: Option<i64>,
    final_update_id: Option<i64>,
    prev_final_update_id: Option<i64>,
    last_update_id: Option<i64>,
    side: &'static str,
    price: String,
    quantity: String,
}

#[derive(Clone)]
struct SyntheticTradeRow {
    received_time: i64,
    event_time: i64,
    trade_time: i64,
    symbol: &'static str,
    trade_id: i64,
    price: String,
    quantity: String,
    is_buyer_maker: bool,
    order_type: &'static str,
}

const ORDERBOOK_SCHEMA: &str = "
message orderbook {
    REQUIRED INT64 received_time;
    REQUIRED INT64 event_time;
    OPTIONAL INT64 transaction_time;
    REQUIRED BYTE_ARRAY symbol (UTF8);
    REQUIRED BYTE_ARRAY event_type (UTF8);
    OPTIONAL INT64 first_update_id;
    OPTIONAL INT64 final_update_id;
    OPTIONAL INT64 prev_final_update_id;
    OPTIONAL INT64 last_update_id;
    REQUIRED BYTE_ARRAY side (UTF8);
    REQUIRED BYTE_ARRAY price (UTF8);
    REQUIRED BYTE_ARRAY quantity (UTF8);
    OPTIONAL INT64 order_count;
}
";

const TRADES_SCHEMA: &str = "
message trades {
    REQUIRED INT64 received_time;
    REQUIRED INT64 event_time;
    REQUIRED INT64 trade_time;
    REQUIRED BYTE_ARRAY symbol (UTF8);
    REQUIRED INT64 trade_id;
    REQUIRED BYTE_ARRAY price (UTF8);
    REQUIRED BYTE_ARRAY quantity (UTF8);
    REQUIRED BOOLEAN is_buyer_maker;
    REQUIRED BYTE_ARRAY order_type (UTF8);
}
";

fn write_opt_i64_col(
    col: &mut parquet::file::writer::SerializedColumnWriter<'_>,
    vals: &[Option<i64>],
) {
    let mut def_levels = Vec::with_capacity(vals.len());
    let mut present = Vec::new();
    for v in vals {
        match v {
            Some(x) => {
                def_levels.push(1i16);
                present.push(*x);
            }
            None => def_levels.push(0i16),
        }
    }
    match col.untyped() {
        ColumnWriter::Int64ColumnWriter(w) => {
            w.write_batch(&present, Some(&def_levels), None).unwrap();
        }
        _ => panic!("expected Int64ColumnWriter"),
    }
}

fn write_req_i64_col(col: &mut parquet::file::writer::SerializedColumnWriter<'_>, vals: &[i64]) {
    match col.untyped() {
        ColumnWriter::Int64ColumnWriter(w) => {
            w.write_batch(vals, None, None).unwrap();
        }
        _ => panic!("expected Int64ColumnWriter"),
    }
}

fn write_req_str_col(col: &mut parquet::file::writer::SerializedColumnWriter<'_>, vals: &[&str]) {
    let bytes: Vec<ByteArray> = vals.iter().map(|s| ByteArray::from(*s)).collect();
    match col.untyped() {
        ColumnWriter::ByteArrayColumnWriter(w) => {
            w.write_batch(&bytes, None, None).unwrap();
        }
        _ => panic!("expected ByteArrayColumnWriter"),
    }
}

fn write_req_bool_col(col: &mut parquet::file::writer::SerializedColumnWriter<'_>, vals: &[bool]) {
    match col.untyped() {
        ColumnWriter::BoolColumnWriter(w) => {
            w.write_batch(vals, None, None).unwrap();
        }
        _ => panic!("expected BoolColumnWriter"),
    }
}

fn write_orderbook_parquet(path: &Path, rows: &[SyntheticObRow]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(parse_message_type(ORDERBOOK_SCHEMA).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();

    let recv: Vec<i64> = rows.iter().map(|r| r.received_time).collect();
    let ev: Vec<i64> = rows.iter().map(|r| r.event_time).collect();
    let tx: Vec<Option<i64>> = rows.iter().map(|r| r.transaction_time).collect();
    let sym: Vec<&str> = rows.iter().map(|r| r.symbol).collect();
    let etype: Vec<&str> = rows.iter().map(|r| r.event_type).collect();
    let first: Vec<Option<i64>> = rows.iter().map(|r| r.first_update_id).collect();
    let final_u: Vec<Option<i64>> = rows.iter().map(|r| r.final_update_id).collect();
    let prev: Vec<Option<i64>> = rows.iter().map(|r| r.prev_final_update_id).collect();
    let last: Vec<Option<i64>> = rows.iter().map(|r| r.last_update_id).collect();
    let side: Vec<&str> = rows.iter().map(|r| r.side).collect();
    let price: Vec<&str> = rows.iter().map(|r| r.price.as_str()).collect();
    let qty: Vec<&str> = rows.iter().map(|r| r.quantity.as_str()).collect();
    let order_count: Vec<Option<i64>> = vec![None; rows.len()];

    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &recv);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &ev);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &tx);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &sym);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &etype);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &first);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &final_u);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &prev);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &last);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &side);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &price);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &qty);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &order_count);
    c.close().unwrap();

    rg.close().unwrap();
    writer.close().unwrap();
}

fn write_trades_parquet(path: &Path, rows: &[SyntheticTradeRow]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(parse_message_type(TRADES_SCHEMA).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();

    let recv: Vec<i64> = rows.iter().map(|r| r.received_time).collect();
    let ev: Vec<i64> = rows.iter().map(|r| r.event_time).collect();
    let tr_t: Vec<i64> = rows.iter().map(|r| r.trade_time).collect();
    let sym: Vec<&str> = rows.iter().map(|r| r.symbol).collect();
    let id: Vec<i64> = rows.iter().map(|r| r.trade_id).collect();
    let price: Vec<&str> = rows.iter().map(|r| r.price.as_str()).collect();
    let qty: Vec<&str> = rows.iter().map(|r| r.quantity.as_str()).collect();
    let maker: Vec<bool> = rows.iter().map(|r| r.is_buyer_maker).collect();
    let otype: Vec<&str> = rows.iter().map(|r| r.order_type).collect();

    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &recv);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &ev);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &tr_t);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &sym);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &id);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &price);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &qty);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_bool_col(&mut c, &maker);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &otype);
    c.close().unwrap();

    rg.close().unwrap();
    writer.close().unwrap();
}

fn synthetic_market_def() -> MarketDefinition {
    MarketDefinition {
        schema_version: 1,
        instrument: "ASTER.TESTUSDTP".into(),
        symbol: "TESTUSDT".into(),
        base: "TEST".into(),
        quote: "USDT".into(),
        tick_size: "0.10".into(),
        qty_step: "0.001".into(),
    }
}

fn hour_ns(year: i32, month: u32, day: u32, hour: u32) -> i64 {
    Utc.with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap()
}

fn snap_rows(
    recv_ns: i64,
    last_u: i64,
    bids: &[(&str, &str)],
    asks: &[(&str, &str)],
) -> Vec<SyntheticObRow> {
    let ev_ms = recv_ns / NS_PER_MS;
    let mut out = Vec::new();
    // Mirror CryptoHFTData's ascending bid order to ensure sorting works.
    for &(p, q) in bids {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(last_u),
            side: "bid",
            price: p.into(),
            quantity: q.into(),
        });
    }
    for &(p, q) in asks {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(last_u),
            side: "ask",
            price: p.into(),
            quantity: q.into(),
        });
    }
    out
}

fn upd_rows(
    recv_ns: i64,
    first_u: i64,
    final_u: i64,
    prev_u: i64,
    bids: &[(&str, &str)],
    asks: &[(&str, &str)],
) -> Vec<SyntheticObRow> {
    let ev_ms = recv_ns / NS_PER_MS;
    let tx_ms = ev_ms - 5;
    let mut out = Vec::new();
    for &(p, q) in bids {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: Some(tx_ms),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(first_u),
            final_update_id: Some(final_u),
            prev_final_update_id: Some(prev_u),
            last_update_id: None,
            side: "bid",
            price: p.into(),
            quantity: q.into(),
        });
    }
    for &(p, q) in asks {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: Some(tx_ms),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(first_u),
            final_update_id: Some(final_u),
            prev_final_update_id: Some(prev_u),
            last_update_id: None,
            side: "ask",
            price: p.into(),
            quantity: q.into(),
        });
    }
    out
}

fn collect_avro_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        if !dir.exists() {
            return;
        }
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("avro") {
                out.push(path);
            }
        }
    }
    walk(root, &mut out);
    out.sort();
    out
}

async fn run_local(
    source_root: &Path,
    market_data_root: &Path,
    start_ns: i64,
    end_ns: i64,
) -> anyhow::Result<MarketBackfillSummary> {
    let origin = CryptoHftDataOrigin::LocalDir(source_root.to_path_buf());
    let mut client = CryptoHftDataClient::new(origin)?;
    let config = BackfillConfig {
        market_data_root: market_data_root.to_path_buf(),
        write_start_ns: start_ns,
        write_end_ns: end_ns,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
    };
    backfill_aster_market(&mut client, &synthetic_market_def(), &config).await
}

#[tokio::test]
async fn normal_hour_imports_and_replays_through_aster_reader() {
    let tmp = TempDir::new("normal");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 10);

    let mut ob = Vec::new();
    // Bids in ascending order, asks in ascending order.
    ob.extend(snap_rows(
        h0,
        1000,
        &[("99.5", "2.0"), ("100.0", "1.5")],
        &[("100.5", "3.0"), ("101.0", "4.0")],
    ));
    ob.extend(upd_rows(
        h0 + 10 * NS_PER_SEC,
        1001,
        1002,
        1000,
        &[("100.0", "2.5")],
        &[("100.5", "0.0"), ("100.8", "1.2")],
    ));
    ob.extend(upd_rows(
        h0 + 125 * NS_PER_SEC,
        1003,
        1004,
        1002,
        &[("99.8", "5.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/10/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            1004,
            &[("100.0", "2.5")],
            &[("100.8", "1.2")],
        ),
    );

    let trades = vec![
        SyntheticTradeRow {
            received_time: h0 + 15 * NS_PER_SEC,
            event_time: (h0 + 15 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 15 * NS_PER_SEC) / NS_PER_MS - 3,
            symbol: "TESTUSDT",
            trade_id: 500,
            price: "100.8".into(),
            quantity: "0.25".into(),
            is_buyer_maker: false,
            order_type: "MARKET",
        },
        SyntheticTradeRow {
            received_time: h0 + 20 * NS_PER_SEC,
            event_time: (h0 + 20 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 20 * NS_PER_SEC) / NS_PER_MS - 2,
            symbol: "TESTUSDT",
            trade_id: 501,
            price: "100.0".into(),
            quantity: "0.75".into(),
            is_buyer_maker: true,
            order_type: "MARKET",
        },
    ];
    write_trades_parquet(
        &src.join("aster_futures/2026-12-20/10/TESTUSDT_trades.parquet"),
        &trades,
    );

    let summary = run_local(&src, &out, h0, h0 + 180 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.orderbook_files_loaded, 1);
    assert_eq!(summary.trade_files_loaded, 1);
    assert_eq!(summary.snapshots_written, 1);
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!(summary.trades_written, 2);
    assert_eq!(summary.minute_images_written, 2); // 10:01 and 10:02
    assert_eq!(summary.chain_breaks, 0);
    assert_eq!(summary.crossed_books, 0);

    // Verify Avro header records `data_source = cryptohftdata`.
    let files = collect_avro_files(&out);
    assert_eq!(files.len(), 1);
    let reader = AvroReader::new(File::open(&files[0]).unwrap()).unwrap();
    assert_eq!(
        reader
            .user_metadata()
            .get("data_source")
            .map(|b| std::str::from_utf8(b).unwrap()),
        Some("cryptohftdata")
    );

    // Replay through Monte's existing Aster reader!
    let replay = HistoricalMarketDataReader::new(Some(out.clone())).unwrap();
    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let packets = replay
        .load_packets(&inst, h0 as u64, (h0 + 180 * NS_PER_SEC) as u64)
        .unwrap();
    let trade_updates: Vec<_> = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| match &u.payload {
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                Some((t.side, t.price, t.size))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        trade_updates,
        vec![(Side::Buy, 100.8, 0.25), (Side::Sell, 100.0, 0.75)]
    );
}

#[tokio::test]
async fn drops_non_market_trades() {
    let tmp = TempDir::new("non_market");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 11);

    let ob = snap_rows(h0, 10, &[("50.0", "1.0")], &[("51.0", "1.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    let trades = vec![
        SyntheticTradeRow {
            received_time: h0 + NS_PER_SEC,
            event_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            symbol: "TESTUSDT",
            trade_id: 1,
            price: "50.5".into(),
            quantity: "1.0".into(),
            is_buyer_maker: false,
            order_type: "LIQUIDATION",
        },
        SyntheticTradeRow {
            received_time: h0 + 2 * NS_PER_SEC,
            event_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            symbol: "TESTUSDT",
            trade_id: 2,
            price: "50.6".into(),
            quantity: "2.0".into(),
            is_buyer_maker: true,
            order_type: "ADL",
        },
        SyntheticTradeRow {
            received_time: h0 + 3 * NS_PER_SEC,
            event_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            symbol: "TESTUSDT",
            trade_id: 3,
            price: "51.0".into(),
            quantity: "0.5".into(),
            is_buyer_maker: false,
            order_type: "MARKET",
        },
    ];
    write_trades_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_trades.parquet"),
        &trades,
    );

    let summary = run_local(&src, &out, h0, h0 + 10 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.trades_written, 1);
    assert_eq!(summary.non_market_trades_dropped, 2);
}

#[tokio::test]
async fn chain_break_invalidates_book_until_next_snapshot() {
    let tmp = TempDir::new("chain_break");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 12);

    let mut ob = Vec::new();
    ob.extend(snap_rows(h0, 100, &[("10.0", "1.0")], &[("11.0", "1.0")]));
    // Valid update: pu == 100
    ob.extend(upd_rows(
        h0 + NS_PER_SEC,
        101,
        102,
        100,
        &[("10.0", "2.0")],
        &[],
    ));
    // Chain break: pu == 105 != 102
    ob.extend(upd_rows(
        h0 + 2 * NS_PER_SEC,
        106,
        107,
        105,
        &[("10.0", "3.0")],
        &[],
    ));
    // Another update while unseeded: must be ignored, not applied
    ob.extend(upd_rows(
        h0 + 3 * NS_PER_SEC,
        108,
        109,
        107,
        &[("10.0", "4.0")],
        &[],
    ));
    // Recovery snapshot reseeds the book
    ob.extend(snap_rows(
        h0 + 4 * NS_PER_SEC,
        110,
        &[("10.1", "5.0")],
        &[("10.9", "6.0")],
    ));
    // Valid update after recovery
    ob.extend(upd_rows(
        h0 + 5 * NS_PER_SEC,
        111,
        112,
        110,
        &[("10.1", "5.5")],
        &[],
    ));

    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/12/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            112,
            &[("10.1", "5.5")],
            &[("10.9", "6.0")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 10 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.chain_breaks, 1);
    // 1 initial snapshot + 1 empty invalidation snapshot + 1 recovery snapshot = 3
    assert_eq!(summary.snapshots_written, 3);
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!(summary.missing_trade_files.len(), 1);
}

#[tokio::test]
async fn missing_orderbook_hour_leaves_visible_gap_and_missing_trades_reported() {
    let tmp = TempDir::new("missing_hour");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 13);
    let h1 = h0 + NS_PER_HOUR;

    // Hour 13 has a snapshot at 13:00 and a final good update at 13:58:30 (no trades file).
    let mut ob0 = snap_rows(h0, 200, &[("20.0", "1.0")], &[("21.0", "1.0")]);
    ob0.extend(upd_rows(
        h0 + 58 * 60 * NS_PER_SEC + 30 * NS_PER_SEC,
        201,
        202,
        200,
        &[("20.0", "2.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
        &ob0,
    );
    // Hour 14 has NO orderbook and NO trades.
    // Run across 13:58..14:03.
    let summary = run_local(
        &src,
        &out,
        h0 + 58 * 60 * NS_PER_SEC,
        h1 + 3 * 60 * NS_PER_SEC,
    )
    .await
    .unwrap();
    assert_eq!(summary.orderbook_files_loaded, 1);
    assert_eq!(summary.missing_orderbook_files.len(), 1);
    assert_eq!(summary.missing_trade_files.len(), 2);
    // Opening seed at 13:58 + empty invalidation snapshot immediately after the
    // last good update at 13:58:30 = 2 snapshots; 0 stale minute images during
    // the silence (13:59, 14:00, 14:01, 14:02).
    assert_eq!(summary.snapshots_written, 2);
    assert_eq!(summary.minute_images_written, 0);
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 270 * NS_PER_SEC);

    // Verify the snapshot at 14:00 is empty (visible gap, no carried-forward book).
    let files = collect_avro_files(&out);
    let mut empty_snaps = 0usize;
    for f in files {
        let reader = AvroReader::new(File::open(&f).unwrap()).unwrap();
        for rec in reader {
            let AvroValue::Record(fields) = rec.unwrap() else {
                continue;
            };
            let is_snap = fields.iter().any(|(k, v)| {
                k == "eventType" && matches!(v, AvroValue::Enum(_, s) if s == "Snapshot")
            });
            if is_snap {
                for (k, v) in &fields {
                    if k == "payload"
                        && let AvroValue::Union(_, inner) = v
                        && let AvroValue::Record(pf) = inner.as_ref()
                    {
                        let empty_bids = pf.iter().any(|(pk, pv)| {
                            pk == "bids" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        let empty_asks = pf.iter().any(|(pk, pv)| {
                            pk == "asks" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        if empty_bids && empty_asks {
                            empty_snaps += 1;
                        }
                    }
                }
            }
        }
    }
    assert_eq!(empty_snaps, 1);
}

#[tokio::test]
async fn cutoff_parquet_file_is_rejected() {
    let tmp = TempDir::new("cutoff");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 15);
    let ob_path = src.join("aster_futures/2026-12-20/15/TESTUSDT_orderbook.parquet");
    let ob = snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]);
    write_orderbook_parquet(&ob_path, &ob);

    // Truncate the Parquet file in half to simulate a cut-off download.
    let bytes = fs::read(&ob_path).unwrap();
    fs::write(&ob_path, &bytes[..bytes.len() / 2]).unwrap();

    let err = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("corrupt or truncated"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn hour_boundary_continuous_and_broken_chain() {
    let tmp = TempDir::new("hour_boundary");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 16);
    let h1 = h0 + NS_PER_HOUR;
    let h2 = h1 + NS_PER_HOUR;

    // Hour 16 ends at u=502.
    let mut ob0 = snap_rows(h0, 500, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    ob0.extend(upd_rows(
        h1 - NS_PER_SEC,
        501,
        502,
        500,
        &[("100.0", "2.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/16/TESTUSDT_orderbook.parquet"),
        &ob0,
    );

    // Hour 17 starts with snapshot at last_update_id == 502 (continuous -> 0 breaks).
    let mut ob1 = snap_rows(h1, 502, &[("100.0", "2.0")], &[("101.0", "1.0")]);
    ob1.extend(upd_rows(
        h1 + NS_PER_SEC,
        503,
        504,
        502,
        &[("100.0", "3.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/17/TESTUSDT_orderbook.parquet"),
        &ob1,
    );

    // Hour 18 starts with snapshot at last_update_id == 999 != 504 (chain break!).
    let ob2 = snap_rows(h2, 999, &[("100.5", "4.0")], &[("101.5", "4.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/18/TESTUSDT_orderbook.parquet"),
        &ob2,
    );

    let summary = run_local(&src, &out, h0, h2 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.orderbook_files_loaded, 3);
    assert_eq!(summary.chain_breaks, 1);
}

#[tokio::test]
async fn book_message_split_over_many_rows_groups_correctly() {
    let tmp = TempDir::new("many_rows");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 19);

    let mut rng = Rng::new(SYNTHETIC_SEED);
    let mut ob = Vec::new();
    let ev_ms = h0 / NS_PER_MS;
    // 50 bid levels (ascending) + 50 ask levels (ascending) in one snapshot.
    for i in 0..50 {
        ob.push(SyntheticObRow {
            received_time: h0,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(1000),
            side: "bid",
            price: format!("{:.1}", 100.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    for i in 0..50 {
        ob.push(SyntheticObRow {
            received_time: h0,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(1000),
            side: "ask",
            price: format!("{:.1}", 200.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    // Single update split across 20 rows (10 bids + 10 asks) with same (received_time, final_update_id).
    let u_recv = h0 + 5 * NS_PER_SEC;
    let u_ev = u_recv / NS_PER_MS;
    for i in 0..10 {
        ob.push(SyntheticObRow {
            received_time: u_recv,
            event_time: u_ev,
            transaction_time: Some(u_ev - 2),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(1001),
            final_update_id: Some(1005),
            prev_final_update_id: Some(1000),
            last_update_id: None,
            side: "bid",
            price: format!("{:.1}", 100.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    for i in 0..10 {
        ob.push(SyntheticObRow {
            received_time: u_recv,
            event_time: u_ev,
            transaction_time: Some(u_ev - 2),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(1001),
            final_update_id: Some(1005),
            prev_final_update_id: Some(1000),
            last_update_id: None,
            side: "ask",
            price: format!("{:.1}", 200.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/19/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/20/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            1005,
            &[("100.0", "1.0")],
            &[("200.0", "1.0")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();
    // 100 snapshot rows grouped into 1 Snapshot; 20 update rows grouped into 1 L2Update.
    assert_eq!(summary.snapshots_written, 1);
    assert_eq!(summary.l2_updates_written, 1);
}

#[tokio::test]
async fn deterministic_and_split_range_match() {
    let tmp = TempDir::new("det_split");
    let src = tmp.path().join("src");
    let h0 = hour_ns(2026, 12, 20, 20);

    let mut ob = snap_rows(h0, 10, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    ob.extend(upd_rows(
        h0 + 5 * 60 * NS_PER_SEC,
        11,
        12,
        10,
        &[("100.0", "2.0")],
        &[],
    ));
    ob.extend(upd_rows(
        h0 + 20 * 60 * NS_PER_SEC,
        13,
        14,
        12,
        &[("100.0", "3.0")],
        &[("101.0", "4.0")],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/20/TESTUSDT_orderbook.parquet"),
        &ob,
    );

    let end = h0 + 30 * 60 * NS_PER_SEC;
    let mid = h0 + 15 * 60 * NS_PER_SEC;

    // Run twice -> identical filenames, identical metadata, and identical records.
    let out_a = tmp.path().join("run_a");
    let out_b = tmp.path().join("run_b");
    run_local(&src, &out_a, h0, end).await.unwrap();
    run_local(&src, &out_b, h0, end).await.unwrap();
    let files_a = collect_avro_files(&out_a);
    let files_b = collect_avro_files(&out_b);
    assert_eq!(files_a.len(), 2);
    assert_eq!(files_a.len(), files_b.len());
    for (fa, fb) in files_a.iter().zip(files_b.iter()) {
        assert_eq!(fa.file_name(), fb.file_name());
        let ra = AvroReader::new(File::open(fa).unwrap()).unwrap();
        let rb = AvroReader::new(File::open(fb).unwrap()).unwrap();
        assert_eq!(ra.user_metadata(), rb.user_metadata());
        let recs_a: Vec<AvroValue> = ra.map(|r| r.unwrap()).collect();
        let recs_b: Vec<AvroValue> = rb.map(|r| r.unwrap()).collect();
        assert_eq!(recs_a, recs_b);
    }

    // Split into two runs [h0, mid) and [mid, end) into one archive -> no overlap, same replay.
    let out_split = tmp.path().join("split");
    run_local(&src, &out_split, h0, mid).await.unwrap();
    run_local(&src, &out_split, mid, end).await.unwrap();
    let files_split = collect_avro_files(&out_split);
    assert_eq!(files_split.len(), 2);
    assert_eq!(files_split[0].file_name(), files_a[0].file_name());
    assert_eq!(files_split[1].file_name(), files_a[1].file_name());

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts_single = HistoricalMarketDataReader::new(Some(out_a.clone()))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();
    let pkts_split = HistoricalMarketDataReader::new(Some(out_split.clone()))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();
    assert_eq!(pkts_single.len(), pkts_split.len());
    for (a, b) in pkts_single.iter().zip(pkts_split.iter()) {
        assert_eq!(a.timestamp(), b.timestamp());
        assert_eq!(a.updates(), b.updates());
    }
}

#[tokio::test]
async fn split_inside_outage_matches_decoded_updates_and_timestamps() {
    let tmp = TempDir::new("split_outage");
    let src = tmp.path().join("src");
    let h0 = hour_ns(2026, 12, 20, 20);
    let mid = h0 + 15 * 60 * NS_PER_SEC;
    let end = h0 + 30 * 60 * NS_PER_SEC;

    // Seed at 20:00, update at 20:10, then an outage from 20:10 to 20:20 crossing
    // the 20:15 split boundary, followed by a reconnect snapshot at 20:20 and update at 20:21.
    let mut ob = snap_rows(h0, 10, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    ob.extend(upd_rows(
        h0 + 10 * 60 * NS_PER_SEC,
        11,
        12,
        10,
        &[("100.0", "2.0")],
        &[],
    ));
    ob.extend(snap_rows(
        h0 + 20 * 60 * NS_PER_SEC,
        500,
        &[("100.5", "3.0")],
        &[("101.5", "3.0")],
    ));
    ob.extend(upd_rows(
        h0 + 21 * 60 * NS_PER_SEC,
        501,
        502,
        500,
        &[("100.5", "4.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/20/TESTUSDT_orderbook.parquet"),
        &ob,
    );

    let out_single = tmp.path().join("single");
    let out_split = tmp.path().join("split");
    run_local(&src, &out_single, h0, end).await.unwrap();
    run_local(&src, &out_split, h0, mid).await.unwrap();
    run_local(&src, &out_split, mid, end).await.unwrap();

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts_single = HistoricalMarketDataReader::new(Some(out_single))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();
    let pkts_split = HistoricalMarketDataReader::new(Some(out_split))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();

    // The second split run writes an opening empty Snapshot at `mid` because no
    // valid book exists at `mid`. Excluding that redundant empty boundary marker,
    // every decoded update and timestamp must match identically across the outage.
    let is_empty_snap_at_mid = |p: &monte_feed::MarketDataPacket| {
        p.timestamp() == mid as u64
            && p.updates().len() == 1
            && p.updates()[0]
                .as_book_snapshot()
                .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
    };
    assert!(
        pkts_split.iter().any(is_empty_snap_at_mid),
        "expected opening empty snapshot at split boundary inside outage"
    );
    let split_filtered: Vec<_> = pkts_split
        .iter()
        .filter(|p| !is_empty_snap_at_mid(p))
        .collect();
    assert_eq!(pkts_single.len(), split_filtered.len());
    for (a, b) in pkts_single.iter().zip(split_filtered.iter()) {
        assert_eq!(a.timestamp(), b.timestamp());
        assert_eq!(a.updates(), b.updates());
    }
}

#[tokio::test]
async fn http_429_retry_after_redirect_and_cache() {
    let tmp = TempDir::new("http_429");
    let cache = tmp.path().join("cache");
    let sample_path = tmp.path().join("sample.parquet");
    let h0 = hour_ns(2026, 12, 20, 21);
    write_orderbook_parquet(
        &sample_path,
        &snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]),
    );
    let parquet_bytes = Arc::new(fs::read(&sample_path).unwrap());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = hits.clone();
    let body_srv = parquet_bytes.clone();

    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            let attempt = hits_srv.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                // First request: 429 with Retry-After: 0
                let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if req.starts_with("GET /download?") {
                // Second request: 302 redirect to a temporary signed URL
                let loc = format!("http://{addr}/signed-secret?token=DO_NOT_LEAK_TOKEN");
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {loc}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else {
                // Third request: signed URL serves the Parquet file
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body_srv.len()
                );
                sock.write_all(header.as_bytes()).await.unwrap();
                sock.write_all(&body_srv).await.unwrap();
            }
        }
    });

    let origin =
        CryptoHftDataOrigin::from_url(&format!("http://{addr}/download"), cache.clone(), 50)
            .unwrap();
    let mut client = CryptoHftDataClient::new(origin).unwrap();
    let dt = Utc.timestamp_nanos(h0);
    let path1 = client
        .fetch_parquet("aster_futures", dt, "TESTUSDT", "orderbook")
        .await
        .unwrap()
        .expect("downloaded parquet");
    assert!(path1.exists());
    assert_eq!(hits.load(Ordering::SeqCst), 3);

    // Second call must hit local cache without touching the server.
    let path2 = client
        .fetch_parquet("aster_futures", dt, "TESTUSDT", "orderbook")
        .await
        .unwrap()
        .expect("cached parquet");
    assert_eq!(path1, path2);
    assert_eq!(hits.load(Ordering::SeqCst), 3);

    server.await.unwrap();
}

#[tokio::test]
async fn outage_emits_invalidation_after_last_good_update_with_no_stale_minute_images() {
    let tmp = TempDir::new("outage_lookahead");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 22);
    let mut rng = Rng::new(SYNTHETIC_SEED ^ 0x1111);

    let mut ob = Vec::new();
    // Seed at 22:00:00, valid update at 22:00:40.
    ob.extend(snap_rows(
        h0,
        1000,
        &[("100.0", &rng.qty_str())],
        &[("101.0", &rng.qty_str())],
    ));
    let last_good_ns = h0 + 40 * NS_PER_SEC;
    ob.extend(upd_rows(
        last_good_ns,
        1001,
        1002,
        1000,
        &[("100.0", "2.000")],
        &[],
    ));
    // 40-second outage crossing the 22:01:00 minute boundary; reconnect snapshot at 22:01:20.
    let reconnect_ns = h0 + 80 * NS_PER_SEC;
    ob.extend(snap_rows(
        reconnect_ns,
        2000,
        &[("100.5", "3.000")],
        &[("101.5", "3.000")],
    ));
    ob.extend(upd_rows(
        reconnect_ns + 5 * NS_PER_SEC,
        2001,
        2002,
        2000,
        &[("100.5", "3.500")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/22/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/23/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            2002,
            &[("100.5", "3.500")],
            &[("101.5", "3.000")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 130 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.chain_breaks, 1);
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 40 * NS_PER_SEC);
    // Minute 22:01:00 fell inside the outage -> must NOT emit a stale minute image!
    // Minute 22:02:00 is after reconnect -> 1 minute image emitted.
    assert_eq!(summary.minute_images_written, 1);

    // Verify the empty invalidation snapshot was written at `last_good_ns` (22:00:40),
    // NOT at `reconnect_ns` (22:01:20).
    let files = collect_avro_files(&out);
    assert_eq!(files.len(), 1);
    let reader = AvroReader::new(File::open(&files[0]).unwrap()).unwrap();
    let mut empty_snap_times = Vec::new();
    let mut minute_image_times = Vec::new();
    for rec in reader {
        let AvroValue::Record(fields) = rec.unwrap() else {
            continue;
        };
        let mut et = "";
        let mut recv = 0i64;
        let mut ev_ts_is_null = false;
        let mut empty_book = false;
        for (k, v) in &fields {
            match k.as_str() {
                "eventType" => {
                    if let AvroValue::Enum(_, s) = v {
                        et = s.as_str();
                    }
                }
                "receivedTimestampNs" => {
                    if let AvroValue::Long(x) = v {
                        recv = *x;
                    }
                }
                "eventTimestampNs" => {
                    ev_ts_is_null = matches!(v, AvroValue::Union(0, _));
                }
                "payload" => {
                    if let AvroValue::Union(_, inner) = v
                        && let AvroValue::Record(pf) = inner.as_ref()
                    {
                        let eb = pf.iter().any(|(pk, pv)| {
                            pk == "bids" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        let ea = pf.iter().any(|(pk, pv)| {
                            pk == "asks" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        empty_book = eb && ea;
                    }
                }
                _ => {}
            }
        }
        if et == "Snapshot" && empty_book {
            empty_snap_times.push(recv);
        } else if et == "Snapshot" && ev_ts_is_null {
            minute_image_times.push(recv);
        }
    }
    assert_eq!(empty_snap_times, vec![last_good_ns]);
    assert_eq!(minute_image_times, vec![h0 + 120 * NS_PER_SEC]);
}

#[tokio::test]
async fn post_snapshot_update_with_earlier_received_time_is_clamped_to_snapshot() {
    let tmp = TempDir::new("clamp_backward");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 23);

    let mut ob = Vec::new();
    let snap_ns = h0 + 10 * NS_PER_SEC;
    ob.extend(snap_rows(
        snap_ns,
        500,
        &[("250.0", "1.0")],
        &[("251.0", "1.0")],
    ));
    // Source timestamps the update 197 ms BEFORE the reconnect snapshot it follows.
    let backward_ns = snap_ns - 197 * NS_PER_MS;
    ob.extend(upd_rows(
        backward_ns,
        501,
        502,
        500,
        &[("250.0", "2.5")],
        &[],
    ));
    // Subsequent normal update after the snapshot.
    ob.extend(upd_rows(
        snap_ns + 50 * NS_PER_MS,
        503,
        504,
        502,
        &[("250.0", "3.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/23/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-21/00/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            504,
            &[("250.0", "3.0")],
            &[("251.0", "1.0")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.clamped_book_updates, 1);
    // Opening empty Snapshot at h0 (no book valid yet) + real Snapshot at snap_ns.
    assert_eq!(summary.snapshots_written, 2);
    assert_eq!(summary.l2_updates_written, 2);

    // Every written Avro record must have monotonic receivedTimestampNs (opening
    // empty snapshot at h0, then snap_ns, clamped update at snap_ns, next update).
    let files = collect_avro_files(&out);
    assert_eq!(files.len(), 1);
    let reader = AvroReader::new(File::open(&files[0]).unwrap()).unwrap();
    let mut times = Vec::new();
    for rec in reader {
        let AvroValue::Record(fields) = rec.unwrap() else {
            continue;
        };
        for (k, v) in fields {
            if k == "receivedTimestampNs"
                && let AvroValue::Long(x) = v
            {
                times.push(x);
            }
        }
    }
    assert_eq!(times, vec![h0, snap_ns, snap_ns, snap_ns + 50 * NS_PER_MS]);
}

#[test]
fn rejects_unsupported_exchange() {
    assert_eq!(
        SupportedExchange::parse("aster_futures").unwrap(),
        SupportedExchange::AsterFutures
    );
    assert!(SupportedExchange::parse("binance_futures").is_err());
}

#[tokio::test]
async fn updates_beyond_the_snapshot_extend_the_book_until_a_side_is_empty() {
    let tmp = TempDir::new("beyond_snapshot");
    let src = tmp.path().join("src");
    let h0 = hour_ns(2026, 12, 20, 10);

    let mut ob = snap_rows(
        h0,
        100,
        &[("99.0", "1.0"), ("100.0", "1.0")],
        &[("101.0", "1.0"), ("102.0", "1.0")],
    );
    // Beyond the snapshot's outer prices on both sides: recorded.
    ob.extend(upd_rows(
        h0 + NS_PER_SEC,
        101,
        102,
        100,
        &[("98.0", "5.0")],
        &[("103.0", "5.0")],
    ));
    // Every bid from the snapshot goes. The book continues at 98.0.
    ob.extend(upd_rows(
        h0 + 2 * NS_PER_SEC,
        103,
        104,
        102,
        &[("100.0", "0"), ("99.0", "0")],
        &[],
    ));
    let orderbook = src.join("aster_futures/2026-12-20/10/TESTUSDT_orderbook.parquet");
    write_orderbook_parquet(&orderbook, &ob);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            104,
            &[("98.0", "5.0")],
            &[("101.0", "1.0")],
        ),
    );
    let end = h0 + 10 * NS_PER_SEC;
    let summary = run_local(&src, &tmp.path().join("kept"), h0, end)
        .await
        .unwrap();
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!((summary.crossed_books, summary.outages), (0, 0));

    // With no bids left at all, the book is still cleared.
    ob.extend(upd_rows(
        h0 + 3 * NS_PER_SEC,
        105,
        106,
        104,
        &[("98.0", "0")],
        &[],
    ));
    write_orderbook_parquet(&orderbook, &ob);
    let summary = run_local(&src, &tmp.path().join("cleared"), h0, end)
        .await
        .unwrap();
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!((summary.crossed_books, summary.outages), (1, 1));
}

#[tokio::test]
async fn two_separate_imports_with_missing_hour_emit_opening_empty_snapshot() {
    let tmp = TempDir::new("opening_gap");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 10);
    let h1 = h0 + NS_PER_HOUR;
    let h2 = h1 + NS_PER_HOUR;

    // Hour 10 has a normal book; hour 11 is missing; hour 12 has a delayed
    // snapshot arriving 30s into the hour (so no valid book exists at h2).
    let ob0 = snap_rows(h0, 10, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/10/TESTUSDT_orderbook.parquet"),
        &ob0,
    );
    let ob2 = snap_rows(
        h2 + 30 * NS_PER_SEC,
        50,
        &[("105.0", "2.0")],
        &[("106.0", "2.0")],
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/12/TESTUSDT_orderbook.parquet"),
        &ob2,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h2 + NS_PER_HOUR,
            50,
            &[("105.0", "2.0")],
            &[("106.0", "2.0")],
        ),
    );

    // Import 1: [h0, h1)
    run_local(&src, &out, h0, h1).await.unwrap();
    // Import 2: [h2, h2 + 60s) into the same archive (hour 11 was skipped/missing)
    let summary2 = run_local(&src, &out, h2, h2 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    // Opening empty Snapshot at h2 + real Snapshot at h2 + 30s = 2 snapshots.
    assert_eq!(summary2.snapshots_written, 2);

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&inst, h0 as u64, (h2 + 60 * NS_PER_SEC) as u64)
        .unwrap();
    assert!(
        pkts.iter().any(|p| {
            p.timestamp() == h2 as u64
                && p.updates().iter().any(|u| {
                    u.as_book_snapshot()
                        .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
                })
        }),
        "expected empty Snapshot at h2 to clear the carried-over hour-10 book"
    );
}

#[tokio::test]
async fn rejects_wrong_symbol_in_orderbook_and_trades() {
    let tmp = TempDir::new("wrong_symbol");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 11);

    // Orderbook file contains a row for ETHUSDT instead of TESTUSDT.
    let mut bad_ob = snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]);
    bad_ob[0].symbol = "ETHUSDT";
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &bad_ob,
    );
    let err_ob = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap_err();
    assert!(
        format!("{err_ob:#}").contains("unexpected symbol"),
        "expected wrong-symbol error for orderbook, got: {err_ob:#}"
    );

    // Fix orderbook, put wrong symbol in trades Parquet.
    let good_ob = snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &good_ob,
    );
    let bad_tr = vec![SyntheticTradeRow {
        received_time: h0 + NS_PER_SEC,
        event_time: (h0 + NS_PER_SEC) / NS_PER_MS,
        trade_time: (h0 + NS_PER_SEC) / NS_PER_MS,
        symbol: "ETHUSDT",
        trade_id: 1,
        price: "10.5".into(),
        quantity: "0.5".into(),
        is_buyer_maker: false,
        order_type: "MARKET",
    }];
    write_trades_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_trades.parquet"),
        &bad_tr,
    );
    let err_tr = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap_err();
    assert!(
        format!("{err_tr:#}").contains("unexpected symbol"),
        "expected wrong-symbol error for trades, got: {err_tr:#}"
    );
}

#[tokio::test]
async fn enforces_retry_after_download_size_and_level_count_caps() {
    // 1. Retry-After > MAX_RETRY_AFTER (300s) stops immediately on attempt 1.
    let tmp = TempDir::new("caps");
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = hits.clone();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let resp = format!(
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                MAX_RETRY_AFTER.as_secs() + 60
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });
        let origin = CryptoHftDataOrigin::from_url(
            &format!("http://{addr}/download"),
            tmp.path().join("cache_retry"),
            50,
        )
        .unwrap();
        let mut client = CryptoHftDataClient::new(origin).unwrap();
        let dt = Utc.timestamp_nanos(hour_ns(2026, 12, 20, 12));
        let err = client
            .fetch_parquet("aster_futures", dt, "TESTUSDT", "orderbook")
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("exceeds maximum wait"),
            "expected Retry-After limit error, got: {err:#}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        server.await.unwrap();
    }

    // 2. Per-message level count cap.
    let ob_path = tmp.path().join("ob.parquet");
    let h0 = hour_ns(2026, 12, 20, 12);
    let ob = snap_rows(
        h0,
        1,
        &[("100.0", "1.0"), ("99.0", "1.0"), ("98.0", "1.0")],
        &[("101.0", "1.0")],
    );
    write_orderbook_parquet(&ob_path, &ob);
    let mut reader = OrderbookMessageReader::open_with_limit(&ob_path, "TESTUSDT", 3).unwrap();
    let err_lvl = reader.next_message().unwrap_err();
    assert!(
        format!("{err_lvl:#}").contains("exceeded maximum level limit"),
        "expected level-limit error, got: {err_lvl:#}"
    );

    // 3. Oversized download returns DownloadStreamError::Oversized (no retries).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        let _ = sock.read(&mut buf).await;
        let body = vec![b'x'; 2048];
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        sock.write_all(header.as_bytes()).await.unwrap();
        sock.write_all(&body).await.unwrap();
    });
    let resp = reqwest::get(format!("http://{addr}/big")).await.unwrap();
    let err_sz = stream_response_to_temp(resp, &tmp.path().join("dl.tmp"), "test.parquet", 1024)
        .await
        .unwrap_err();
    let DownloadStreamError::Oversized(err_inner) = err_sz else {
        panic!("expected non-retryable Oversized error");
    };
    let err_msg = format!("{err_inner:#}");
    assert!(
        err_msg.contains("exceeds limit") || err_msg.contains("exceeded size limit"),
        "expected size-limit error, got: {err_msg}"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn no_source_files_writes_no_archive_file() {
    let tmp = TempDir::new("no_source_files");
    let src = tmp.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 14);

    let summary = run_local(&src, &out, h0, h0 + NS_PER_HOUR).await.unwrap();
    assert_eq!(summary.orderbook_files_loaded, 0);
    assert_eq!(summary.missing_orderbook_files.len(), 1);
    assert_eq!(summary.snapshots_written, 0);
    assert!(
        collect_avro_files(&out).is_empty(),
        "expected no archive files when no source data exists"
    );
}

#[tokio::test]
async fn first_hour_missing_second_hour_present_emits_opening_empty_snapshot_then_real() {
    let tmp = TempDir::new("first_missing_second_present");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 14);
    let h1 = h0 + NS_PER_HOUR;

    // Hour 14 is missing; hour 15 has a normal snapshot at h1.
    let ob1 = snap_rows(h1, 200, &[("100.0", "1.5")], &[("101.0", "1.5")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/15/TESTUSDT_orderbook.parquet"),
        &ob1,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/16/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h1 + NS_PER_HOUR,
            200,
            &[("100.0", "1.5")],
            &[("101.0", "1.5")],
        ),
    );

    let summary = run_local(&src, &out, h0, h1 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.missing_orderbook_files.len(), 1);
    assert_eq!(summary.orderbook_files_loaded, 1);
    // Opening empty Snapshot at h0 + real Snapshot at h1 = 2 snapshots.
    assert_eq!(summary.snapshots_written, 2);

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&inst, h0 as u64, (h1 + 60 * NS_PER_SEC) as u64)
        .unwrap();
    assert!(
        pkts.iter().any(|p| {
            p.timestamp() == h0 as u64
                && p.updates().iter().any(|u| {
                    u.as_book_snapshot()
                        .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
                })
        }),
        "expected opening empty Snapshot at h0"
    );
    assert!(
        pkts.iter().any(|p| {
            p.timestamp() == h1 as u64
                && p.updates().iter().any(|u| {
                    u.as_book_snapshot()
                        .is_some_and(|s| !s.bids.is_empty() && !s.asks.is_empty())
                })
        }),
        "expected real Snapshot at h1"
    );
}

#[tokio::test]
async fn final_hour_boundary_peeks_next_hour_for_missing_broken_and_clean() {
    let h0 = hour_ns(2026, 12, 20, 13);
    let h1 = h0 + NS_PER_HOUR;
    let last_good = h1 - 90 * NS_PER_SEC; // 13:58:30

    let make_h0 = || {
        let mut ob = snap_rows(h0, 100, &[("100.0", "1.0")], &[("101.0", "1.0")]);
        ob.extend(upd_rows(last_good, 101, 105, 100, &[("100.0", "2.0")], &[]));
        ob
    };

    // 1. Missing next hour (14:00 absent) -> empties book at 13:58:30, counts 90s outage,
    //    does NOT count hour 14 in orderbook_files_loaded or missing_orderbook_files.
    {
        let tmp = TempDir::new("final_hour_missing");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
            &make_h0(),
        );
        let summary = run_local(&src, &out, h0, h1).await.unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.outages, 1);
        assert_eq!(summary.total_outage_ns, 90 * NS_PER_SEC);
        assert_eq!(summary.minute_images_written, 58); // 13:01..13:58, NOT 13:59
    }

    // 2. Broken chain in next hour (14:00 opens with reconnect snapshot id=999 != 105) ->
    //    empties book at 13:58:30, counts 90s outage, writes nothing from hour 14, files=1.
    {
        let tmp = TempDir::new("final_hour_broken");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
            &make_h0(),
        );
        let ob1 = snap_rows(h1, 999, &[("100.0", "5.0")], &[("101.0", "5.0")]);
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/14/TESTUSDT_orderbook.parquet"),
            &ob1,
        );
        let summary = run_local(&src, &out, h0, h1).await.unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.chain_breaks, 1);
        assert_eq!(summary.outages, 1);
        assert_eq!(summary.total_outage_ns, 90 * NS_PER_SEC);
        assert_eq!(summary.minute_images_written, 58);
    }

    // 3. Clean continuation in next hour (14:00 opens with snapshot id=105 == last_update_id) ->
    //    no outage, keeps book valid through 13:59, writes nothing from hour 14, files=1.
    {
        let tmp = TempDir::new("final_hour_clean");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
            &make_h0(),
        );
        let ob1 = snap_rows(h1, 105, &[("100.0", "2.0")], &[("101.0", "1.0")]);
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/14/TESTUSDT_orderbook.parquet"),
            &ob1,
        );
        let summary = run_local(&src, &out, h0, h1).await.unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.chain_breaks, 0);
        assert_eq!(summary.outages, 0);
        assert_eq!(summary.total_outage_ns, 0);
        assert_eq!(summary.minute_images_written, 59); // 13:01..13:59
    }
}

#[tokio::test]
async fn opening_late_snapshot_counts_outage_and_empty_import_writes_no_file() {
    let tmp = TempDir::new("opening_late_snap");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 15);
    let h1 = h0 + NS_PER_HOUR;

    // First snapshot arrives 10 seconds after write_start_ns; next hour continues cleanly.
    let ob0 = snap_rows(
        h0 + 10 * NS_PER_SEC,
        200,
        &[("100.0", "1.5")],
        &[("101.0", "1.5")],
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/15/TESTUSDT_orderbook.parquet"),
        &ob0,
    );
    let ob1 = snap_rows(h1, 200, &[("100.0", "1.5")], &[("101.0", "1.5")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/16/TESTUSDT_orderbook.parquet"),
        &ob1,
    );

    let summary = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 10 * NS_PER_SEC);
    assert_eq!(summary.snapshots_written, 2); // opening empty at h0 + real at h0+10s
}

#[tokio::test]
async fn exchange_info_enforces_content_length_and_streamed_byte_cap() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn serve_once(raw_response: &'static [u8]) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                let _ = sock.write_all(raw_response).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}/fapi/v3/exchangeInfo"), handle)
    }

    // 1. Small response within cap succeeds.
    let (url, h) = serve_once(
        b"HTTP/1.1 200 OK\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"symbols\":[]}",
    )
    .await;
    let body = crate::fetch_exchange_info_from_url(&url, 64).await.unwrap();
    assert_eq!(body, br#"{"symbols":[]}"#);
    h.await.unwrap();

    // 2. Oversized Content-Length is rejected.
    let (url, h) =
        serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n").await;
    let err = crate::fetch_exchange_info_from_url(&url, 32)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("Content-Length"),
        "got: {err:#}"
    );
    h.await.unwrap();

    // 3. Chunked response (no Content-Length) exceeding cap is rejected while streaming.
    let (url, h) = serve_once(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n28\r\n0123456789012345678901234567890123456789\r\n0\r\n\r\n",
    ).await;
    let err = crate::fetch_exchange_info_from_url(&url, 32)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("exceeds 32-byte cap"),
        "got: {err:#}"
    );
    h.await.unwrap();
}
