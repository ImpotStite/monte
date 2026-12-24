use crate::backfill::{BackfillConfig, BackfillSummary, for_each_book_hour, run_backfill};
use crate::history_client::{
    BookFileEntry, HISTORY_SCHEMA_VERSION, HistoryClient, HistoryOrigin,
    L2_BOOK_SCHEMA_FINGERPRINT, TRADES_SCHEMA_FINGERPRINT,
};
use crate::parquet_reader::{read_l2_book_parquet, read_trades_parquet};
use apache_avro::Codec;
use chrono::{DateTime, NaiveDate};
use monte_core::{InstrumentId, Side};
use monte_feed::{MarketDataPacket, MarketDataUpdatePayload, SnapshotUpdate};
use monte_market_data::replay::{
    HistoricalMarketDataReader, HistoricalReplayRun, recorded_size_rules,
};
use monte_venues::phoenix::MarketRequest;
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, FixedLenByteArray, FixedLenByteArrayType, Int32Type,
    Int64Type,
};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::{SerializedColumnWriter, SerializedFileWriter};
use parquet::schema::parser::parse_message_type;
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn temp_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "monte_phoenix_test_{label}_{}_{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// One leaf column's values, with definition and repetition levels when the
/// column is optional or nested.
enum Values {
    I32(Vec<i32>),
    I64(Vec<i64>),
    Bool(Vec<bool>),
    Str(Vec<&'static str>),
    /// Unscaled decimals as `width`-byte big-endian two's complement.
    Decimal {
        unscaled: Vec<i128>,
        width: usize,
    },
}

struct Leaf {
    values: Values,
    def: Option<Vec<i16>>,
    rep: Option<Vec<i16>>,
}

impl Leaf {
    fn required(values: Values) -> Self {
        Self {
            values,
            def: None,
            rep: None,
        }
    }
}

fn u32s(v: &[u32]) -> Leaf {
    Leaf::required(Values::I32(v.iter().map(|&x| x as i32).collect()))
}

fn u64s(v: &[u64]) -> Leaf {
    Leaf::required(Values::I64(v.iter().map(|&x| x as i64).collect()))
}

fn i64s(v: &[i64]) -> Leaf {
    Leaf::required(Values::I64(v.to_vec()))
}

fn strs(v: &[&'static str]) -> Leaf {
    Leaf::required(Values::Str(v.to_vec()))
}

fn bools(v: &[bool]) -> Leaf {
    Leaf::required(Values::Bool(v.to_vec()))
}

fn decimals(v: &[i128], width: usize) -> Leaf {
    Leaf::required(Values::Decimal {
        unscaled: v.to_vec(),
        width,
    })
}

fn optional_u64s(v: &[Option<u64>]) -> Leaf {
    Leaf {
        values: Values::I64(v.iter().flatten().map(|&x| x as i64).collect()),
        def: Some(v.iter().map(|x| i16::from(x.is_some())).collect()),
        rep: None,
    }
}

fn write_leaf(col: &mut SerializedColumnWriter<'_>, leaf: &Leaf) {
    let def = leaf.def.as_deref();
    let rep = leaf.rep.as_deref();
    match &leaf.values {
        Values::I32(v) => col.typed::<Int32Type>().write_batch(v, def, rep),
        Values::I64(v) => col.typed::<Int64Type>().write_batch(v, def, rep),
        Values::Bool(v) => col.typed::<BoolType>().write_batch(v, def, rep),
        Values::Str(v) => {
            let v: Vec<ByteArray> = v.iter().map(|s| ByteArray::from(*s)).collect();
            col.typed::<ByteArrayType>().write_batch(&v, def, rep)
        }
        Values::Decimal { unscaled, width } => {
            let v: Vec<FixedLenByteArray> = unscaled
                .iter()
                .map(|x| FixedLenByteArray::from(x.to_be_bytes()[16 - width..].to_vec()))
                .collect();
            col.typed::<FixedLenByteArrayType>()
                .write_batch(&v, def, rep)
        }
    }
    .unwrap();
}

/// A one-row-group Parquet file from leaf columns in schema order, written
/// with the `parquet` crate's column writers alone.
fn write_parquet_bytes(schema: &str, leaves: &[Leaf]) -> (Vec<u8>, String) {
    let schema = Arc::new(parse_message_type(schema).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let mut buf = Vec::new();
    let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
    let mut row_group = writer.next_row_group().unwrap();
    for leaf in leaves {
        let mut col = row_group
            .next_column()
            .unwrap()
            .expect("schema has this leaf");
        write_leaf(&mut col, leaf);
        col.close().unwrap();
    }
    assert!(
        row_group.next_column().unwrap().is_none(),
        "every leaf written"
    );
    row_group.close().unwrap();
    writer.close().unwrap();
    let sha = hex::encode(Sha256::digest(&buf));
    (buf, sha)
}

const TRADES_SCHEMA: &str = "
message trades {
  required int32 asset_id (UINT_32);
  required int64 slot (UINT_64);
  required int32 slot_index (UINT_32);
  required int32 instruction_index (UINT_32);
  required int32 event_index (UINT_32);
  required int64 timestamp_s;
  required binary symbol (UTF8);
  required binary side (UTF8);
  required int64 base_lots (UINT_64);
  required int64 quote_lots (UINT_64);
  required int64 price_ticks (UINT_64);
  required binary liquidity_source (UTF8);
  required binary instruction_type (UTF8);
  required boolean is_liquidation;
  required int64 trade_sequence_number (UINT_64);
  optional int64 order_sequence_number (UINT_64);
  optional int64 spline_sequence_number (UINT_64);
  required fixed_len_byte_array(16) price (DECIMAL(38,15));
  required fixed_len_byte_array(16) size (DECIMAL(38,9));
  required fixed_len_byte_array(9) notional (DECIMAL(20,6));
}";

/// Position of `trade_sequence_number` among [`trades_leaves`].
const TRADE_SEQUENCE_LEAF: usize = 14;

fn trades_leaves() -> Vec<Leaf> {
    vec![
        u32s(&[42, 42, 42]),
        u64s(&[400_000_002, 400_000_003, 400_000_004]),
        u32s(&[1, 0, 2]),
        u32s(&[0, 0, 0]),
        u32s(&[0, 1, 0]),
        i64s(&[1_797_465_602, 1_797_465_602, 1_797_465_603]),
        strs(&["SOL", "SOL", "SOL"]),
        strs(&["buy", "sell", "buy"]),
        u64s(&[150, 200, 100]),
        u64s(&[225_000_000, 299_800_000, 150_000_000]),
        u64s(&[150_000, 149_900, 150_000]),
        strs(&["fifo", "spline", "fifo"]),
        strs(&["place_limit", "place_limit", "place_limit"]),
        bools(&[false, false, false]),
        u64s(&[100, 101, 102]),
        optional_u64s(&[Some(500), None, Some(501)]),
        optional_u64s(&[None, Some(7), None]),
        decimals(
            &[
                150_000_000_000_000_000,
                149_900_000_000_000_000,
                150_000_000_000_000_000,
            ],
            16,
        ),
        decimals(&[1_500_000_000, 2_000_000_000, 1_000_000_000], 16),
        // Unread, but a negative value in a 9-byte decimal must not trip the reader.
        decimals(&[225_000_000, -299_800_000, 150_000_000], 9),
    ]
}

fn build_trades_parquet() -> (Vec<u8>, String) {
    write_parquet_bytes(TRADES_SCHEMA, &trades_leaves())
}

const L2_LEVEL_FIELDS: &str = "
      required int64 price_ticks (UINT_64);
      required fixed_len_byte_array(16) price (DECIMAL(38,15));
      required int64 size_lots (UINT_64);
      required fixed_len_byte_array(16) size (DECIMAL(38,9));
      required int64 fifo_size_lots (UINT_64);
      required fixed_len_byte_array(16) fifo_size (DECIMAL(38,9));
      required int64 spline_size_lots (UINT_64);
      required fixed_len_byte_array(16) spline_size (DECIMAL(38,9));
      required int32 num_orders (UINT_32);";

fn l2_book_schema() -> String {
    let side = |name: &str| {
        format!(
            "  required group {name} (LIST) {{
    repeated group list {{
      required group element {{{L2_LEVEL_FIELDS}
      }}
    }}
  }}
"
        )
    };
    format!(
        "message l2_book {{
  required int32 asset_id (UINT_32);
  required binary symbol (UTF8);
  required int64 slot (UINT_64);
  required int64 timestamp_s;
  required int64 sequence_number (UINT_64);
  required int64 total_bid_size_lots (UINT_64);
  required int64 total_ask_size_lots (UINT_64);
  required fixed_len_byte_array(16) total_bid_size (DECIMAL(38,9));
  required fixed_len_byte_array(16) total_ask_size (DECIMAL(38,9));
  required fixed_len_byte_array(16) total_bid_notional (DECIMAL(38,6));
  required fixed_len_byte_array(16) total_ask_notional (DECIMAL(38,6));
{}{}}}",
        side("bids"),
        side("asks")
    )
}

/// `(price_ticks, price, size_lots, size, fifo_size_lots, fifo_size,
/// spline_size_lots, spline_size, num_orders)`.
type LevelRow = (u64, i128, u64, i128, u64, i128, u64, i128, u32);

/// The nine leaf columns of a `bids` or `asks` list of level structs: one
/// repetition per level, and definition level 0 for a row with no levels.
fn l2_side(rows: &[&[LevelRow]]) -> Vec<Leaf> {
    let mut def = Vec::new();
    let mut rep = Vec::new();
    for row in rows {
        if row.is_empty() {
            def.push(0);
            rep.push(0);
        }
        for i in 0..row.len() {
            def.push(1);
            rep.push(i16::from(i > 0));
        }
    }
    let levels: Vec<LevelRow> = rows.iter().flat_map(|r| r.iter().copied()).collect();
    let nested = |values| Leaf {
        values,
        def: Some(def.clone()),
        rep: Some(rep.clone()),
    };
    let u64_col =
        |f: fn(&LevelRow) -> u64| Values::I64(levels.iter().map(|l| f(l) as i64).collect());
    let dec_col = |f: fn(&LevelRow) -> i128| Values::Decimal {
        unscaled: levels.iter().map(f).collect(),
        width: 16,
    };
    vec![
        nested(u64_col(|l| l.0)),
        nested(dec_col(|l| l.1)),
        nested(u64_col(|l| l.2)),
        nested(dec_col(|l| l.3)),
        nested(u64_col(|l| l.4)),
        nested(dec_col(|l| l.5)),
        nested(u64_col(|l| l.6)),
        nested(dec_col(|l| l.7)),
        nested(Values::I32(levels.iter().map(|l| l.8 as i32).collect())),
    ]
}

fn build_l2_book_parquet() -> (Vec<u8>, String) {
    let bids = l2_side(&[
        &[(
            149_950,
            149_950_000_000_000_000,
            1000,
            10_000_000_000,
            400,
            4_000_000_000,
            600,
            6_000_000_000,
            2,
        )],
        &[(
            149_960,
            149_960_000_000_000_000,
            1200,
            12_000_000_000,
            500,
            5_000_000_000,
            700,
            7_000_000_000,
            3,
        )],
        &[(
            149_900,
            149_900_000_000_000_000,
            800,
            8_000_000_000,
            300,
            3_000_000_000,
            500,
            5_000_000_000,
            2,
        )],
    ]);
    let asks = l2_side(&[
        &[(
            150_000,
            150_000_000_000_000_000,
            900,
            9_000_000_000,
            300,
            3_000_000_000,
            600,
            6_000_000_000,
            2,
        )],
        &[(
            150_010,
            150_010_000_000_000_000,
            1100,
            11_000_000_000,
            400,
            4_000_000_000,
            700,
            7_000_000_000,
            3,
        )],
        &[(
            150_000,
            150_000_000_000_000_000,
            1000,
            10_000_000_000,
            400,
            4_000_000_000,
            600,
            6_000_000_000,
            2,
        )],
    ]);
    let mut leaves = vec![
        u32s(&[42, 42, 42]),
        strs(&["SOL", "SOL", "SOL"]),
        u64s(&[400_000_001, 400_000_002, 400_000_003]),
        i64s(&[1_797_465_601, 1_797_465_602, 1_797_465_602]),
        u64s(&[0, 1, 2]),
        u64s(&[1000, 1200, 800]),
        u64s(&[900, 1100, 1000]),
        decimals(&[10_000_000_000, 12_000_000_000, 8_000_000_000], 16),
        decimals(&[9_000_000_000, 11_000_000_000, 10_000_000_000], 16),
        decimals(&[1_499_500_000, 1_799_520_000, 1_199_200_000], 16),
        decimals(&[1_350_000_000, 1_650_110_000, 1_500_000_000], 16),
    ];
    leaves.extend(bids);
    leaves.extend(asks);
    write_parquet_bytes(&l2_book_schema(), &leaves)
}

#[test]
fn readers_find_columns_by_name_and_decode_nested_levels() {
    let (trades, _) = build_trades_parquet();
    let (rows, total) = read_trades_parquet(trades, &HashSet::new()).unwrap();
    assert_eq!(total, 3);
    let parsed: Vec<_> = rows
        .iter()
        .map(|t| {
            (
                t.slot,
                t.is_buy,
                t.price,
                t.size,
                t.liquidity_source.as_str(),
            )
        })
        .collect();
    assert_eq!(
        parsed,
        vec![
            (400_000_002, true, 150.0, 1.5, "fifo"),
            (400_000_003, false, 149.9, 2.0, "spline"),
            (400_000_004, true, 150.0, 1.0, "fifo"),
        ]
    );
    let (trades, _) = build_trades_parquet();
    let (filtered, total) = read_trades_parquet(trades, &HashSet::from([7])).unwrap();
    assert!(filtered.is_empty());
    assert_eq!(total, 3, "row count covers filtered-out rows");

    let (book, _) = build_l2_book_parquet();
    let books = read_l2_book_parquet(book).unwrap();
    assert_eq!(books.len(), 3);
    assert_eq!(books[1].sequence_number, 1);
    assert_eq!(
        (books[1].bids[0].price, books[1].bids[0].size),
        (149.96, 12.0)
    );
    assert_eq!(
        (books[1].asks[0].price, books[1].asks[0].size),
        (150.01, 11.0)
    );
}

#[test]
fn readers_reject_missing_columns_and_nulls() {
    let schema = "message t { required int32 asset_id (UINT_32); }";
    let (bytes, _) = write_parquet_bytes(schema, &[u32s(&[42])]);
    let err = read_trades_parquet(bytes, &HashSet::new()).unwrap_err();
    assert!(
        err.to_string().contains("missing Parquet column \"slot\""),
        "{err:#}"
    );

    let schema = TRADES_SCHEMA.replace(
        "required int64 trade_sequence_number",
        "optional int64 trade_sequence_number",
    );
    let mut leaves = trades_leaves();
    leaves[TRADE_SEQUENCE_LEAF] = optional_u64s(&[Some(100), None, Some(102)]);
    let (bytes, _) = write_parquet_bytes(&schema, &leaves);
    let err = read_trades_parquet(bytes, &HashSet::new()).unwrap_err();
    assert!(
        err.to_string()
            .contains("null in non-nullable Parquet column \"trade_sequence_number\""),
        "{err:#}"
    );
}

fn seed_history_tree(root: &Path, day: NaiveDate, trades: &[Leaf]) {
    fs::write(
        root.join("markets.json"),
        serde_json::to_vec_pretty(&json!({
            "schema_version": HISTORY_SCHEMA_VERSION,
            "network": "mainnet",
            "markets": [{
                "asset_id": 42,
                "symbol": "SOL",
                "market_pubkey": "SolMarketPubkey11111111111111111111111111111",
                "status": "active",
                "quote_symbol": "USDC",
                "tick_size_quote_lots": 10_000,
                "base_lot_decimals": -1,
                "quote_lot_decimals": 6,
                "price_increment": "0.001",
                "size_increment": "10",
                "created_at_s": 1_700_000_000
            }]
        }))
        .unwrap(),
    )
    .unwrap();

    let (trades_bytes, trades_sha) = write_parquet_bytes(TRADES_SCHEMA, trades);
    let trades_rel = format!("trades/{day}/trades-{day}.parquet");
    let trades_path = root.join(&trades_rel);
    fs::create_dir_all(trades_path.parent().unwrap()).unwrap();
    fs::write(&trades_path, &trades_bytes).unwrap();

    let manifest_bytes = serde_json::to_vec_pretty(&json!({
        "schema_version": HISTORY_SCHEMA_VERSION,
        "date": day.to_string(),
        "revision": 2,
        "files": [{
            "dataset": "trades",
            "schema_version": HISTORY_SCHEMA_VERSION,
            "schema_fingerprint": TRADES_SCHEMA_FINGERPRINT,
            "path": trades_rel,
            "rows": 3,
            "bytes": trades_bytes.len(),
            "sha256": trades_sha
        }]
    }))
    .unwrap();
    let manifest_sha = hex::encode(Sha256::digest(&manifest_bytes));
    let rev_rel = format!("manifests/daily/revisions/{day}/0002/{manifest_sha}.json");
    let rev_path = root.join(&rev_rel);
    fs::create_dir_all(rev_path.parent().unwrap()).unwrap();
    fs::write(&rev_path, &manifest_bytes).unwrap();

    fs::write(
        root.join("corrections.json"),
        serde_json::to_vec_pretty(&json!({
            "schema_version": HISTORY_SCHEMA_VERSION,
            "corrections": [{
                "date": day.to_string(),
                "revision": 2,
                "manifest_path": rev_rel,
                "manifest_sha256": manifest_sha
            }]
        }))
        .unwrap(),
    )
    .unwrap();

    let (book_bytes, book_sha) = build_l2_book_parquet();
    let book_rel = format!("l2_book/42/{day}/l2_book-42-{day}-00.parquet");
    let book_path = root.join(&book_rel);
    fs::create_dir_all(book_path.parent().unwrap()).unwrap();
    fs::write(&book_path, &book_bytes).unwrap();

    let book_manifest_path = root.join(format!("manifests/book/{day}.json"));
    fs::create_dir_all(book_manifest_path.parent().unwrap()).unwrap();
    fs::write(
        &book_manifest_path,
        serde_json::to_vec_pretty(&json!({
            "schema_version": HISTORY_SCHEMA_VERSION,
            "date": day.to_string(),
            "closing_snapshot_verified": true,
            "drift_warnings": [],
            "files": [{
                "dataset": "l2_book",
                "schema_fingerprint": L2_BOOK_SCHEMA_FINGERPRINT,
                "hour": 0,
                "asset_id": 42,
                "symbol": "SOL",
                "path": book_rel,
                "rows": 3,
                "bytes": book_bytes.len(),
                "sha256": book_sha
            }]
        }))
        .unwrap(),
    )
    .unwrap();
}

fn backfill_config(history_dir: &Path, md_root: &Path) -> BackfillConfig {
    let write_start_ns = 1_797_465_602_000_000_000_i64;
    let write_end_ns = 1_797_465_604_000_000_000_i64;
    BackfillConfig {
        origin: HistoryOrigin::Local(history_dir.to_owned()),
        market_data_root: md_root.to_owned(),
        markets: vec![MarketRequest {
            symbol: "SOL".into(),
            asset_id: None,
        }],
        write_start_ns,
        write_end_ns,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        require_verified_book: false,
        staging: false,
    }
}

#[tokio::test]
async fn staging_reuses_only_the_same_listings_and_verification_policy() {
    let history = temp_dir("staging_history");
    let output = temp_dir("staging");
    let t = MIDNIGHT_S + 100;
    write_history(
        &history,
        &[
            listing(SOL, "SOL", MIDNIGHT_S - 86_400, None),
            listing(BTC, "BTC", MIDNIGHT_S - 86_400, None),
        ],
        &[row(SOL, 101, t)],
        &[row(SOL, 100, t), row(BTC, 100, t)],
    );
    let mut config = window(&history, &output, &[("SOL", None)], t - 10, t + 10);
    config.staging = true;
    assert_eq!(run_backfill(&config).await.unwrap().markets_written, 1);
    assert_eq!(run_backfill(&config).await.unwrap().markets_written, 0);
    config.require_verified_book = true;
    assert!(
        run_backfill(&config)
            .await
            .unwrap_err()
            .to_string()
            .contains("verification policy")
    );
    config.require_verified_book = false;
    config.markets[0].symbol = "BTC".into();
    assert!(
        run_backfill(&config)
            .await
            .unwrap_err()
            .to_string()
            .contains("staging markets")
    );
    fs::remove_dir_all(history).unwrap();
    fs::remove_dir_all(output).unwrap();
}

#[tokio::test]
async fn unverified_books_are_allowed_unless_strict_and_integrity_checks_always_apply() {
    let day = NaiveDate::from_ymd_opt(2026, 12, 17).unwrap();
    let history = temp_dir("manifest");
    seed_history_tree(&history, day, &trades_leaves());
    let path = history.join(format!("manifests/book/{day}.json"));
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for (verified, warnings) in [(false, json!([])), (true, json!(["drift"]))] {
        manifest["closing_snapshot_verified"] = json!(verified);
        manifest["drift_warnings"] = warnings;
        fs::write(&path, manifest.to_string()).unwrap();
        let output = temp_dir("strict");
        let mut config = backfill_config(&history, &output);
        config.require_verified_book = true;
        let err = run_backfill(&config).await.unwrap_err().to_string();
        assert!(err.contains("2026-12-17 is unverified"), "{err}");
        config.require_verified_book = false;
        assert_eq!(run_backfill(&config).await.unwrap().trades_written, 3);
        fs::remove_dir_all(output).unwrap();
    }

    for (field, value, expected) in [
        ("rows", json!(4), "l2_book row count mismatch"),
        ("sha256", json!("bad"), "SHA-256 mismatch"),
    ] {
        manifest["files"][0][field] = value;
        fs::write(&path, manifest.to_string()).unwrap();
        let output = temp_dir("integrity");
        let err = run_backfill(&backfill_config(&history, &output))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains(expected), "{err}");
        fs::remove_dir_all(output).unwrap();
    }
    fs::remove_dir_all(history).unwrap();
}

#[tokio::test]
async fn prefetch_delivers_a_full_day_in_hour_order() {
    let root = temp_dir("prefetch");
    let client = HistoryClient::new(HistoryOrigin::Local(root.clone())).unwrap();
    let entries: Vec<_> = (0..24u8)
        .map(|hour| {
            let path = format!("{hour}.parquet");
            fs::write(root.join(&path), [hour]).unwrap();
            BookFileEntry {
                dataset: "l2_book".into(),
                schema_fingerprint: L2_BOOK_SCHEMA_FINGERPRINT.into(),
                hour,
                asset_id: Some(42),
                path,
                rows: 1,
                bytes: 1,
                sha256: hex::encode(Sha256::digest([hour])),
            }
        })
        .collect();
    let mut emitted = Vec::new();
    for_each_book_hour(
        &client,
        &entries.iter().collect::<Vec<_>>(),
        |entry, bytes| {
            assert_eq!(bytes, [entry.hour]);
            emitted.push(entry.hour);
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(emitted, (0..24).collect::<Vec<_>>());
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn backfill_and_replay_preserve_exact_prices_window_and_causal_order() {
    let day = NaiveDate::from_ymd_opt(2026, 12, 17).unwrap();
    let history_dir = temp_dir("history");
    let md_root = temp_dir("md_root");
    seed_history_tree(&history_dir, day, &trades_leaves());
    let config = backfill_config(&history_dir, &md_root);
    let (write_start_ns, write_end_ns) = (config.write_start_ns, config.write_end_ns);
    let summary = run_backfill(&config).await.unwrap();
    assert_eq!(summary.days_processed, 1);
    assert_eq!(summary.markets_written, 1);
    assert_eq!(summary.snapshots_written, 4);
    assert_eq!(summary.trades_written, 3);

    let rules = recorded_size_rules(&md_root, "PHOENIX.SOLUSDCP")
        .unwrap()
        .expect("expected Phoenix size rules");
    assert_eq!(rules.size_units, Some(0.1));

    let reader = HistoricalMarketDataReader::new(Some(md_root.clone())).unwrap();
    let inst = InstrumentId::from("PHOENIX.SOLUSDCP");
    let packets1 = reader
        .load_packets(&inst, write_start_ns as u64, write_end_ns as u64)
        .unwrap();
    let packets2 = reader
        .load_packets(&inst, write_start_ns as u64, write_end_ns as u64)
        .unwrap();
    assert_eq!(packets1, packets2, "replay must be deterministic");

    // 4 distinct packets: the opening image @ 602s, then slots 2, 3 and 4. The
    // day's trades span only seconds 602 and 603, so each second has a traded
    // slot on one side alone and its slots sit by the middle of the second.
    let timestamps: Vec<u64> = packets1.iter().map(|p| p.timestamp()).collect();
    assert_eq!(
        timestamps,
        vec![
            1_797_465_602_000_000_000,
            1_797_465_602_499_999_800,
            1_797_465_602_499_999_900,
            1_797_465_603_500_000_100,
        ]
    );

    let mut kinds = Vec::new();
    for pkt in &packets1 {
        for upd in pkt.updates() {
            match &upd.payload {
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) => {
                    let bid = snap.bids[0].price;
                    let ask = snap.asks[0].price;
                    assert!(bid < ask, "book must not be crossed: {bid} >= {ask}");
                    kinds.push(("snap", bid, ask));
                }
                MarketDataUpdatePayload::PublicTrade(trade) => {
                    let base = trade.trade_update();
                    let dir = if base.side == Side::Buy { 1.0 } else { -1.0 };
                    kinds.push(("trade", dir * base.size, base.price));
                }
                other => panic!("unexpected update variant: {other:?}"),
            }
        }
    }

    assert_eq!(
        kinds,
        vec![
            ("snap", 149.95, 150.0),
            ("trade", 1.5, 150.0),
            ("snap", 149.96, 150.01),
            ("trade", -2.0, 149.9),
            ("snap", 149.9, 150.0),
            ("trade", 1.0, 150.0),
            ("snap", 149.9, 150.0),
        ]
    );

    let _ = fs::remove_dir_all(&history_dir);
    let _ = fs::remove_dir_all(&md_root);
}

const SOL: u32 = 42;
const BTC: u32 = 43;
/// A market no test requests, whose trades only place slots in time.
const OTHER: u32 = 44;
const SECOND: i64 = 1_000_000_000;
/// 2026-12-17 00:00:00 UTC.
const MIDNIGHT_S: i64 = 1_797_465_600;

/// A fill, or an end-of-slot book image, of `asset_id` in `slot`. The image's
/// best bid and ask are `price_ticks` and one tick more, at 0.001 a tick.
#[derive(Clone, Copy)]
struct SlotRow {
    asset_id: u32,
    slot: u64,
    timestamp_s: i64,
    price_ticks: u64,
}

fn row(asset_id: u32, slot: u64, timestamp_s: i64) -> SlotRow {
    SlotRow {
        asset_id,
        slot,
        timestamp_s,
        price_ticks: slot,
    }
}

fn column<T>(rows: &[SlotRow], f: impl Fn(&SlotRow) -> T) -> Vec<T> {
    rows.iter().map(f).collect()
}

fn ticks_as_price(ticks: u64) -> i128 {
    i128::from(ticks) * 1_000_000_000_000
}

fn trades_parquet(rows: &[SlotRow]) -> (Vec<u8>, String) {
    let zeros = vec![0u32; rows.len()];
    let ones = vec![1u64; rows.len()];
    let units = vec![1_000_000_000i128; rows.len()];
    write_parquet_bytes(
        TRADES_SCHEMA,
        &[
            u32s(&column(rows, |r| r.asset_id)),
            u64s(&column(rows, |r| r.slot)),
            u32s(&zeros),
            u32s(&zeros),
            u32s(&zeros),
            i64s(&column(rows, |r| r.timestamp_s)),
            strs(&vec!["MKT"; rows.len()]),
            strs(&vec!["buy"; rows.len()]),
            u64s(&ones),
            u64s(&ones),
            u64s(&column(rows, |r| r.price_ticks)),
            strs(&vec!["fifo"; rows.len()]),
            strs(&vec!["place_limit"; rows.len()]),
            bools(&vec![false; rows.len()]),
            u64s(&column(rows, |r| r.slot)),
            optional_u64s(&vec![None; rows.len()]),
            optional_u64s(&vec![None; rows.len()]),
            decimals(&column(rows, |r| ticks_as_price(r.price_ticks)), 16),
            decimals(&units, 16),
            decimals(&units, 9),
        ],
    )
}

fn books_parquet(rows: &[SlotRow]) -> (Vec<u8>, String) {
    let ones = vec![1u64; rows.len()];
    let units = vec![1_000_000_000i128; rows.len()];
    let side = |offset: u64| {
        let levels = column(rows, |r| {
            let ticks = r.price_ticks + offset;
            let unit = 1_000_000_000;
            [(ticks, ticks_as_price(ticks), 1, unit, 1, unit, 0, 0, 1)]
        });
        l2_side(&levels.iter().map(|l| l.as_slice()).collect::<Vec<_>>())
    };
    let mut leaves = vec![
        u32s(&column(rows, |r| r.asset_id)),
        strs(&vec!["MKT"; rows.len()]),
        u64s(&column(rows, |r| r.slot)),
        i64s(&column(rows, |r| r.timestamp_s)),
        u64s(&column(rows, |r| r.slot)),
        u64s(&ones),
        u64s(&ones),
        decimals(&units, 16),
        decimals(&units, 16),
        decimals(&units, 16),
        decimals(&units, 16),
    ];
    leaves.extend(side(0));
    leaves.extend(side(1));
    write_parquet_bytes(&l2_book_schema(), &leaves)
}

fn listing(asset_id: u32, symbol: &str, created_at_s: i64, closed_at_s: Option<i64>) -> Json {
    json!({
        "asset_id": asset_id,
        "symbol": symbol,
        "market_pubkey": format!("Market{asset_id}"),
        "status": if closed_at_s.is_some() { "tombstoned" } else { "active" },
        "quote_symbol": "USDC",
        "tick_size_quote_lots": 10_000,
        "base_lot_decimals": -1,
        "quote_lot_decimals": 6,
        "price_increment": "0.001",
        "size_increment": "10",
        "created_at_s": created_at_s,
        "closed_at_s": closed_at_s,
    })
}

fn write_file(root: &Path, rel: &str, bytes: &[u8]) {
    let path = root.join(rel);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

/// Writes a history covering every UTC day that has a trade or a book image.
fn write_history(root: &Path, listings: &[Json], trades: &[SlotRow], books: &[SlotRow]) {
    let index = json!({"schema_version": HISTORY_SCHEMA_VERSION, "markets": listings});
    write_file(root, "markets.json", index.to_string().as_bytes());
    let day_of = |r: &SlotRow| {
        DateTime::from_timestamp(r.timestamp_s, 0)
            .unwrap()
            .date_naive()
    };
    let days: BTreeSet<NaiveDate> = trades.iter().chain(books).map(day_of).collect();
    for day in days {
        let on_day = |rows: &[SlotRow]| -> Vec<SlotRow> {
            rows.iter().copied().filter(|r| day_of(r) == day).collect()
        };
        let day_trades = on_day(trades);
        let (bytes, sha256) = trades_parquet(&day_trades);
        let path = format!("trades/{day}.parquet");
        write_file(root, &path, &bytes);
        let manifest = json!({
            "schema_version": HISTORY_SCHEMA_VERSION,
            "date": day,
            "revision": 1,
            "files": [{
                "dataset": "trades",
                "schema_version": HISTORY_SCHEMA_VERSION,
                "schema_fingerprint": TRADES_SCHEMA_FINGERPRINT,
                "path": path,
                "rows": day_trades.len(),
                "bytes": bytes.len(),
                "sha256": sha256
            }]
        });
        let path = format!("manifests/daily/{day}.json");
        write_file(root, &path, manifest.to_string().as_bytes());

        let mut hours: BTreeMap<(u32, i64), Vec<SlotRow>> = BTreeMap::new();
        for book in on_day(books) {
            let hour = book.timestamp_s.rem_euclid(86_400) / 3_600;
            hours.entry((book.asset_id, hour)).or_default().push(book);
        }
        let files: Vec<Json> = hours
            .into_iter()
            .map(|((asset_id, hour), rows)| {
                let (bytes, sha256) = books_parquet(&rows);
                let path = format!("l2_book/{asset_id}/{day}-{hour:02}.parquet");
                write_file(root, &path, &bytes);
                json!({
                    "dataset": "l2_book",
                    "schema_fingerprint": L2_BOOK_SCHEMA_FINGERPRINT,
                    "hour": hour,
                    "asset_id": asset_id,
                    "path": path,
                    "rows": rows.len(),
                    "bytes": bytes.len(),
                    "sha256": sha256
                })
            })
            .collect();
        let manifest = json!({
            "schema_version": HISTORY_SCHEMA_VERSION,
            "date": day,
            "closing_snapshot_verified": true,
            "files": files
        });
        let path = format!("manifests/book/{day}.json");
        write_file(root, &path, manifest.to_string().as_bytes());
    }
}

/// A backfill of `markets` (symbol and pinned asset) over `[start_s, end_s)`.
fn window(
    history: &Path,
    output: &Path,
    markets: &[(&str, Option<u32>)],
    start_s: i64,
    end_s: i64,
) -> BackfillConfig {
    BackfillConfig {
        markets: markets
            .iter()
            .map(|&(symbol, asset_id)| MarketRequest {
                symbol: symbol.into(),
                asset_id,
            })
            .collect(),
        write_start_ns: start_s * SECOND,
        write_end_ns: end_s * SECOND,
        ..backfill_config(history, output)
    }
}

fn packets(output: &Path, instrument: &str, start_s: i64, end_s: i64) -> Vec<MarketDataPacket> {
    HistoricalMarketDataReader::new(Some(output.to_owned()))
        .unwrap()
        .load_packets(
            &InstrumentId::from(instrument),
            (start_s * SECOND) as u64,
            (end_s * SECOND) as u64,
        )
        .unwrap()
}

/// The best bid of a packet's last book, in ticks: the slot of its row,
/// unless the row set another price.
fn book_ticks(packet: &MarketDataPacket) -> Option<u64> {
    packet
        .updates()
        .iter()
        .rev()
        .find_map(|update| match &update.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(book)) => {
                Some((book.bids[0].price * 1_000.0).round() as u64)
            }
            _ => None,
        })
}

/// Every file under the archive's events directory with its contents, by name.
fn segment_files(output: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![output.join("phoenix/events")];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let name = path.file_name().unwrap().to_str().unwrap().to_owned();
                files.insert(name, fs::read(path).unwrap());
            }
        }
    }
    files
}

/// `<start>_<stop>.avro` for bounds in seconds after midnight.
fn segment_name(start_s: i64, stop_s: i64) -> String {
    format!(
        "{}_{}.avro",
        (MIDNIGHT_S + start_s) * SECOND,
        (MIDNIGHT_S + stop_s) * SECOND
    )
}

/// SOL is in every slot of a second and BTC only in the last. Timing slots
/// by the requested asset's own rows puts BTC's slot before SOL's earlier
/// ones, which shows a merged replay the future.
#[tokio::test]
async fn slots_keep_one_time_and_their_order_across_markets_and_runs() {
    let history = temp_dir("timeline");
    let t = MIDNIGHT_S + 100;
    // Slots 99 | 100 101 102 103 | 104, with 99 and 104 traded elsewhere.
    write_history(
        &history,
        &[
            listing(SOL, "SOL", MIDNIGHT_S - 86_400, None),
            listing(BTC, "BTC", MIDNIGHT_S - 86_400, None),
        ],
        &[
            row(OTHER, 99, t - 1),
            row(SOL, 101, t),
            row(OTHER, 104, t + 1),
        ],
        &[
            row(SOL, 100, t),
            row(SOL, 102, t),
            row(SOL, 103, t),
            row(BTC, 103, t),
            row(SOL, 104, t + 1),
            row(BTC, 104, t + 1),
        ],
    );
    let instruments = ["PHOENIX.SOLUSDCP", "PHOENIX.BTCUSDCP"];
    let together = temp_dir("timeline_together");
    let both = [("SOL", None), ("BTC", None)];
    run_backfill(&window(&history, &together, &both, t - 10, t + 10))
        .await
        .unwrap();
    // One market a run, each opening at a different time.
    let apart = temp_dir("timeline_apart");
    for (symbol, start_s) in [("SOL", t - 10), ("BTC", t - 5)] {
        run_backfill(&window(
            &history,
            &apart,
            &[(symbol, None)],
            start_s,
            t + 10,
        ))
        .await
        .unwrap();
    }

    for output in [&together, &apart] {
        let times = |instrument| -> Vec<(u64, i64)> {
            packets(output, instrument, t - 10, t + 10)
                .iter()
                .map(|p| (book_ticks(p).unwrap(), p.timestamp() as i64 - t * SECOND))
                .collect()
        };
        // Slot 101 only traded, so its packet carries slot 100's book.
        assert_eq!(
            times(instruments[0]),
            [
                (100, 200_000_000),
                (100, 400_000_000),
                (102, 600_000_000),
                (103, 800_000_000),
                (104, SECOND + 500_000_300),
            ]
        );
        assert_eq!(
            times(instruments[1]),
            [(103, 800_000_000), (104, SECOND + 500_000_300)]
        );

        let merged: Vec<u64> = HistoricalReplayRun::from_paths(
            Some(output.clone()),
            instruments.map(InstrumentId::from),
            ((t - 10) * SECOND) as u64,
            ((t + 10) * SECOND) as u64,
        )
        .unwrap()
        .load_packets()
        .unwrap()
        .iter()
        .map(|p| book_ticks(p).unwrap())
        .collect();
        assert_eq!(merged.len(), 7);
        assert!(merged.is_sorted(), "went back a slot: {merged:?}");
    }
    for dir in [history, together, apart] {
        fs::remove_dir_all(dir).unwrap();
    }
}

/// The last image is at 23:59 and the next at 00:10, so a run that reads
/// only its own day opens with no book.
#[tokio::test]
async fn a_window_after_midnight_opens_on_the_previous_days_book() {
    let history = temp_dir("midnight");
    let listings = [listing(SOL, "SOL", MIDNIGHT_S - 86_400 * 3, None)];
    let trades = [
        row(OTHER, 90, MIDNIGHT_S - 100),
        row(OTHER, 110, MIDNIGHT_S - 1),
        row(OTHER, 120, MIDNIGHT_S + 1),
        row(OTHER, 900, MIDNIGHT_S + 700),
    ];
    let books = [
        row(SOL, 95, MIDNIGHT_S - 90),
        row(SOL, 100, MIDNIGHT_S - 45),
        row(SOL, 800, MIDNIGHT_S + 600),
    ];
    write_history(&history, &listings, &trades, &books);
    let sol = [("SOL", None)];
    let (alone, spanning) = (temp_dir("midnight_alone"), temp_dir("midnight_spanning"));
    let end_s = MIDNIGHT_S + 300;
    let summary = run_backfill(&window(&history, &alone, &sol, MIDNIGHT_S, end_s))
        .await
        .unwrap();
    assert!(summary.missing_opening_books.is_empty());
    run_backfill(&window(&history, &spanning, &sol, MIDNIGHT_S - 60, end_s))
        .await
        .unwrap();

    let opening = packets(&alone, "PHOENIX.SOLUSDCP", MIDNIGHT_S, end_s);
    let images: Vec<_> = opening
        .iter()
        .map(|p| (p.timestamp() as i64 / SECOND - MIDNIGHT_S, book_ticks(p)))
        .collect();
    assert_eq!(
        images,
        [0, 60, 120, 180, 240].map(|second| (second, Some(100)))
    );
    assert_eq!(
        opening,
        packets(&spanning, "PHOENIX.SOLUSDCP", MIDNIGHT_S, end_s)
    );
    // A partial hour already supplies the seed. Yesterday is irrelevant.
    fs::write(history.join("manifests/book/2026-12-16.json"), b"invalid").unwrap();
    let today = temp_dir("partial_hour");
    run_backfill(&window(
        &history,
        &today,
        &sol,
        MIDNIGHT_S + 650,
        MIDNIGHT_S + 700,
    ))
    .await
    .unwrap();
    assert_eq!(
        book_ticks(
            &packets(
                &today,
                "PHOENIX.SOLUSDCP",
                MIDNIGHT_S + 650,
                MIDNIGHT_S + 700
            )[0]
        ),
        Some(800)
    );
    fs::remove_dir_all(today).unwrap();
    fs::remove_dir_all(&history).unwrap();

    // With no earlier image to open on, the run says so.
    let history = temp_dir("midnight_unseeded");
    write_history(&history, &listings, &trades, &books[2..]);
    let output = temp_dir("midnight_missing");
    let summary = run_backfill(&window(&history, &output, &sol, MIDNIGHT_S, end_s))
        .await
        .unwrap();
    assert_eq!(summary.missing_opening_books, ["PHOENIX.SOLUSDCP"]);
    assert_eq!(summary.snapshots_written, 0);
    for dir in [history, output, alone, spanning] {
        fs::remove_dir_all(dir).unwrap();
    }
}

/// SOL closes 200 s into the window with a book still standing, and asset 43
/// takes the symbol over later. Carrying the book on would trade a dead
/// market, and here write into the successor's time.
#[tokio::test]
async fn a_closed_listing_stops_at_its_close_and_never_enters_its_successor() {
    let history = temp_dir("closure");
    let (closed_s, relisted_s) = (MIDNIGHT_S + 200, MIDNIGHT_S + 400);
    let (start_s, end_s) = (MIDNIGHT_S, MIDNIGHT_S + 1_200);
    let mut first = listing(SOL, "SOL", MIDNIGHT_S - 86_400, Some(closed_s));
    first["base_lot_decimals"] = json!(2);
    first["tick_size_quote_lots"] = json!(10);
    first["size_increment"] = json!("0.01");
    write_history(
        &history,
        &[first, listing(BTC, "SOL", relisted_s, None)],
        &[row(OTHER, 90, start_s + 1), row(OTHER, 2_000, end_s - 1)],
        &[
            row(SOL, 100, start_s + 30),
            row(BTC, 1_100, relisted_s + 10),
        ],
    );

    // The window ends before the relisting, so the symbol alone resolves.
    let unpinned = temp_dir("closure_unpinned");
    let sol = [("SOL", None)];
    run_backfill(&window(&history, &unpinned, &sol, start_s, relisted_s))
        .await
        .unwrap();
    // The close is a whole second, whose slots still belong to the listing.
    let first_life = segment_name(0, 201);
    let files = segment_files(&unpinned);
    assert_eq!(files.keys().collect::<Vec<_>>(), [&first_life]);
    let times: Vec<_> = packets(&unpinned, "PHOENIX.SOLUSDCP", start_s, relisted_s)
        .iter()
        .map(|p| p.timestamp() as i64 / SECOND - MIDNIGHT_S)
        .collect();
    assert_eq!(times, [30, 60, 120, 180]);

    // Pinned over a window both listings are in, each keeps to its own life.
    let pinned = temp_dir("closure_pinned");
    for asset_id in [SOL, BTC] {
        let market = [("SOL", Some(asset_id))];
        run_backfill(&window(&history, &pinned, &market, start_s, end_s))
            .await
            .unwrap();
    }
    assert_eq!(
        segment_files(&pinned).into_keys().collect::<Vec<_>>(),
        [first_life, segment_name(400, 900), segment_name(900, 1_200)]
    );
    let books: Vec<_> = packets(&pinned, "PHOENIX.SOLUSDCP", start_s, end_s)
        .iter()
        .map(|p| (p.timestamp() as i64 / SECOND - MIDNIGHT_S, book_ticks(p)))
        .collect();
    assert!(
        books.iter().all(|&(second, ticks)| {
            (second < 201 && ticks == Some(100)) || (second >= 410 && ticks == Some(1_100))
        }),
        "{books:?}"
    );
    assert!(books.iter().any(|&(second, _)| second >= 410));
    let successor = packets(&pinned, "PHOENIX.SOLUSDCP", relisted_s, end_s);
    assert_eq!(book_ticks(&successor[0]), Some(1_100));
    let sizes = |start: i64, end: i64| {
        monte_market_data::replay::recorded_phoenix_size_rules(
            &pinned,
            "PHOENIX.SOLUSDCP",
            (start * SECOND) as u64,
            (end * SECOND) as u64,
        )
    };
    assert_eq!(
        sizes(start_s, relisted_s).unwrap().unwrap().size_units,
        Some(100.0)
    );
    assert_eq!(
        sizes(relisted_s, end_s).unwrap().unwrap().size_units,
        Some(0.1)
    );
    assert!(sizes(start_s, end_s).is_err());
    for dir in [history, unpinned, pinned] {
        fs::remove_dir_all(dir).unwrap();
    }
}

/// History for SOL over the first two hours of a day, mostly quiet.
fn write_two_hours(history: &Path) {
    write_history(
        history,
        &[listing(SOL, "SOL", MIDNIGHT_S - 86_400, None)],
        &[
            row(OTHER, 90, MIDNIGHT_S + 1),
            row(SOL, 200, MIDNIGHT_S + 1_000),
            row(SOL, 9_500, MIDNIGHT_S + 3_900),
            row(OTHER, 20_000, MIDNIGHT_S + 7_199),
        ],
        &[
            row(SOL, 100, MIDNIGHT_S + 10),
            row(SOL, 150, MIDNIGHT_S + 950),
            row(SOL, 9_100, MIDNIGHT_S + 3_610),
        ],
    );
}

/// Rewriting a finished window used to fail on its own segment names.
#[tokio::test]
async fn retrying_a_completed_backfill_changes_nothing() {
    let (history, output) = (temp_dir("retry_done"), temp_dir("retry_done_output"));
    write_two_hours(&history);
    let sol = [("SOL", None)];
    let config = window(&history, &output, &sol, MIDNIGHT_S, MIDNIGHT_S + 1_200);
    assert!(run_backfill(&config).await.unwrap().snapshots_written > 0);
    let files = segment_files(&output);
    assert_eq!(
        files.keys().cloned().collect::<Vec<_>>(),
        [segment_name(0, 900), segment_name(900, 1_200)]
    );
    assert_eq!(
        run_backfill(&config).await.unwrap(),
        BackfillSummary::default()
    );
    assert!(segment_files(&output) == files, "a retry rewrote segments");

    // A longer window keeps what is there and goes on from its end.
    let longer = window(&history, &output, &sol, MIDNIGHT_S, MIDNIGHT_S + 1_800);
    run_backfill(&longer).await.unwrap();
    let extended = segment_files(&output);
    assert_eq!(
        extended.keys().cloned().collect::<Vec<_>>(),
        [
            segment_name(0, 900),
            segment_name(900, 1_200),
            segment_name(1_200, 1_800)
        ]
    );
    assert!(files.iter().all(|(name, bytes)| extended[name] == *bytes));

    // One that would have to write around a segment is refused untouched.
    let around = window(&history, &output, &sol, MIDNIGHT_S - 60, MIDNIGHT_S + 1_800);
    let error = run_backfill(&around).await.unwrap_err().to_string();
    assert!(error.contains("already covers part"), "{error}");
    assert!(segment_files(&output) == extended);
    for dir in [history, output] {
        fs::remove_dir_all(dir).unwrap();
    }
}

/// A run that dies in its second hour leaves finished segments and an open
/// one. Recovering the open one under a short name used to leave the retry
/// a second segment over the same time.
#[tokio::test]
async fn retrying_an_interrupted_backfill_rebuilds_only_its_unfinished_segment() {
    let history = temp_dir("retry_cut");
    write_two_hours(&history);
    let sol = [("SOL", None)];
    let (start_s, end_s) = (MIDNIGHT_S, MIDNIGHT_S + 5_400);
    let clean = temp_dir("retry_cut_clean");
    run_backfill(&window(&history, &clean, &sol, start_s, end_s))
        .await
        .unwrap();
    let clean_names: Vec<String> = segment_files(&clean).into_keys().collect();
    assert_eq!(clean_names.len(), 6);

    let second_hour = history.join(format!("l2_book/{SOL}/2026-12-17-01.parquet"));
    let bytes = fs::read(&second_hour).unwrap();
    for recovered_by_recorder in [false, true] {
        let output = temp_dir("retry_cut_output");
        let config = window(&history, &output, &sol, start_s, end_s);
        fs::write(&second_hour, b"cut").unwrap();
        run_backfill(&config).await.unwrap_err();
        fs::write(&second_hour, &bytes).unwrap();

        let left = segment_files(&output);
        let (open, finished): (Vec<_>, Vec<_>) =
            left.into_iter().partition(|(name, _)| !name.contains('_'));
        assert_eq!((open.len(), finished.len()), (1, 1), "one open segment");
        if recovered_by_recorder {
            // A recorder starting on the archive names a leftover segment
            // for its last row.
            let day = output.join("phoenix/events/SOLUSDCP/2026/12/17");
            fs::rename(day.join(&open[0].0), day.join(segment_name(900, 1_000))).unwrap();
        }

        run_backfill(&config).await.unwrap();
        let rebuilt = segment_files(&output);
        assert_eq!(rebuilt.keys().cloned().collect::<Vec<_>>(), clean_names);
        for (name, bytes) in &finished {
            assert!(rebuilt[name] == *bytes, "{name} was finished already");
        }
        assert_eq!(
            packets(&output, "PHOENIX.SOLUSDCP", start_s, end_s),
            packets(&clean, "PHOENIX.SOLUSDCP", start_s, end_s)
        );
        fs::remove_dir_all(output).unwrap();
    }
    for dir in [history, clean] {
        fs::remove_dir_all(dir).unwrap();
    }
}
