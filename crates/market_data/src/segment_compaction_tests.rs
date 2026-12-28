use super::*;
use crate::avro_files::AVRO_BLOCK_SIZE;
use apache_avro::types::Value;
use apache_avro::{Codec, Schema, Writer, ZstandardSettings, to_avro_datum};

const SCHEMA: &str = r#"{"type":"record","name":"Row","fields":[
    {"name":"receivedTimestampNs","type":"long"},
    {"name":"price","type":"double"},
    {"name":"side","type":"string"}
]}"#;

fn temp_root(name: &str) -> PathBuf {
    let root =
        std::env::temp_dir().join(format!("segment_compaction_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    root
}

fn row(n: i64) -> Value {
    Value::Record(vec![
        ("receivedTimestampNs".into(), Value::Long(1_000 + n)),
        // NaN must survive the row comparison.
        (
            "price".into(),
            Value::Double(if n == 3 { f64::NAN } else { 100.0 + n as f64 }),
        ),
        (
            "side".into(),
            Value::String(["buy", "sell"][n as usize % 2].into()),
        ),
    ])
}

/// A segment as a recorder writes it: fast level, with header metadata.
fn write_segment(path: &Path, rows: i64) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Schema::parse_str(SCHEMA).unwrap();
    let mut writer = Writer::builder()
        .schema(&schema)
        .writer(File::create(path).unwrap())
        .codec(Codec::Zstandard(ZstandardSettings::new(1)))
        .block_size(AVRO_BLOCK_SIZE)
        .build();
    writer
        .add_user_metadata("instrument".into(), "BINANCE.BTCUSDTP")
        .unwrap();
    for n in 0..rows {
        writer.append(row(n)).unwrap();
    }
    writer.into_inner().unwrap().sync_all().unwrap();
}

fn open(path: &Path) -> Reader<'static, std::io::BufReader<File>> {
    Reader::new(std::io::BufReader::new(File::open(path).unwrap())).unwrap()
}

fn rows(path: &Path) -> Vec<Vec<u8>> {
    let reader = open(path);
    let schema = reader.writer_schema().clone();
    reader
        .map(|row| to_avro_datum(&schema, row.unwrap()).unwrap())
        .collect()
}

fn metadata(path: &Path, key: &str) -> Option<String> {
    let reader = open(path);
    let value = reader.user_metadata().get(key)?;
    Some(String::from_utf8(value.clone()).unwrap())
}

/// The codec named in the file's header, which `Reader` does not expose.
fn codec(path: &Path) -> &'static str {
    let bytes = fs::read(path).unwrap();
    let header = String::from_utf8_lossy(&bytes[..bytes.len().min(4096)]).into_owned();
    ["zstandard", "deflate", "null"]
        .into_iter()
        .find(|codec| header.contains(codec))
        .unwrap()
}

/// Compacting keeps every row and every header key, and records its level.
#[test]
fn compacting_keeps_rows_and_metadata_and_records_the_level() {
    let root = temp_root("keeps");
    let path = root.join("seg.avro");
    write_segment(&path, 2_000);
    let before = rows(&path);

    let result = compact_segment(&path, 19).unwrap();
    assert!(matches!(result, Compaction::Rewritten { .. }), "{result:?}");
    assert_eq!(rows(&path), before);
    assert_eq!(
        metadata(&path, "instrument").as_deref(),
        Some("BINANCE.BTCUSDTP")
    );
    assert_eq!(metadata(&path, ARCHIVE_LEVEL_KEY).as_deref(), Some("19"));
    assert_eq!(codec(&path), "zstandard");
    assert!(!path.with_extension("avro.compacting").exists());

    // A segment already at the level is left alone.
    assert_eq!(compact_segment(&path, 19).unwrap(), Compaction::Unchanged);
    // Another level rewrites it, keeping one level key.
    assert!(matches!(
        compact_segment(&path, 3).unwrap(),
        Compaction::Rewritten { .. }
    ));
    assert_eq!(metadata(&path, ARCHIVE_LEVEL_KEY).as_deref(), Some("3"));
    assert_eq!(rows(&path), before);
    let _ = fs::remove_dir_all(&root);
}

fn event(spool: &Path, name: &str, local_path: &str) -> PathBuf {
    fs::create_dir_all(spool).unwrap();
    let path = spool.join(name);
    fs::write(
        &path,
        format!(
            "{{\"schema_version\":1,\"local_path\":\"{local_path}\",\
             \"segment_start_ns\":1,\"segment_end_ns\":2,\"created_at\":\"x\"}}\n"
        ),
    )
    .unwrap();
    path
}

fn config(root: &Path) -> CompactorConfig {
    CompactorConfig {
        input_spool: root.join("compaction-spool"),
        output_spool: root.join("segment-spool"),
        market_data_root: root.join("market_data"),
        level: 19,
        workers: 2,
    }
}

/// Each queued segment is compacted, then its event is forwarded unchanged
/// and removed from the compaction spool.
#[test]
fn queued_segments_are_compacted_then_forwarded_unchanged() {
    let root = temp_root("forward");
    let config = config(&root);
    let relative = "binance/BTCUSDTP/seg.avro";
    let absolute = root.join("abs/seg.avro");
    write_segment(&config.market_data_root.join(relative), 100);
    write_segment(&absolute, 100);
    let first = event(&config.input_spool, "segment-1-2-9-1.json", relative);
    let second = event(
        &config.input_spool,
        "segment-1-2-9-2.json",
        absolute.to_str().unwrap(),
    );
    let first_bytes = fs::read(&first).unwrap();
    // An event still being written is not taken.
    fs::write(config.input_spool.join(".segment-1-2-9-3.json.tmp"), b"{").unwrap();

    assert_eq!(compact_queued(&config).unwrap(), 2);
    for segment in [config.market_data_root.join(relative), absolute] {
        assert_eq!(metadata(&segment, ARCHIVE_LEVEL_KEY).as_deref(), Some("19"));
    }
    assert!(!first.exists() && !second.exists());
    assert_eq!(
        fs::read(config.output_spool.join("segment-1-2-9-1.json")).unwrap(),
        first_bytes
    );
    assert!(config.output_spool.join("segment-1-2-9-2.json").exists());
    assert!(
        config
            .input_spool
            .join(".segment-1-2-9-3.json.tmp")
            .exists()
    );
    let _ = fs::remove_dir_all(&root);
}

/// A segment that cannot be compacted for a reason that may pass stays queued
/// and does not hold up others; one that is gone is forwarded for ingestion
/// to report.
#[test]
fn a_failing_segment_stays_queued_and_a_missing_one_is_forwarded() {
    let root = temp_root("bad");
    let config = config(&root);
    // Reading a directory fails without saying anything about its bytes.
    let failing = config.market_data_root.join("failing.avro");
    fs::create_dir_all(&failing).unwrap();
    write_segment(&config.market_data_root.join("good.avro"), 10);
    let bad = event(&config.input_spool, "segment-1-2-9-1.json", "failing.avro");
    event(&config.input_spool, "segment-1-2-9-2.json", "good.avro");
    event(&config.input_spool, "segment-1-2-9-3.json", "gone.avro");

    assert_eq!(compact_queued(&config).unwrap(), 2);
    assert!(bad.exists() && failing.exists());
    assert!(!config.output_spool.join("segment-1-2-9-1.json").exists());
    assert!(config.output_spool.join("segment-1-2-9-2.json").exists());
    assert!(config.output_spool.join("segment-1-2-9-3.json").exists());
    let _ = fs::remove_dir_all(&root);
}

/// Damage the last block of a segment with several, and return its rows
/// before the damage and its damaged bytes.
fn damage_last_block(path: &Path) -> (Vec<Vec<u8>>, Vec<u8>) {
    let mut bytes = fs::read(path).unwrap();
    let container = Container::parse(&bytes).unwrap();
    let (last, whole) = container.blocks.split_last().unwrap();
    let kept: i64 = whole.iter().map(|block| block.rows).sum();
    assert!(kept > 0 && last.rows > 0);
    let mut before = rows(path);
    before.truncate(kept as usize);
    let end = bytes.len();
    bytes[end - 1] ^= 0xff;
    fs::write(path, &bytes).unwrap();
    (before, bytes)
}

/// The rows before the damage become a segment named for the last of them,
/// the event names that segment, and the damaged file is kept.
#[test]
fn a_corrupt_segment_is_set_aside_and_its_readable_rows_forwarded() {
    let root = temp_root("salvage");
    let config = config(&root);
    let damaged = config.market_data_root.join("okx/BTC/1_999999999.avro");
    write_segment(&damaged, 200_000);
    let (before, bytes) = damage_last_block(&damaged);
    let name = "segment-1-2-9-1.json";
    let queued = event(&config.input_spool, name, "okx/BTC/1_999999999.avro");
    let queued_bytes = fs::read(&queued).unwrap();
    // Rows are stamped 1_000 onwards.
    let end_ns = 1_000 + before.len() as i64 - 1;
    let relative = format!("okx/BTC/1_{end_ns}.avro");
    let salvaged = config.market_data_root.join(&relative);
    let corrupt = damaged.with_extension("avro.corrupt");

    // The second pass stands for one interrupted before it removed the event.
    for _ in 0..2 {
        assert_eq!(compact_queued(&config).unwrap(), 1);
        assert!(!queued.exists() && !damaged.exists());
        assert_eq!(fs::read(&corrupt).unwrap(), bytes);
        assert_eq!(rows(&salvaged), before);
        assert_eq!(
            metadata(&salvaged, "instrument").as_deref(),
            Some("BINANCE.BTCUSDTP")
        );
        assert_eq!(
            metadata(&salvaged, ARCHIVE_LEVEL_KEY).as_deref(),
            Some("19")
        );
        let forwarded: serde_json::Value =
            serde_json::from_slice(&fs::read(config.output_spool.join(name)).unwrap()).unwrap();
        assert_eq!(forwarded["local_path"], relative);
        assert_eq!(forwarded["segment_start_ns"], 1);
        assert_eq!(forwarded["segment_end_ns"], end_ns);
        assert_eq!(forwarded["created_at"], "x");
        fs::write(&queued, &queued_bytes).unwrap();
    }
    let _ = fs::remove_dir_all(&root);
}

/// A corrupt segment with no readable row leaves the queue with nothing to
/// register, and is kept.
#[test]
fn a_corrupt_segment_with_no_readable_rows_is_only_set_aside() {
    let root = temp_root("unreadable");
    let config = config(&root);
    let damaged = config.market_data_root.join("1_2.avro");
    fs::create_dir_all(&config.market_data_root).unwrap();
    fs::write(&damaged, b"not avro").unwrap();
    let queued = event(&config.input_spool, "segment-1-2-9-1.json", "1_2.avro");

    assert_eq!(compact_queued(&config).unwrap(), 1);
    assert!(!queued.exists() && !damaged.exists());
    let corrupt = damaged.with_extension("avro.corrupt");
    assert_eq!(fs::read(&corrupt).unwrap(), b"not avro");
    assert!(!config.output_spool.join("segment-1-2-9-1.json").exists());
    let _ = fs::remove_dir_all(&root);
}

/// A damaged segment from an on-chain venue, or from outside the market data
/// root, keeps its name and bytes, and its event stays queued.
#[test]
fn a_corrupt_segment_not_known_to_be_offchain_is_left_in_place() {
    let root = temp_root("onchain");
    let config = config(&root);
    let segments = [
        config
            .market_data_root
            .join("kuru2/incremental/MONUSDC/1_999999999.avro"),
        root.join("elsewhere/okx/BTC/1_999999999.avro"),
    ];
    for (n, damaged) in segments.iter().enumerate() {
        write_segment(damaged, 200_000);
        let (_, bytes) = damage_last_block(damaged);
        let name = format!("segment-1-2-9-{n}.json");
        let queued = event(&config.input_spool, &name, damaged.to_str().unwrap());

        assert_eq!(compact_queued(&config).unwrap(), 0);
        assert!(queued.exists());
        assert_eq!(fs::read(damaged).unwrap(), bytes);
        assert_eq!(
            fs::read_dir(damaged.parent().unwrap()).unwrap().count(),
            1,
            "nothing was written beside the damaged segment"
        );
        assert!(!config.output_spool.join(&name).exists());
    }
    let _ = fs::remove_dir_all(&root);
}

/// Every on-chain venue's archive directory is recognized, and an off-chain
/// venue with a similar name is not mistaken for one.
#[test]
fn onchain_archive_directories_are_recognized() {
    let root = Path::new("/data/market_data");
    let offchain = |directory: &str| {
        is_offchain_segment(
            root,
            &root.join(directory).join("events/X/2026/12/27/1_2.avro"),
        )
    };
    for directory in [
        "afperps",
        "kuru2",
        "pendle",
        "crystal",
        "kuru",
        "slipstream",
        "univ3",
        "univ4",
    ] {
        assert!(!offchain(directory), "{directory}");
    }
    for directory in ["binance", "okx", "pendlelob", "phoenix", "pyth", "tardis"] {
        assert!(offchain(directory), "{directory}");
    }
}

/// Rows that do not decode are damage even when every block is framed and
/// decompresses cleanly.
#[test]
fn a_segment_whose_rows_do_not_decode_is_corrupt() {
    let root = temp_root("undecodable");
    let config = config(&root);
    let damaged = config.market_data_root.join("okx/BTC/1_999999999.avro");
    write_segment(&damaged, 10);
    let mut bytes = fs::read(&damaged).unwrap();
    let sync = Container::parse(&bytes).unwrap().sync;
    // A block claiming one row, whose bytes end inside it.
    let block = zstd::bulk::compress(&[0x02], 1).unwrap();
    write_long(&mut bytes, 1);
    write_bytes(&mut bytes, &block);
    bytes.extend_from_slice(&sync);
    fs::write(&damaged, &bytes).unwrap();
    let relative = "okx/BTC/1_999999999.avro";
    event(&config.input_spool, "segment-1-2-9-1.json", relative);

    assert_eq!(compact_queued(&config).unwrap(), 1);
    let corrupt = damaged.with_extension("avro.corrupt");
    assert_eq!(fs::read(&corrupt).unwrap(), bytes);
    // Rows are stamped 1_000 onwards.
    assert_eq!(rows(&damaged.with_file_name("1_1009.avro")).len(), 10);
    let _ = fs::remove_dir_all(&root);
}

/// Failing to read a segment set aside says nothing about its rows, so its
/// event stays queued rather than being dropped as holding none.
#[test]
fn a_read_failure_while_salvaging_stays_queued() {
    let root = temp_root("salvage-read");
    let config = config(&root);
    // Reading a directory opens it, then fails.
    let corrupt = config.market_data_root.join("okx/BTC/1_2.avro.corrupt");
    fs::create_dir_all(&corrupt).unwrap();
    let queued = event(
        &config.input_spool,
        "segment-1-2-9-1.json",
        "okx/BTC/1_2.avro",
    );

    assert_eq!(compact_queued(&config).unwrap(), 0);
    assert!(queued.exists() && corrupt.exists());
    assert!(!config.output_spool.join("segment-1-2-9-1.json").exists());
    let _ = fs::remove_dir_all(&root);
}

/// Salvaging never overwrites another segment or an earlier damaged file.
#[test]
fn setting_a_corrupt_segment_aside_overwrites_nothing() {
    let root = temp_root("collision");
    let config = config(&root);
    let damaged = config.market_data_root.join("1_999999999.avro");
    write_segment(&damaged, 200_000);
    let (before, bytes) = damage_last_block(&damaged);
    let queued = event(
        &config.input_spool,
        "segment-1-2-9-1.json",
        "1_999999999.avro",
    );
    let corrupt = damaged.with_extension("avro.corrupt");
    fs::write(&corrupt, b"earlier").unwrap();
    assert_eq!(compact_queued(&config).unwrap(), 0);
    assert_eq!(fs::read(&corrupt).unwrap(), b"earlier");
    assert_eq!(fs::read(&damaged).unwrap(), bytes);

    fs::remove_file(&corrupt).unwrap();
    let end_ns = 1_000 + before.len() as i64 - 1;
    let other = config.market_data_root.join(format!("1_{end_ns}.avro"));
    write_segment(&other, 5);
    let other_bytes = fs::read(&other).unwrap();
    assert_eq!(compact_queued(&config).unwrap(), 0);
    assert!(queued.exists());
    assert_eq!(fs::read(&other).unwrap(), other_bytes);
    assert_eq!(fs::read(&corrupt).unwrap(), bytes);
    let _ = fs::remove_dir_all(&root);
}

/// A file that is not whole Avro is refused and left as it was.
#[test]
fn a_truncated_segment_is_refused_and_left_alone() {
    let root = temp_root("truncated");
    let path = root.join("seg.avro");
    write_segment(&path, 50_000);
    let mut bytes = fs::read(&path).unwrap();
    bytes.truncate(bytes.len() - 40);
    fs::write(&path, &bytes).unwrap();
    let error = compact_segment(&path, 19).unwrap_err();
    assert!(format!("{error:#}").contains("truncated"), "{error:#}");
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert!(!path.with_extension("avro.compacting").exists());
    let _ = fs::remove_dir_all(&root);
}

/// Avro longs round-trip, including the extremes and negative values.
#[test]
fn avro_longs_round_trip() {
    for value in [0, 1, -1, 63, 64, -65, 1 << 40, i64::MAX, i64::MIN] {
        let mut encoded = Vec::new();
        write_long(&mut encoded, value);
        let mut input = encoded.as_slice();
        assert_eq!(read_long(&mut input).unwrap(), value);
        assert!(input.is_empty());
    }
}

/// Time compacting a real segment named by `SEGMENT`: first to level 3, as a
/// recorder would write it, then to 19. Run with `SEGMENT=<file> cargo test
/// -p monte-market-data --release compaction_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn compaction_cost() {
    let source = PathBuf::from(std::env::var("SEGMENT").expect("SEGMENT names a segment"));
    let root = temp_root("cost");
    let path = root.join("segment.avro");
    fs::copy(&source, &path).unwrap();
    for level in [3, 9, 19] {
        let started = std::time::Instant::now();
        let result = compact_segment(&path, level).unwrap();
        eprintln!(
            "to zstd {level}: {result:?} in {:.2}s",
            started.elapsed().as_secs_f64()
        );
    }
    let _ = fs::remove_dir_all(&root);
}

fn cpu_seconds() -> f64 {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1e6;
    seconds(usage.ru_utime) + seconds(usage.ru_stime)
}

/// Drain a recorded window of segments under `WINDOW_DIR`, rewritten first
/// to level 3 as recorders will write them, at `ARCHIVE_ZSTD_LEVEL` (default
/// 19) with `COMPACTION_WORKERS` workers (default 2). Run with `WINDOW_DIR=<dir> cargo
/// test -p monte-market-data --release compaction_throughput -- --ignored
/// --nocapture`.
#[test]
#[ignore]
fn compaction_throughput() {
    let source = PathBuf::from(std::env::var("WINDOW_DIR").expect("WINDOW_DIR names a directory"));
    let workers = std::env::var("COMPACTION_WORKERS")
        .map(|value| value.parse().unwrap())
        .unwrap_or(2);
    let level = std::env::var("ARCHIVE_ZSTD_LEVEL")
        .map(|value| value.parse().unwrap())
        .unwrap_or(19);
    let root = temp_root("throughput");
    let config = CompactorConfig {
        input_spool: root.join("compaction-spool"),
        output_spool: root.join("segment-spool"),
        market_data_root: root.join("market_data"),
        level,
        workers,
    };
    let mut segments = Vec::new();
    let mut dirs = vec![source.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|ext| ext == "avro") {
                segments.push(path);
            }
        }
    }
    let at_level_3 = std::thread::scope(|scope| {
        let chunks: Vec<_> = segments.chunks(segments.len().div_ceil(4)).collect();
        let handles: Vec<_> = chunks
            .into_iter()
            .map(|chunk| {
                let config = &config;
                let source = &source;
                scope.spawn(move || {
                    let mut bytes = 0;
                    for path in chunk {
                        let relative = path.strip_prefix(source).unwrap();
                        let copy = config.market_data_root.join(relative);
                        fs::create_dir_all(copy.parent().unwrap()).unwrap();
                        fs::copy(path, &copy).unwrap();
                        compact_segment(&copy, 3).unwrap();
                        bytes += fs::metadata(&copy).unwrap().len();
                    }
                    bytes
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .sum::<u64>()
    });
    for (index, path) in segments.iter().enumerate() {
        let relative = path.strip_prefix(&source).unwrap();
        event(
            &config.input_spool,
            &format!("segment-1-2-9-{index:04}.json"),
            relative.to_str().unwrap(),
        );
    }
    let cpu_before = cpu_seconds();
    let started = std::time::Instant::now();
    assert_eq!(compact_queued(&config).unwrap(), segments.len());
    let wall = started.elapsed().as_secs_f64();
    let cpu = cpu_seconds() - cpu_before;
    let at_level_19: u64 = segments
        .iter()
        .map(|path| {
            let copy = config
                .market_data_root
                .join(path.strip_prefix(&source).unwrap());
            fs::metadata(copy).unwrap().len()
        })
        .sum();
    eprintln!(
        "{} segments, {:.0} MB at zstd 3 -> {:.0} MB at zstd {level}: {wall:.0}s wall, \
         {cpu:.0}s CPU, {workers} workers",
        segments.len(),
        at_level_3 as f64 / 1e6,
        at_level_19 as f64 / 1e6,
    );
    let _ = fs::remove_dir_all(&root);
}
