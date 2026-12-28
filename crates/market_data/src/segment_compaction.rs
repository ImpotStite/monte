//! Compressing finalized segments to the archive level, off the recorders.
//!
//! Recorders write at a fast zstd level and announce each finalized segment to
//! the compaction spool. The compactor rewrites the segment at the archive
//! level (9 by default), then forwards its event, unchanged, to the
//! segment spool that ingestion registers from. So the expensive compression
//! runs in one low-priority process instead of in every recorder at once at
//! each segment boundary, and what is registered, hashed, and uploaded is the
//! final file.
//!
//! - **A rewrite keeps every row byte for byte.** Only each block's
//!   compression changes; the header keeps its schema and metadata, and the
//!   new file replaces the old by rename only once it reads back.
//! - **It records its level** in the header (`archive_zstd_level`), so a
//!   segment already at that level is forwarded without being rewritten: a
//!   restart between the rename and the forward costs nothing.
//! - **An event is forwarded before it is removed**, so a crash between the
//!   two forwards it again, and ingestion's upsert takes the repeat.
//! - **A segment that is gone** is forwarded as it is: ingestion already
//!   keeps a missing segment's event aside for an operator.
//! - **A damaged segment is set aside**, renamed to `<name>.avro.corrupt`,
//!   which nothing reads as a segment. A segment is final before it
//!   is announced, so reading it again cannot help. The rows before the damage
//!   become a segment named for the last of them, so the gap shows in its
//!   name, and the event is forwarded naming that segment. Other failures,
//!   such as a full disk, leave the event queued to try again.
//! - **A damaged on-chain segment is left in place**, its event queued. Its
//!   recorder refuses to resume from a segment that ends partway through a
//!   window, and replay does not notice a missing one, so it would build a
//!   wrong book where the damaged file makes it fail.
use crate::avro_files::salvage_readable_rows;
use anyhow::{Context, Result, bail, ensure};
use apache_avro::{Codec, Reader, ZstandardSettings};
use monte_core::InstrumentId;
use monte_feed::SourceExchange;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Header key recording the zstd level a segment was compacted to.
pub const ARCHIVE_LEVEL_KEY: &str = "archive_zstd_level";

/// Marks an error as damage to the segment's own bytes, which no retry fixes.
#[derive(Debug)]
struct CorruptSegment;

impl std::fmt::Display for CorruptSegment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the segment is corrupt")
    }
}

/// What [`compact_segment`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum Compaction {
    /// Already at the archive level.
    Unchanged,
    Rewritten {
        before_bytes: u64,
        after_bytes: u64,
    },
}

/// Rewrite the segment at `path` at zstd `level`, unless it already is.
///
/// Block by block: each block is decompressed and compressed again at
/// `level`, and its row count and rows' bytes are carried over untouched, so
/// the rows are the same bytes by construction rather than decoded and
/// re-encoded. Each new block is checked to decompress to the old one's
/// bytes before the new file replaces the old.
pub fn compact_segment(path: &Path, level: u8) -> Result<Compaction> {
    let input = fs::read(path).with_context(|| format!("failed to read {}", path.display()))?;
    let container = Container::parse(&input)
        .context(CorruptSegment)
        .with_context(|| format!("failed to parse {}", path.display()))?;
    if container.archive_level() == Some(level) {
        return Ok(Compaction::Unchanged);
    }
    let mut output = Vec::with_capacity(input.len());
    container.write_header(&mut output, level);
    for block in &container.blocks {
        let raw = container
            .decompress(block.data)
            .with_context(|| format!("failed to decompress a block of {}", path.display()))?;
        let compressed = zstd::bulk::compress(&raw, i32::from(level))
            .with_context(|| format!("failed to compress a block of {}", path.display()))?;
        ensure!(
            zstd::bulk::decompress(&compressed, raw.len())? == raw,
            "a recompressed block of {} does not decompress to the original",
            path.display()
        );
        write_long(&mut output, block.rows);
        write_long(&mut output, compressed.len() as i64);
        output.extend_from_slice(&compressed);
        output.extend_from_slice(&container.sync);
    }
    // An earlier attempt interrupted before its rename leaves this; start over.
    let compacted = path.with_extension("avro.compacting");
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&compacted)
            .with_context(|| format!("failed to create {}", compacted.display()))?;
        file.write_all(&output)?;
        file.sync_all()?;
    }
    // The header and framing must read back as Avro before the rename.
    let read_back = File::open(&compacted)
        .map_err(anyhow::Error::from)
        .and_then(|file| readable(BufReader::new(file)))
        .with_context(|| format!("failed to read back {}", compacted.display()));
    if let Err(error) = read_back {
        let _ = fs::remove_file(&compacted);
        // Only rows that do not decode from the segment's own bytes, already
        // in memory, are its damage. Otherwise the new copy is at fault.
        return Err(match readable(input.as_slice()) {
            Ok(()) => error,
            Err(damage) => damage
                .context(CorruptSegment)
                .context(format!("failed to decode {}", path.display())),
        });
    }
    fs::rename(&compacted, path).with_context(|| {
        format!(
            "failed to replace {} with {}",
            path.display(),
            compacted.display()
        )
    })?;
    sync_parent(path)?;
    Ok(Compaction::Rewritten {
        before_bytes: input.len() as u64,
        after_bytes: output.len() as u64,
    })
}

/// An Avro object container file, split into its header and blocks. See
/// the Avro specification's "Object Container Files".
struct Container<'a> {
    /// Header metadata in file order, including `avro.schema` and
    /// `avro.codec`.
    metadata: Vec<(String, &'a [u8])>,
    sync: [u8; 16],
    blocks: Vec<Block<'a>>,
}

struct Block<'a> {
    rows: i64,
    data: &'a [u8],
}

const MAGIC: &[u8; 4] = b"Obj\x01";
const CODEC_KEY: &str = "avro.codec";

impl<'a> Container<'a> {
    fn parse(bytes: &'a [u8]) -> Result<Self> {
        let mut input = bytes;
        ensure!(
            input.starts_with(MAGIC),
            "not an Avro object container file"
        );
        input = &input[MAGIC.len()..];
        let mut metadata = Vec::new();
        loop {
            let mut count = read_long(&mut input)?;
            if count == 0 {
                break;
            }
            if count < 0 {
                // A negative count is followed by the block's byte size.
                count = -count;
                read_long(&mut input)?;
            }
            for _ in 0..count {
                let key = std::str::from_utf8(read_bytes(&mut input)?)
                    .context("header key is not UTF-8")?
                    .to_string();
                metadata.push((key, read_bytes(&mut input)?));
            }
        }
        let sync: [u8; 16] = take(&mut input, 16)?.try_into().expect("16 bytes");
        let mut blocks = Vec::new();
        while !input.is_empty() {
            let rows = read_long(&mut input)?;
            let size = usize::try_from(read_long(&mut input)?).context("negative block size")?;
            let data = take(&mut input, size)?;
            ensure!(
                take(&mut input, 16)? == sync,
                "a block's sync marker does not match"
            );
            blocks.push(Block { rows, data });
        }
        Ok(Self {
            metadata,
            sync,
            blocks,
        })
    }

    fn value(&self, key: &str) -> Option<&'a [u8]> {
        self.metadata
            .iter()
            .rev()
            .find(|(name, _)| name == key)
            .map(|(_, value)| *value)
    }

    fn archive_level(&self) -> Option<u8> {
        std::str::from_utf8(self.value(ARCHIVE_LEVEL_KEY)?)
            .ok()?
            .parse()
            .ok()
    }

    fn decompress(&self, data: &[u8]) -> Result<Vec<u8>> {
        match self.value(CODEC_KEY).unwrap_or(b"null") {
            b"zstandard" => zstd::stream::decode_all(data).context(CorruptSegment),
            b"null" => Ok(data.to_vec()),
            other => bail!("cannot recompress codec {}", String::from_utf8_lossy(other)),
        }
    }

    /// The header as it was, but naming zstandard as the codec and `level`
    /// as the archive level.
    fn write_header(&self, output: &mut Vec<u8>, level: u8) {
        let level = level.to_string();
        let mut metadata: Vec<(&str, &[u8])> = self
            .metadata
            .iter()
            .filter(|(key, _)| key != CODEC_KEY && key != ARCHIVE_LEVEL_KEY)
            .map(|(key, value)| (key.as_str(), *value))
            .collect();
        metadata.push((CODEC_KEY, b"zstandard"));
        metadata.push((ARCHIVE_LEVEL_KEY, level.as_bytes()));
        output.extend_from_slice(MAGIC);
        write_long(output, metadata.len() as i64);
        for (key, value) in metadata {
            write_bytes(output, key.as_bytes());
            write_bytes(output, value);
        }
        write_long(output, 0);
        output.extend_from_slice(&self.sync);
    }
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    ensure!(input.len() >= len, "truncated Avro file");
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(head)
}

/// An Avro `long`: zigzag-encoded, then a little-endian base-128 varint.
fn read_long(input: &mut &[u8]) -> Result<i64> {
    let mut value: u64 = 0;
    for shift in (0..64).step_by(7) {
        let byte = take(input, 1)?[0];
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value >> 1) as i64 ^ -((value & 1) as i64));
        }
    }
    bail!("an Avro long is longer than 10 bytes")
}

fn write_long(output: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    loop {
        let byte = (zigzag & 0x7f) as u8;
        zigzag >>= 7;
        if zigzag == 0 {
            output.push(byte);
            return;
        }
        output.push(byte | 0x80);
    }
}

fn read_bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = usize::try_from(read_long(input)?).context("negative length")?;
    take(input, len)
}

fn write_bytes(output: &mut Vec<u8>, value: &[u8]) {
    write_long(output, value.len() as i64);
    output.extend_from_slice(value);
}

/// Read every row of a segment back, which checks its header, codec, and
/// framing as a reader will see them.
fn readable(source: impl std::io::Read) -> Result<()> {
    for row in Reader::new(source)? {
        row?;
    }
    Ok(())
}

fn sync_parent(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        File::open(parent)
            .and_then(|dir| dir.sync_all())
            .with_context(|| format!("failed to sync {}", parent.display()))?;
    }
    Ok(())
}

/// Where the compactor reads events and where it forwards them.
pub struct CompactorConfig {
    pub input_spool: PathBuf,
    pub output_spool: PathBuf,
    /// Relative segment paths in events are under this root.
    pub market_data_root: PathBuf,
    pub level: u8,
    /// Segments compacted at once.
    pub workers: usize,
}

/// Compact every segment queued in the input spool and forward its event.
/// Returns how many events left the queue. A segment that fails stays queued
/// for the next pass, so one bad file does not hold up the rest. A corrupt
/// off-chain one is set aside instead, and what it still holds is forwarded.
pub fn compact_queued(config: &CompactorConfig) -> Result<usize> {
    let events = queued_events(&config.input_spool)?;
    let workers = config.workers.max(1);
    let forwarded = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                let events = &events;
                scope.spawn(move || {
                    events
                        .iter()
                        .skip(worker)
                        .step_by(workers)
                        .filter(|event_path| match compact_event(config, event_path) {
                            Ok(()) => true,
                            Err(error) => {
                                eprintln!(
                                    "segment compactor: leaving {} queued: {error:#}",
                                    event_path.display()
                                );
                                false
                            }
                        })
                        .count()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("compaction worker panicked"))
            .sum()
    });
    Ok(forwarded)
}

fn queued_events(spool: &Path) -> Result<Vec<PathBuf>> {
    let mut events = Vec::new();
    let entries = match fs::read_dir(spool) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(events),
        Err(error) => {
            return Err(error).with_context(|| format!("failed to list {}", spool.display()));
        }
    };
    for entry in entries {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        // Hidden files are events still being written.
        if name.ends_with(".json") && !name.starts_with('.') {
            events.push(path);
        }
    }
    // Event names start with the segment start, so the oldest go first.
    events.sort();
    Ok(events)
}

fn compact_event(config: &CompactorConfig, event_path: &Path) -> Result<()> {
    let mut bytes =
        fs::read(event_path).with_context(|| format!("failed to read {}", event_path.display()))?;
    let mut event: serde_json::Value = serde_json::from_slice(&bytes)
        .with_context(|| format!("invalid segment event {}", event_path.display()))?;
    let local_path = event
        .get("local_path")
        .and_then(|value| value.as_str())
        .with_context(|| format!("{} has no local_path", event_path.display()))?
        .to_string();
    let segment = match Path::new(&local_path) {
        path if path.is_absolute() => path.to_path_buf(),
        path => config.market_data_root.join(path),
    };
    let salvageable = is_offchain_segment(&config.market_data_root, &segment);
    let corrupt = segment.with_extension("avro.corrupt");
    if segment.exists()
        && let Err(error) = compact_and_log(&segment, config.level)
    {
        if !salvageable || error.downcast_ref::<CorruptSegment>().is_none() {
            return Err(error);
        }
        ensure!(
            !corrupt.exists(),
            "{error:#}, and {} already exists",
            corrupt.display()
        );
        // A rename needs no space, so this works on the full disk that may
        // have damaged the segment.
        fs::rename(&segment, &corrupt)
            .with_context(|| format!("failed to set {} aside", segment.display()))?;
        sync_parent(&corrupt)?;
        eprintln!(
            "segment compactor: CORRUPT segment set aside as {}: {error:#}",
            corrupt.display()
        );
    }
    // Also where a pass interrupted after the rename picks up again.
    if salvageable && !segment.exists() && corrupt.exists() {
        let start_ns = event
            .get("segment_start_ns")
            .and_then(|value| value.as_i64())
            .with_context(|| format!("{} has no segment_start_ns", event_path.display()))?;
        let codec = Codec::Zstandard(ZstandardSettings::new(config.level));
        if let Some((salvaged, end_ns)) = salvage_readable_rows(&corrupt, start_ns, codec)? {
            compact_and_log(&salvaged, config.level)?;
            sync_parent(&salvaged)?;
            let name = salvaged
                .file_name()
                .context("salvaged segment has no name")?;
            let salvaged_path = Path::new(&local_path).with_file_name(name);
            event["local_path"] = salvaged_path.to_string_lossy().into();
            event["segment_end_ns"] = end_ns.into();
            eprintln!(
                "segment compactor: salvaged the rows before the damage in {} as {}",
                corrupt.display(),
                salvaged.display()
            );
            bytes = serde_json::to_vec(&event)?;
            bytes.push(b'\n');
        } else {
            eprintln!(
                "segment compactor: no readable rows in {}, nothing to register",
                corrupt.display()
            );
            return remove_event(event_path);
        }
    }
    forward(&config.output_spool, event_path, &bytes)?;
    remove_event(event_path)
}

/// Whether `segment` is known to be from an off-chain venue, read off its
/// venue directory under `root` because a damaged segment's own header may be
/// unreadable. A segment outside `root` is not known to be.
fn is_offchain_segment(root: &Path, segment: &Path) -> bool {
    let Some(directory) = segment
        .strip_prefix(root)
        .ok()
        .and_then(|relative| relative.iter().next())
        .and_then(|name| name.to_str())
    else {
        return false;
    };
    // Venue directories are the instrument prefix in lower case, but for KURU1.
    let venue = match directory {
        "kuru" => "KURU1".to_owned(),
        other => other.to_ascii_uppercase(),
    };
    let instrument = InstrumentId::from(format!("{venue}."));
    !SourceExchange::from_instrument(&instrument).is_onchain()
}

fn compact_and_log(segment: &Path, level: u8) -> Result<()> {
    let started = std::time::Instant::now();
    if let Compaction::Rewritten {
        before_bytes,
        after_bytes,
    } = compact_segment(segment, level)?
    {
        eprintln!(
            "segment compactor: {} {before_bytes} -> {after_bytes} bytes in {:.1}s",
            segment.display(),
            started.elapsed().as_secs_f64()
        );
    }
    Ok(())
}

fn remove_event(event_path: &Path) -> Result<()> {
    fs::remove_file(event_path)
        .with_context(|| format!("failed to remove {}", event_path.display()))
}

/// Write the event under its own name into `spool`.
fn forward(spool: &Path, event_path: &Path, bytes: &[u8]) -> Result<()> {
    fs::create_dir_all(spool).with_context(|| format!("failed to create {}", spool.display()))?;
    let name = event_path
        .file_name()
        .and_then(|name| name.to_str())
        .context("segment event has no name")?;
    let tmp = spool.join(format!(".{name}.tmp"));
    {
        let mut file =
            File::create(&tmp).with_context(|| format!("failed to create {}", tmp.display()))?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, spool.join(name))
        .with_context(|| format!("failed to forward {} to {}", name, spool.display()))
}

/// Run the compactor from the environment until it is stopped:
///
/// - `MARKET_DATA_COMPACTION_SPOOL`: where recorders announce segments.
/// - `MARKET_DATA_SEGMENT_SPOOL`: where ingestion reads them.
/// - `MARKET_DATA_ROOT`: the root of relative segment paths.
/// - `ARCHIVE_ZSTD_LEVEL`: the level to compact to, default 9.
/// - `COMPACTION_WORKERS`: segments compacted at once, default 2.
///
/// Run it at low priority (the generated unit sets `Nice=19` and a low
/// `CPUWeight`): nothing waits on it but the upload.
pub fn run_from_env() -> Result<()> {
    let required = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .with_context(|| format!("{name} is required"))
    };
    let level = match std::env::var("ARCHIVE_ZSTD_LEVEL") {
        Ok(value) => value
            .trim()
            .parse::<u8>()
            .with_context(|| format!("invalid ARCHIVE_ZSTD_LEVEL {value}"))?,
        Err(_) => 9,
    };
    ensure!(
        (1..=22).contains(&level),
        "ARCHIVE_ZSTD_LEVEL {level} is outside zstd's 1 to 22"
    );
    let workers = match std::env::var("COMPACTION_WORKERS") {
        Ok(value) => value
            .trim()
            .parse::<usize>()
            .with_context(|| format!("invalid COMPACTION_WORKERS {value}"))?,
        Err(_) => 2,
    };
    ensure!(workers > 0, "COMPACTION_WORKERS must be positive");
    let config = CompactorConfig {
        input_spool: PathBuf::from(required("MARKET_DATA_COMPACTION_SPOOL")?),
        output_spool: PathBuf::from(required("MARKET_DATA_SEGMENT_SPOOL")?),
        market_data_root: PathBuf::from(required("MARKET_DATA_ROOT")?),
        level,
        workers,
    };
    ensure!(
        config.input_spool != config.output_spool,
        "MARKET_DATA_COMPACTION_SPOOL and MARKET_DATA_SEGMENT_SPOOL must differ"
    );
    eprintln!(
        "segment compactor: {} -> {} at zstd {level}, {workers} workers",
        config.input_spool.display(),
        config.output_spool.display()
    );
    loop {
        if compact_queued(&config)? == 0 {
            std::thread::sleep(Duration::from_secs(5));
        }
    }
}

#[cfg(test)]
#[path = "segment_compaction_tests.rs"]
mod tests;
