//! The rotating Avro writer every websocket recorder shares.
//!
//! One file per market per UTC-aligned `SEGMENT_SECONDS` window within a run; a
//! restart mid-window starts a second file where the new run began, since a
//! websocket cannot re-fetch what it missed. Venues differ
//! only in where their files live and what metadata they carry, so both arrive
//! as parameters and the rotation itself lives here once.
use crate::avro_files::{
    finalize_avro_file_at, live_segment_end_for, live_segment_start_for,
    recover_unfinalized_avro_file,
};
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use anyhow::{Context, Result};
use apache_avro::{Codec, Schema, Writer, types::Value};
use chrono::{Datelike, TimeZone, Utc};
use std::{
    fs::{self, File, OpenOptions},
    io::BufWriter,
    path::{Path, PathBuf},
    time::Duration,
};

/// A market's dated window directory, `<base>/<market>/YYYY/MM/DD`.
pub(crate) fn market_window_dir(base_dir: &Path, market: &str, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(market)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

/// What a venue has to say to open its own files.
pub struct RotatingWriterSpec {
    pub schema: &'static Schema,
    pub codec: Codec,
    /// Directory holding this market's dated window directories.
    pub dataset_dir: PathBuf,
    /// The market's directory name, for example a symbol or product id.
    pub market_dir: String,
    /// Avro user metadata, written to every file this writer opens.
    pub metadata: Vec<(String, String)>,
    pub recording_start_ns: i64,
    pub segment_duration: Option<Duration>,
    /// Names the writer in errors, for example `Binance`.
    pub label: &'static str,
}

pub struct RotatingAvroWriter {
    spec: RotatingWriterSpec,
    segment_duration_ns: Option<i64>,
    current: Option<OpenAvroFile>,
    last_finalized_end_ns: Option<i64>,
    deterministic_marker: bool,
}

struct OpenAvroFile {
    segment_start_ns: i64,
    segment_end_ns: i64,
    path: PathBuf,
    writer: Writer<'static, BufWriter<File>>,
}

impl RotatingAvroWriter {
    pub fn new(spec: RotatingWriterSpec) -> Self {
        recover_unfinalized_files(&spec);
        let segment_duration_ns = spec
            .segment_duration
            .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64);
        Self {
            spec,
            segment_duration_ns,
            current: None,
            last_finalized_end_ns: None,
            deterministic_marker: false,
        }
    }

    /// Derive each segment's 16-byte Avro sync marker deterministically from
    /// its market directory and window bounds so repeated backfills produce
    /// byte-for-byte identical files.
    pub fn with_deterministic_marker(mut self) -> Self {
        self.deterministic_marker = true;
        self
    }

    /// Lower bound on timestamps that can be appended without reopening an
    /// already-finalized segment or closing the open segment with an inverted
    /// `(start > stop)` filename.
    pub(crate) fn monotonic_cutoff_ns(&self) -> Option<i64> {
        match (
            self.last_finalized_end_ns,
            self.current.as_ref().map(|c| c.segment_start_ns),
        ) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    /// Run the writer on its own thread, so appends never block the feed.
    pub(crate) fn spawn(
        thread_name: &'static str,
        spec: RotatingWriterSpec,
    ) -> Result<BackgroundAvroWriter> {
        let label: &'static str = spec.label;
        BackgroundAvroWriter::spawn(label, thread_name, Self::new(spec))
    }

    pub fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        let segment_start_ns = self.segment_start_for(timestamp_ns);
        self.ensure_open(segment_start_ns, timestamp_ns)?;
        self.current
            .as_mut()
            .expect("writer opened")
            .writer
            .append(value)
            .with_context(|| format!("failed to append {} Avro row", self.spec.label))?;
        Ok(())
    }

    pub(crate) fn close(&mut self) -> Result<()> {
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
        self.close_current(now_ns)
    }

    /// Close at a stop the caller knows, for a run that ends somewhere other
    /// than wall clock. A backfill of a historical range stops at its
    /// configured end, not at the time the process happens to run.
    pub fn close_at(&mut self, stop_ns: i64) -> Result<()> {
        self.close_current(stop_ns)
    }

    pub fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        if self
            .current
            .as_ref()
            .is_some_and(|current| now_ns >= current.segment_end_ns)
        {
            self.close_current(now_ns)?;
        }
        Ok(())
    }

    fn ensure_open(&mut self, segment_start_ns: i64, now_ns: i64) -> Result<()> {
        if self
            .current
            .as_ref()
            .is_some_and(|current| current.segment_start_ns == segment_start_ns)
        {
            return Ok(());
        }
        self.close_current(now_ns)?;
        self.current = Some(self.open_file(segment_start_ns)?);
        Ok(())
    }

    /// Close the open file and name it for the interval it covers. That is
    /// the window's own cutoff, except for the last file of a run, which stops
    /// where the writer did: a file must never claim coverage it does not have.
    fn close_current(&mut self, now_ns: i64) -> Result<()> {
        let Some(mut current) = self.current.take() else {
            return Ok(());
        };
        current
            .writer
            .flush()
            .with_context(|| format!("failed to flush {} Avro writer", self.spec.label))?;
        drop(current.writer);
        let stop_ns = current.segment_end_ns.min(now_ns);
        finalize_avro_file_at(&current.path, current.segment_start_ns, stop_ns)?;
        self.last_finalized_end_ns = Some(
            self.last_finalized_end_ns
                .map_or(stop_ns, |prev| prev.max(stop_ns)),
        );
        Ok(())
    }

    fn open_file(&self, segment_start_ns: i64) -> Result<OpenAvroFile> {
        let segment_end_ns = live_segment_end_for(segment_start_ns, self.segment_duration_ns);
        let path = self.file_path(segment_start_ns);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("failed to create {}", path.display()))?;
        let marker = if self.deterministic_marker {
            deterministic_sync_marker(&self.spec.market_dir, segment_start_ns, segment_end_ns)
        } else {
            rand::random()
        };
        let mut writer = Writer::builder()
            .schema(self.spec.schema)
            .writer(BufWriter::new(file))
            .codec(self.spec.codec)
            .block_size(crate::avro_files::AVRO_BLOCK_SIZE)
            .marker(marker)
            .build();
        let window = [
            ("window_start_ns".to_string(), segment_start_ns.to_string()),
            ("window_end_ns".to_string(), segment_end_ns.to_string()),
        ];
        for (key, value) in self.spec.metadata.iter().chain(window.iter()) {
            writer
                .add_user_metadata(key.clone(), value.as_str())
                .with_context(|| {
                    format!("failed to add {} Avro metadata {key}", self.spec.label)
                })?;
        }
        Ok(OpenAvroFile {
            segment_start_ns,
            segment_end_ns,
            path,
            writer,
        })
    }

    fn file_path(&self, segment_start_ns: i64) -> PathBuf {
        market_window_dir(
            &self.spec.dataset_dir,
            &self.spec.market_dir,
            segment_start_ns,
        )
        .join(format!("{segment_start_ns}.avro"))
    }

    fn segment_start_for(&self, timestamp_ns: i64) -> i64 {
        if let Some(current) = &self.current
            && timestamp_ns < current.segment_end_ns
        {
            return current.segment_start_ns;
        }
        let start_ns = live_segment_start_for(
            timestamp_ns,
            self.spec.recording_start_ns,
            self.segment_duration_ns,
        );
        // A finalized segment cannot be reopened, so a late row goes in the next.
        self.last_finalized_end_ns
            .map_or(start_ns, |end_ns| start_ns.max(end_ns))
    }
}

fn deterministic_sync_marker(market_dir: &str, start_ns: i64, end_ns: i64) -> [u8; 16] {
    let mut out = [0u8; 16];
    for (chunk_idx, chunk) in out.chunks_exact_mut(4).enumerate() {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&(chunk_idx as u32).to_le_bytes());
        hasher.update(market_dir.as_bytes());
        hasher.update(&start_ns.to_le_bytes());
        hasher.update(&end_ns.to_le_bytes());
        chunk.copy_from_slice(&hasher.finalize().to_le_bytes());
    }
    out
}

/// Finalize files an earlier run of this market left named only for their
/// start because it died without closing them. The archive lock keeps any
/// other recorder out of this tree, so every such file is a leftover; each is
/// named for its last readable row, so the gap before this run's first file
/// shows in the names. Failing to recover one is logged, not fatal: recording
/// comes first, and `finalize_market_data_files --unfinalized-only` can finish
/// the job.
fn recover_unfinalized_files(spec: &RotatingWriterSpec) {
    recover_unfinalized_files_under(
        &spec.dataset_dir.join(&spec.market_dir),
        spec.codec,
        spec.label,
    );
}

/// Walk `root` and finalize any unfinalized `<start_ns>.avro` segments left
/// open by an earlier crashed run.
pub(crate) fn recover_unfinalized_files_under(root: &Path, codec: Codec, label: &str) {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for path in entries.flatten().map(|entry| entry.path()) {
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let Some(start_ns) = unfinalized_start_ns(&path) else {
                continue;
            };
            match recover_unfinalized_avro_file(&path, start_ns, codec) {
                Ok(Some(finalized)) => eprintln!(
                    "{label}: finalized {} left open by an earlier run",
                    finalized.display()
                ),
                Ok(None) => eprintln!(
                    "{label}: removed {}, left open by an earlier run with no readable rows",
                    path.display()
                ),
                Err(error) => eprintln!(
                    "{label}: could not recover {}: {error:#}",
                    path.display()
                ),
            }
        }
    }
}

/// The start of a file still named `<start>.avro`, the name a file has
/// until it is finalized.
fn unfinalized_start_ns(path: &Path) -> Option<i64> {
    if path.extension()? != "avro" {
        return None;
    }
    path.file_stem()?.to_str()?.parse().ok()
}

impl BackgroundAvroWriterBackend for RotatingAvroWriter {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        RotatingAvroWriter::append(self, timestamp_ns, value)
    }

    fn close(&mut self) -> Result<()> {
        RotatingAvroWriter::close(self)
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        RotatingAvroWriter::close_expired(self, now_ns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::Value;
    use std::sync::LazyLock;

    const MINUTE_NS: i64 = 60 * 1_000_000_000;

    static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
        Schema::parse_str(
            r#"{"type":"record","name":"Row","fields":[{"name":"timestampNs","type":"long"}]}"#,
        )
        .expect("test schema")
    });

    fn writer(root: &Path, recording_start_ns: i64) -> RotatingAvroWriter {
        RotatingAvroWriter::new(RotatingWriterSpec {
            schema: &SCHEMA,
            codec: Codec::Null,
            dataset_dir: root.to_path_buf(),
            market_dir: "TEST".to_string(),
            metadata: Vec::new(),
            recording_start_ns,
            segment_duration: Some(Duration::from_secs(60)),
            label: "Test",
        })
    }

    fn row(timestamp_ns: i64) -> Value {
        Value::Record(vec![("timestampNs".to_string(), Value::Long(timestamp_ns))])
    }

    fn file_names(root: &Path) -> Vec<String> {
        let mut names = Vec::new();
        let mut dirs = vec![root.to_path_buf()];
        while let Some(dir) = dirs.pop() {
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                match path.is_dir() {
                    true => dirs.push(path),
                    false => names.push(path.file_name().unwrap().to_string_lossy().into_owned()),
                }
            }
        }
        names.sort();
        names
    }

    fn temp_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("rotating-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        root
    }

    /// A window the run covers end to end is named for the window, not for
    /// the rows that happened to land in it.
    #[test]
    fn a_rotated_file_is_named_for_its_window() {
        let root = temp_root("rotated");
        let start = 10 * MINUTE_NS;
        let mut writer = writer(&root, start);
        // Two rows well inside the window, then one that opens the next.
        writer.append(start + 1, row(start + 1)).expect("append");
        writer
            .append(start + 5_000_000_000, row(start + 5_000_000_000))
            .expect("append");
        writer
            .append(start + MINUTE_NS, row(start + MINUTE_NS))
            .expect("append");

        let expected = format!("{start}_{}.avro", start + MINUTE_NS);
        assert_eq!(
            file_names(&root),
            vec![expected, format!("{}.avro", start + MINUTE_NS)]
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// The last file of a run stops where the writer did, so it never claims
    /// coverage of a window it only saw part of.
    #[test]
    fn the_last_file_of_a_run_stops_where_the_writer_did() {
        let root = temp_root("stopped");
        let start = 10 * MINUTE_NS;
        let mut writer = writer(&root, start);
        writer.append(start + 1, row(start + 1)).expect("append");
        let stopped_at = start + 20_000_000_000;
        writer.close_current(stopped_at).expect("close");

        assert_eq!(
            file_names(&root),
            vec![format!("{start}_{stopped_at}.avro")]
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// A file an earlier run left open is finalized when the next run starts,
    /// named for its last row, and the new run starts a file of its own: the
    /// gap between them stays visible in the names.
    #[test]
    fn a_file_left_open_by_an_earlier_run_is_finalized_at_start() {
        let root = temp_root("left-open");
        let start = 10 * MINUTE_NS;
        let mut earlier = writer(&root, start);
        earlier.append(start + 1, row(start + 1)).expect("append");
        earlier
            .append(start + 2_000_000_000, row(start + 2_000_000_000))
            .expect("append");
        // Flush the rows, then die without finalizing, as a killed run would.
        earlier
            .current
            .as_mut()
            .unwrap()
            .writer
            .flush()
            .expect("flush");
        std::mem::forget(earlier);

        let restart = start + 30_000_000_000;
        let mut later = writer(&root, restart);
        later.append(restart + 1, row(restart + 1)).expect("append");

        assert_eq!(
            file_names(&root),
            vec![
                format!("{start}_{}.avro", start + 2_000_000_000),
                format!("{restart}.avro"),
            ]
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// A run that starts mid-window has a partial first file, named from when
    /// it started rather than from the window it fell into.
    #[test]
    fn the_first_file_of_a_run_starts_where_the_run_did() {
        let root = temp_root("first");
        let recording_start = 10 * MINUTE_NS + 30_000_000_000;
        let mut writer = writer(&root, recording_start);
        writer
            .append(recording_start + 1, row(recording_start + 1))
            .expect("append");
        let window_end = 11 * MINUTE_NS;
        writer.append(window_end, row(window_end)).expect("append");

        assert_eq!(
            file_names(&root),
            vec![
                format!("{recording_start}_{window_end}.avro"),
                format!("{window_end}.avro"),
            ]
        );
        let _ = fs::remove_dir_all(&root);
    }
}
