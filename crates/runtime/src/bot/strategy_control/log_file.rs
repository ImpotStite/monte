//! The strategy log as a file, one per session. The viewer only ever holds what
//! it saw live, so this is the durable copy: every batch the bot publishes on
//! `strategy.<id>.log` is also appended here as one JSON line per entry, by the
//! telemetry thread, never by the trading loop.

use super::log::{StrategyLogBatch, StrategyLogEntry};
use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

/// One line of the file: a log entry plus the sequence of the batch it came in,
/// so a batch dropped by a full telemetry queue is visible as a gap here too.
#[derive(Serialize)]
struct StrategyLogRecord<'a> {
    sequence: u64,
    #[serde(flatten)]
    entry: &'a StrategyLogEntry,
}

pub(crate) struct StrategyLogFile {
    writer: BufWriter<File>,
    path: PathBuf,
}

impl StrategyLogFile {
    /// The run's `<session_id>-strategy_log.jsonl` (`RunOutput::strategy_log`).
    /// The session id is the same id the viewer shows when it notes a restart,
    /// so a file is easy to line up with a run.
    pub(crate) fn open(path: &Path) -> std::io::Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        crate::output_access::grant_group_read_or_report(
            path.parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .into_iter()
                .chain([path]),
        );
        Ok(Self {
            writer: BufWriter::new(file),
            path: path.to_path_buf(),
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Append the batch and flush it to the OS, so `tail -f` keeps up and a
    /// killed process still leaves everything written before it died.
    pub(crate) fn write_batch(&mut self, batch: &StrategyLogBatch) -> std::io::Result<()> {
        for entry in &batch.entries {
            let record = StrategyLogRecord {
                sequence: batch.sequence,
                entry,
            };
            serde_json::to_writer(&mut self.writer, &record)?;
            self.writer.write_all(b"\n")?;
        }
        self.writer.flush()
    }

    pub(crate) fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

/// Open the file for this session, reporting rather than failing: a log that
/// cannot be written is not a reason to refuse to trade.
pub(crate) fn open_or_report(path: &Path) -> Option<StrategyLogFile> {
    match StrategyLogFile::open(path) {
        Ok(file) => {
            println!("strategy log file {}", file.path().display());
            Some(file)
        }
        Err(error) => {
            eprintln!(
                "failed to open strategy log file {}: {error}; continuing without it",
                path.display()
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::log::StrategyLogKind;
    use super::*;
    use serde_json::Value;

    fn entry(kind: StrategyLogKind, price: f64) -> StrategyLogEntry {
        StrategyLogEntry {
            timestamp_ns: 200,
            kind,
            internal_order_id: Some("Strategy:test|Quoter:q1|buy|1".to_owned()),
            instrument: Some("KURU1.MONUSDC".to_owned()),
            side: Some("buy"),
            price: Some(price),
            quantity: Some(120.0),
            message: None,
            transaction_hash: None,
            reject_reason: None,
            replaces_order_id: None,
            fill_id: None,
            mode_change: None,
            feed_status: None,
        }
    }

    fn batch(sequence: u64, entries: Vec<StrategyLogEntry>) -> StrategyLogBatch {
        StrategyLogBatch {
            schema_version: 1,
            message_type: "strategy_log",
            strategy_id: "Strategy:test".to_owned(),
            session_id: "Strategy_test-7-99".to_owned(),
            sequence,
            entries,
        }
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "monte-strategy-log-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn writes_one_line_per_entry_tagged_with_its_batch() {
        let dir = temp_dir("lines");
        let path = dir.join("test-20261123T153012Z-7-strategy_log.jsonl");
        let mut file = StrategyLogFile::open(&path).unwrap();
        file.write_batch(&batch(
            4,
            vec![
                entry(StrategyLogKind::Ack, 0.0341),
                entry(StrategyLogKind::CancelAck, 0.0342),
            ],
        ))
        .unwrap();

        let lines: Vec<Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["sequence"], 4);
        assert_eq!(lines[0]["kind"], "ack");
        assert_eq!(lines[0]["price"], 0.0341);
        assert_eq!(lines[0]["instrument"], "KURU1.MONUSDC");
        assert_eq!(lines[1]["kind"], "cancel_ack");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn the_file_is_group_readable_under_a_private_umask() {
        use std::os::unix::fs::PermissionsExt;

        let dir = temp_dir("group-read");
        let path = dir.join("s1-strategy_log.jsonl");
        // What a unit's `UMask=0077` leaves: owner-only directory and file.
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(&path, b"").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();

        drop(StrategyLogFile::open(&path).unwrap());

        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o750);
        assert_eq!(mode(&path), 0o640);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn appends_later_batches_and_reopens_the_same_session_file() {
        let dir = temp_dir("append");
        let path = dir.join("s1-strategy_log.jsonl");
        let mut file = StrategyLogFile::open(&path).unwrap();
        file.write_batch(&batch(1, vec![entry(StrategyLogKind::Ack, 1.0)]))
            .unwrap();
        file.write_batch(&batch(2, vec![entry(StrategyLogKind::Fill, 2.0)]))
            .unwrap();
        drop(file);

        let mut reopened = StrategyLogFile::open(&path).unwrap();
        reopened
            .write_batch(&batch(3, vec![entry(StrategyLogKind::CancelAck, 3.0)]))
            .unwrap();

        let body = std::fs::read_to_string(&path).unwrap();
        let sequences: Vec<u64> = body
            .lines()
            .map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["sequence"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(sequences, vec![1, 2, 3]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
