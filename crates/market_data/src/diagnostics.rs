use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiagnosticKeySummary<K> {
    pub key: K,
    pub count: u64,
    pub first_block: u64,
    pub first_log_index: u64,
    pub last_block: u64,
    pub last_log_index: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiagnosticSummary<K> {
    pub elapsed: Duration,
    pub total_count: u64,
    pub first_block: u64,
    pub first_log_index: u64,
    pub last_block: u64,
    pub last_log_index: u64,
    pub keys: Vec<DiagnosticKeySummary<K>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiagnosticRecordResult<K> {
    pub first_seen_key: bool,
    pub summary: Option<DiagnosticSummary<K>>,
}

#[derive(Clone, Debug)]
pub struct SummarizedDiagnostics<K> {
    flush_interval: Duration,
    last_flush: Instant,
    seen_keys: BTreeSet<K>,
    pending: BTreeMap<K, DiagnosticBucket>,
}

#[derive(Clone, Debug)]
struct DiagnosticBucket {
    count: u64,
    first_block: u64,
    first_log_index: u64,
    last_block: u64,
    last_log_index: u64,
}

impl<K> SummarizedDiagnostics<K>
where
    K: Clone + Ord,
{
    pub fn new(flush_interval: Duration) -> Self {
        Self::new_at(flush_interval, Instant::now())
    }

    pub fn new_at(flush_interval: Duration, now: Instant) -> Self {
        Self {
            flush_interval,
            last_flush: now,
            seen_keys: BTreeSet::new(),
            pending: BTreeMap::new(),
        }
    }

    pub fn record(&mut self, key: K, block: u64, log_index: u64) -> DiagnosticRecordResult<K> {
        self.record_at(key, block, log_index, Instant::now())
    }

    pub fn record_at(
        &mut self,
        key: K,
        block: u64,
        log_index: u64,
        now: Instant,
    ) -> DiagnosticRecordResult<K> {
        let summary = self.flush_due_at(now);
        let first_seen_key = self.seen_keys.insert(key.clone());
        self.pending
            .entry(key)
            .and_modify(|bucket| bucket.record(block, log_index))
            .or_insert_with(|| DiagnosticBucket::new(block, log_index));
        DiagnosticRecordResult {
            first_seen_key,
            summary,
        }
    }

    pub fn flush_due(&mut self) -> Option<DiagnosticSummary<K>> {
        self.flush_due_at(Instant::now())
    }

    pub fn flush_due_at(&mut self, now: Instant) -> Option<DiagnosticSummary<K>> {
        if now.saturating_duration_since(self.last_flush) >= self.flush_interval {
            self.flush_at(now)
        } else {
            None
        }
    }

    pub fn flush(&mut self) -> Option<DiagnosticSummary<K>> {
        self.flush_at(Instant::now())
    }

    pub fn flush_at(&mut self, now: Instant) -> Option<DiagnosticSummary<K>> {
        let elapsed = now.saturating_duration_since(self.last_flush);
        self.last_flush = now;
        if self.pending.is_empty() {
            return None;
        }

        let total_count = self.pending.values().map(|bucket| bucket.count).sum();
        let (first_block, first_log_index) = self
            .pending
            .values()
            .map(|bucket| (bucket.first_block, bucket.first_log_index))
            .min()
            .expect("pending diagnostics should not be empty");
        let (last_block, last_log_index) = self
            .pending
            .values()
            .map(|bucket| (bucket.last_block, bucket.last_log_index))
            .max()
            .expect("pending diagnostics should not be empty");
        let keys = self
            .pending
            .iter()
            .map(|(key, bucket)| DiagnosticKeySummary {
                key: key.clone(),
                count: bucket.count,
                first_block: bucket.first_block,
                first_log_index: bucket.first_log_index,
                last_block: bucket.last_block,
                last_log_index: bucket.last_log_index,
            })
            .collect();
        self.pending.clear();
        Some(DiagnosticSummary {
            elapsed,
            total_count,
            first_block,
            first_log_index,
            last_block,
            last_log_index,
            keys,
        })
    }

    #[cfg(test)]
    pub fn pending_total_count(&self) -> u64 {
        self.pending.values().map(|bucket| bucket.count).sum()
    }
}

impl DiagnosticBucket {
    fn new(block: u64, log_index: u64) -> Self {
        Self {
            count: 1,
            first_block: block,
            first_log_index: log_index,
            last_block: block,
            last_log_index: log_index,
        }
    }

    fn record(&mut self, block: u64, log_index: u64) {
        self.count += 1;
        if (block, log_index) < (self.first_block, self.first_log_index) {
            self.first_block = block;
            self.first_log_index = log_index;
        }
        if (block, log_index) > (self.last_block, self.last_log_index) {
            self.last_block = block;
            self.last_log_index = log_index;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarizes_repeated_keys_when_interval_elapses() {
        let start = Instant::now();
        let mut diagnostics = SummarizedDiagnostics::new_at(Duration::from_secs(60), start);

        let first = diagnostics.record_at("market:50", 10, 1, start);
        assert!(first.first_seen_key);
        assert!(first.summary.is_none());

        let repeated = diagnostics.record_at("market:50", 10, 4, start + Duration::from_secs(1));
        assert!(!repeated.first_seen_key);
        assert!(repeated.summary.is_none());

        let other = diagnostics.record_at("market:51", 11, 2, start + Duration::from_secs(2));
        assert!(other.first_seen_key);
        assert!(other.summary.is_none());

        let result = diagnostics.record_at("market:50", 12, 9, start + Duration::from_secs(60));
        assert!(!result.first_seen_key);
        let summary = result.summary.expect("summary should flush after interval");
        assert_eq!(summary.elapsed, Duration::from_secs(60));
        assert_eq!(summary.total_count, 3);
        assert_eq!((summary.first_block, summary.first_log_index), (10, 1));
        assert_eq!((summary.last_block, summary.last_log_index), (11, 2));
        assert_eq!(summary.keys.len(), 2);
        assert_eq!(summary.keys[0].key, "market:50");
        assert_eq!(summary.keys[0].count, 2);
        assert_eq!(summary.keys[1].key, "market:51");
        assert_eq!(summary.keys[1].count, 1);
        assert_eq!(diagnostics.pending_total_count(), 1);

        let final_summary = diagnostics
            .flush_at(start + Duration::from_secs(61))
            .expect("the boundary event should remain pending");
        assert_eq!(final_summary.total_count, 1);
        assert_eq!(
            (final_summary.first_block, final_summary.first_log_index),
            (12, 9)
        );
    }
}

/// Spool a diagnostic summary for ingestion into Postgres.
///
/// Recording must survive a database outage, so this writes a file the way
/// finalized segments do and lets the ingest job pick it up later. Every
/// failure here is reported and swallowed: a diagnostic that cannot be spooled
/// must never take down the writer it is describing.
pub fn spool_diagnostic_summary<K: std::fmt::Display>(
    exchange: &str,
    kind: &str,
    summary: &DiagnosticSummary<K>,
) {
    let Ok(spool_root) = std::env::var("MARKET_DATA_DIAGNOSTIC_SPOOL") else {
        return;
    };
    if spool_root.trim().is_empty() {
        return;
    }
    if let Err(error) = write_diagnostic_event(&spool_root, exchange, kind, summary) {
        crate::events::diagnostic_spool_failed(exchange, kind, &error);
    }
}

fn write_diagnostic_event<K: std::fmt::Display>(
    spool_root: &str,
    exchange: &str,
    kind: &str,
    summary: &DiagnosticSummary<K>,
) -> anyhow::Result<()> {
    use anyhow::Context;
    use std::{fs, io::Write, path::PathBuf};

    let spool_root = PathBuf::from(spool_root);
    fs::create_dir_all(&spool_root)
        .with_context(|| format!("failed to create diagnostic spool {}", spool_root.display()))?;
    let basename = format!(
        "diagnostic-{exchange}-{kind}-{}.json",
        crate::avro_files::spool_event_id()?
    );
    let tmp_path = spool_root.join(format!(".{basename}.tmp"));
    let event_path = spool_root.join(&basename);
    let keys: Vec<_> = summary
        .keys
        .iter()
        .map(|key| {
            serde_json::json!({
                "detail_key": key.key.to_string(),
                "count": key.count,
                "first_block": key.first_block,
                "first_log_index": key.first_log_index,
                "last_block": key.last_block,
                "last_log_index": key.last_log_index,
            })
        })
        .collect();
    let payload = serde_json::json!({
        "schema_version": 1,
        "exchange": exchange,
        "kind": kind,
        "elapsed_seconds": summary.elapsed.as_secs(),
        "total_count": summary.total_count,
        "first_block": summary.first_block,
        "first_log_index": summary.first_log_index,
        "last_block": summary.last_block,
        "last_log_index": summary.last_log_index,
        "observed_at": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        "keys": keys,
    });
    {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .with_context(|| format!("failed to create {}", tmp_path.display()))?;
        serde_json::to_writer(&mut file, &payload)
            .with_context(|| format!("failed to write {}", tmp_path.display()))?;
        file.write_all(b"\n")
            .with_context(|| format!("failed to finish {}", tmp_path.display()))?;
        file.sync_all()
            .with_context(|| format!("failed to sync {}", tmp_path.display()))?;
    }
    fs::rename(&tmp_path, &event_path)
        .with_context(|| format!("failed to publish {}", event_path.display()))?;
    Ok(())
}

#[cfg(test)]
mod spool_tests {
    use super::*;

    fn summary() -> DiagnosticSummary<u64> {
        DiagnosticSummary {
            elapsed: Duration::from_secs(62),
            total_count: 300,
            first_block: 10,
            first_log_index: 1,
            last_block: 20,
            last_log_index: 9,
            keys: vec![DiagnosticKeySummary {
                key: 31u64,
                count: 300,
                first_block: 10,
                first_log_index: 1,
                last_block: 20,
                last_log_index: 9,
            }],
        }
    }

    #[test]
    fn spooled_summary_is_a_complete_json_event() {
        let dir = std::env::temp_dir().join(format!("diag-spool-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        write_diagnostic_event(
            dir.to_str().unwrap(),
            "CRYSTAL",
            "unconfigured_market",
            &summary(),
        )
        .unwrap();
        let file = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "json"))
            .expect("published event");
        let value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        assert_eq!(value["exchange"], "CRYSTAL");
        assert_eq!(value["kind"], "unconfigured_market");
        assert_eq!(value["total_count"], 300);
        assert_eq!(value["keys"][0]["detail_key"], "31");
        assert_eq!(value["keys"][0]["count"], 300);
        // No partial writes are left behind for the ingest job to trip over.
        assert!(
            !std::fs::read_dir(&dir).unwrap().any(|e| e
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".tmp"))
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
