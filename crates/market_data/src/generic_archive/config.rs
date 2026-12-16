use crate::avro_files::require_segment_spool;
use crate::live_publish::nats_addr_from_url;
use crate::nats_auth::redact_nats_url;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env, run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use std::{env, path::PathBuf, time::Duration};

pub const EXTERNAL_ARCHIVE_DIR: &str = "external";

#[derive(Clone, Debug)]
pub struct ArchiverConfig {
    pub market_data_root: PathBuf,
    pub archive_dir: PathBuf,
    pub nats_addr: String,
    pub subjects: Vec<String>,
    pub segment_duration: Option<Duration>,
    pub codec: AvroCodecChoice,
    pub run_seconds: Option<Duration>,
}

impl ArchiverConfig {
    pub fn from_env() -> Result<Self> {
        // Validate the segment spool up front so a misconfigured archiver fails
        // immediately rather than writing unregistered segments.
        let _ = require_segment_spool()?;
        let market_data_root = market_data_root_env();
        let archive_dir = market_data_root.join(EXTERNAL_ARCHIVE_DIR);
        let nats_url = env_var_any(&["MARKET_DATA_NATS_URL", "NATS_URL", "NATS_ADDR"])
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "MARKET_DATA_NATS_URL or NATS_URL is required for envelope_archiver"
                )
            })?;
        let nats_addr = nats_addr_from_url(&nats_url).map_err(|error| {
            anyhow!(
                "invalid NATS URL {}: {error}",
                redact_nats_url(&nats_url)
            )
        })?;
        let raw_subjects = env::var("ARCHIVE_NATS_SUBJECTS")
            .context("ARCHIVE_NATS_SUBJECTS is required (comma-separated NATS subjects)")?;
        let subjects = parse_subjects(&raw_subjects)?;
        let segment_duration = parse_segment_duration_env()?;
        let codec = AvroCodecChoice::from_env()?;
        let run_seconds = run_seconds_env()?;
        Ok(Self {
            market_data_root,
            archive_dir,
            nats_addr,
            subjects,
            segment_duration,
            codec,
            run_seconds,
        })
    }
}

fn validate_subject_pattern(subject: &str) -> Result<()> {
    ensure!(
        !subject.is_empty() && !subject.chars().any(char::is_whitespace),
        "invalid NATS subject in ARCHIVE_NATS_SUBJECTS: {subject:?}"
    );
    let tokens: Vec<&str> = subject.split('.').collect();
    for (index, token) in tokens.iter().enumerate() {
        ensure!(
            !token.is_empty(),
            "invalid NATS subject in ARCHIVE_NATS_SUBJECTS: {subject:?} (empty token)"
        );
        if *token == ">" {
            ensure!(
                index + 1 == tokens.len(),
                "invalid NATS subject in ARCHIVE_NATS_SUBJECTS: {subject:?} ('>' must be the final token)"
            );
        }
    }
    Ok(())
}

/// Whether two valid NATS subject patterns match at least one common concrete subject.
pub(crate) fn subjects_overlap(a: &str, b: &str) -> bool {
    let ta: Vec<&str> = a.split('.').collect();
    let tb: Vec<&str> = b.split('.').collect();
    let mut i = 0;
    loop {
        if ta.get(i) == Some(&">") {
            return i < tb.len();
        }
        if tb.get(i) == Some(&">") {
            return i < ta.len();
        }
        match (ta.get(i), tb.get(i)) {
            (None, None) => return true,
            (None, Some(_)) | (Some(_), None) => return false,
            (Some(&x), Some(&y)) if x == "*" || y == "*" || x == y => i += 1,
            (Some(_), Some(_)) => return false,
        }
    }
}

pub(crate) fn validate_non_overlapping_subjects(subjects: &[String]) -> Result<()> {
    if subjects.is_empty() {
        bail!("ARCHIVE_NATS_SUBJECTS must contain at least one NATS subject");
    }
    for subject in subjects {
        validate_subject_pattern(subject)?;
    }
    for i in 0..subjects.len() {
        for j in (i + 1)..subjects.len() {
            if subjects_overlap(&subjects[i], &subjects[j]) {
                bail!(
                    "overlapping ARCHIVE_NATS_SUBJECTS patterns {:?} and {:?} would duplicate \
                     NATS deliveries; configure disjoint subject patterns",
                    subjects[i],
                    subjects[j]
                );
            }
        }
    }
    Ok(())
}

pub(crate) fn parse_subjects(raw: &str) -> Result<Vec<String>> {
    let mut subjects = Vec::new();
    for entry in raw.split(',') {
        let subject = entry.trim();
        if subject.is_empty() {
            continue;
        }
        if !subjects.iter().any(|existing| existing == subject) {
            subjects.push(subject.to_owned());
        }
    }
    validate_non_overlapping_subjects(&subjects)?;
    Ok(subjects)
}
