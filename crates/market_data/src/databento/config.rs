//! The Databento recorder's and backfill's settings: the raw symbols the
//! recorded instruments file lists, their market definitions, and the
//! dataset and archive they record.
//!
//! Databento's only symbol lookup is its keyed historical API, so a symbol is
//! not looked up before recording. The live recorder checks each one against
//! the session's own symbol mapping instead ([`SymbolCheck`]), and a backfill
//! against the historical API, which refuses a symbol it cannot resolve.

use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env, run_seconds_env,
};
use ::databento::dbn::{ErrorCode, ErrorMsg, RecordRef, SymbolMappingMsg};
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_venues::databento::{self as definitions, MarketDefinition};
use serde::Deserialize;
use std::{collections::BTreeSet, env, path::PathBuf};
use tokio::time::Duration;

const DEFAULT_BACKFILL_QUERY_CHUNK: Duration = Duration::from_secs(3 * 60 * 60);
const DEFAULT_HISTORICAL_URL: &str = "https://hist.databento.com";

#[derive(Clone)]
pub(super) struct Config {
    pub(super) dataset: String,
    pub(super) book_schema: definitions::BookSchema,
    /// The venue's archive tree, `{MARKET_DATA_ROOT}/<venue>` (`db`, `xnas`,
    /// `arcx`, `bats`).
    pub(super) data_dir: PathBuf,
    /// The subscription's directory under it (`equsm`, `dbcmbp1`, `dbmbp10`,
    /// `dbmbo`), holding its streams.
    pub(super) namespace_dir: String,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    pub(super) fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let raw_symbols = recorded_raw_symbols()?;
        let dataset = env_var_any(&["DATABENTO_DATASET", "MARKET_DATA_DATASET"])
            .unwrap_or_else(|| definitions::DEFAULT_DATASET.to_string());
        let requested_schema = env_var_any(&["DATABENTO_SCHEMA", "MARKET_DATA_SCHEMA"])
            .map(|value| {
                definitions::BookSchema::parse(&value).ok_or_else(|| {
                    anyhow!(
                        "unknown DATABENTO_SCHEMA {value:?}: expected mbp-1, cmbp-1, mbp-10, or mbo"
                    )
                })
            })
            .transpose()?;
        let market_data_root = market_data_root_env();
        let run_seconds = run_seconds_env()?;
        let markets = definitions::define_with_schema(&raw_symbols, &dataset, requested_schema)
            .map_err(|error| anyhow!(error))?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        let resolved = definitions::dataset_with_schema(&dataset, requested_schema)
            .ok_or_else(|| anyhow!("unknown Databento dataset {dataset}"))?;
        Ok(Self {
            dataset,
            book_schema: resolved.book_schema,
            data_dir: market_data_root.join(resolved.archive_dir()),
            namespace_dir: definitions::archive_namespace_dir(resolved),
            run_seconds,
            segment_duration: parse_segment_duration_env()?,
            avro_codec: AvroCodecChoice::from_env()?,
            markets,
        })
    }
}

/// One entry of the recorded instruments file: a Databento raw symbol,
/// `SPY`, in the dataset `DATABENTO_DATASET` names. The instrument ID comes
/// from the naming rule in `monte_venues::databento`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedSymbol {
    raw_symbol: String,
}

fn recorded_raw_symbols() -> Result<Vec<String>> {
    let mut raw_symbols = Vec::new();
    for RecordedSymbol { raw_symbol } in load_recorded::<RecordedSymbol>()? {
        // The live symbol mapping is uppercased before it is matched.
        ensure!(
            !raw_symbol.is_empty() && normalize_raw_symbol(&raw_symbol) == raw_symbol,
            "invalid Databento raw symbol {raw_symbol:?}: list it trimmed and uppercase"
        );
        ensure!(
            !raw_symbols.contains(&raw_symbol),
            "Databento raw symbol {raw_symbol} is listed twice"
        );
        raw_symbols.push(raw_symbol);
    }
    Ok(raw_symbols)
}

#[derive(Clone, Debug)]
pub(super) struct MarketConfig {
    pub(super) raw_symbol: String,
    /// The Databento subscription it is recorded from, which decides the venue,
    /// archive tree, and trades it carries.
    pub(super) dataset: &'static definitions::Dataset,
    pub(super) symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    pub(super) definition_json: String,
}

impl MarketConfig {
    pub(super) fn new(definition: MarketDefinition) -> Result<Self> {
        let dataset = definitions::dataset_for_instrument(&definition.instrument)
            .or_else(|| definitions::dataset(&definition.dataset))
            .ok_or_else(|| anyhow!("unknown Databento dataset {}", definition.dataset))?;
        Ok(Self {
            raw_symbol: definition.raw_symbol.clone(),
            dataset,
            symbol: definition.symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Databento market definition")?,
        })
    }
}

pub(super) fn normalize_raw_symbol(value: &str) -> String {
    value.trim().to_ascii_uppercase()
}

/// The raw symbols of a live session the gateway has not yet mapped. The
/// gateway sends a symbol mapping for every symbol it resolved when the
/// session starts, and an error for one it could not; the recorder refuses
/// to go on recording either way until every symbol is mapped.
pub(super) struct SymbolCheck {
    pending: BTreeSet<String>,
    dataset: String,
}

impl SymbolCheck {
    pub(super) fn new<'a>(raw_symbols: impl IntoIterator<Item = &'a str>, dataset: &str) -> Self {
        Self {
            pending: raw_symbols.into_iter().map(str::to_owned).collect(),
            dataset: dataset.to_owned(),
        }
    }

    /// Take one record of the session: a mapping confirms its symbol, and a
    /// symbol resolution error refuses the session.
    pub(super) fn on_record(&mut self, record: &RecordRef) -> Result<()> {
        if let Some(mapping) = record.get::<SymbolMappingMsg>() {
            let symbol = mapping
                .stype_in_symbol()
                .context("invalid Databento symbol mapping")?;
            self.pending.remove(&normalize_raw_symbol(symbol));
        } else if let Some(error) = record.get::<ErrorMsg>()
            && error.code().ok() == Some(ErrorCode::SymbolResolutionFailed)
        {
            bail!(
                "Databento {} lists no raw symbol the recorded instruments name: {}",
                self.dataset,
                error.err().unwrap_or("symbol resolution failed")
            );
        }
        Ok(())
    }

    /// Fail if a symbol is still unmapped: called once the gateway has had
    /// time to map every symbol.
    pub(super) fn ensure_mapped(&self) -> Result<()> {
        ensure!(
            self.pending.is_empty(),
            "Databento {} did not map raw symbols {}: it does not list them",
            self.dataset,
            self.pending.iter().cloned().collect::<Vec<_>>().join(", ")
        );
        Ok(())
    }

    pub(super) fn is_done(&self) -> bool {
        self.pending.is_empty()
    }
}

#[derive(Clone)]
pub(super) struct BackfillConfig {
    pub(super) dataset: String,
    pub(super) book_schema: definitions::BookSchema,
    pub(super) data_dir: PathBuf,
    pub(super) namespace_dir: String,
    pub(super) api_key: String,
    /// The historical API's base URL.
    pub(super) historical_url: String,
    pub(super) write_start_ns: i64,
    pub(super) write_end_ns: i64,
    /// Optional start of the MBO seed window before `write_start_ns`. When
    /// unset, MBO backfill seeds from the most recent `20:30 America/New_York`
    /// (`01:30 UTC` in EST, `00:30 UTC` in EDT) at or before `write_start_ns`.
    pub(super) mbo_seed_start_ns: Option<i64>,
    pub(super) query_chunk_ns: i64,
    pub(super) request_pad_ns: i64,
    pub(super) segment_duration: Option<Duration>,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) markets: Vec<MarketConfig>,
}

impl BackfillConfig {
    pub(super) fn from_env() -> Result<Self> {
        let base = Config::from_env()?;
        let api_key = env::var("DATABENTO_API_KEY").context("DATABENTO_API_KEY is required")?;
        let write_start_ns = parse_i64_env("WRITE_START_NS")?;
        let write_end_ns = parse_i64_env("WRITE_END_NS")?;
        if write_start_ns < 0 {
            bail!("WRITE_START_NS must be non-negative");
        }
        if write_start_ns >= write_end_ns {
            bail!("WRITE_START_NS must be less than WRITE_END_NS");
        }
        let mbo_seed_start_ns = env_var_any(&["DATABENTO_MBO_SEED_START_NS"])
            .map(|value| {
                let parsed: i64 = value
                    .parse()
                    .context("invalid DATABENTO_MBO_SEED_START_NS")?;
                ensure!(
                    parsed >= 0 && parsed <= write_start_ns,
                    "DATABENTO_MBO_SEED_START_NS must be in 0..=WRITE_START_NS"
                );
                Ok::<i64, anyhow::Error>(parsed)
            })
            .transpose()?;
        let query_chunk_ns = parse_optional_duration_ns_env(
            &["DATABENTO_BACKFILL_CHUNK_SECONDS", "BACKFILL_CHUNK_SECONDS"],
            DEFAULT_BACKFILL_QUERY_CHUNK,
        )?;
        let request_pad_ns = parse_optional_duration_ns_env(
            &[
                "DATABENTO_BACKFILL_REQUEST_PAD_SECONDS",
                "BACKFILL_REQUEST_PAD_SECONDS",
            ],
            Duration::from_secs(1),
        )?;
        Ok(Self {
            dataset: base.dataset,
            book_schema: base.book_schema,
            data_dir: base.data_dir,
            namespace_dir: base.namespace_dir,
            api_key,
            historical_url: env_var_any(&["DATABENTO_HISTORICAL_URL"])
                .unwrap_or_else(|| DEFAULT_HISTORICAL_URL.to_string()),
            write_start_ns,
            write_end_ns,
            mbo_seed_start_ns,
            query_chunk_ns,
            request_pad_ns,
            segment_duration: base.segment_duration,
            avro_codec: base.avro_codec,
            markets: base.markets,
        })
    }
}

fn parse_i64_env(name: &str) -> Result<i64> {
    env::var(name)
        .with_context(|| format!("{name} is required"))?
        .parse()
        .with_context(|| format!("invalid {name}"))
}

fn parse_optional_duration_ns_env(names: &[&str], default: Duration) -> Result<i64> {
    let duration = env_var_any(names)
        .map(|value| {
            let secs: u64 = value
                .parse()
                .with_context(|| format!("invalid {}", names[0]))?;
            if secs == 0 {
                bail!("{} must be greater than zero", names[0]);
            }
            Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
        })
        .transpose()?
        .unwrap_or(default);
    Ok(duration.as_nanos().min(i64::MAX as u128) as i64)
}
