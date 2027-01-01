//! Tardis.dev historical market data backfill.
//!
//! Backfills all 13 supported crypto venues (19 [`monte_venues::tardis::TardisExchange`]
//! feeds) from Tardis's downloadable CSV datasets (`incremental_book_L2`, `trades`,
//! `book_ticker`) into UTC-aligned 15-minute Avro segments under
//! `{MARKET_DATA_ROOT}/tardis/<tardis_exchange>/events/<tardis_symbol>/YYYY/MM/DD/`.

mod backfill;
pub(crate) mod config;
mod csv;
pub(crate) mod events;
#[cfg(test)]
mod tests;

use crate::replay::recorded_markets::MARKET_DEFINITION_KEY;
use crate::rotating_writer::RotatingWriterSpec;
use anyhow::{Context, Result};
use apache_avro::{Codec, Schema as AvroSchema};
use dotenvy::dotenv;
use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

const EVENT_SCHEMA_JSON: &str = include_str!("../../schemas/tardis_market_event.avsc");
static EVENT_SCHEMA: OnceLock<AvroSchema> = OnceLock::new();

pub(crate) fn parse_event_schema() -> Result<&'static AvroSchema> {
    if let Some(schema) = EVENT_SCHEMA.get() {
        return Ok(schema);
    }
    let parsed = AvroSchema::parse_str(EVENT_SCHEMA_JSON)
        .context("failed to parse tardis_market_event.avsc")?;
    let _ = EVENT_SCHEMA.set(parsed);
    Ok(EVENT_SCHEMA.get().expect("tardis schema initialized"))
}

pub(crate) fn writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    data_dir: &Path,
    market: &config::MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join(market.exchange.as_str()).join("events"),
        market_dir: market.tardis_symbol.clone(),
        metadata: vec![
            (
                MARKET_DEFINITION_KEY.to_owned(),
                market.definition_json.clone(),
            ),
            (
                "tardis_exchange".to_owned(),
                market.exchange.as_str().to_owned(),
            ),
            ("tardis_symbol".to_owned(), market.tardis_symbol.clone()),
        ],
        recording_start_ns,
        segment_duration,
        label: "Tardis",
    }
}

pub async fn run_backfill_from_env() -> Result<()> {
    dotenv().ok();

    let config = config::BackfillConfig::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = parse_event_schema()?;
    backfill::BackfillApp::new(config, schema).run().await
}

/// Run a backfill with an explicit config (used by unit tests).
#[cfg(test)]
pub(crate) async fn run_backfill(config: config::BackfillConfig) -> Result<()> {
    let schema = parse_event_schema()?;
    backfill::BackfillApp::new(config, schema).run().await
}
