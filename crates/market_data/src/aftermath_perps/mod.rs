//! Aftermath Perpetuals on Sui: an order-by-order perpetuals book.
//!
//! Every order placement, cancel, and fill is a Move event in a Sui
//! checkpoint, so the book is rebuilt from finalized checkpoints alone.

pub mod avro;
pub mod book;
mod config;
pub mod events;
pub mod funding;
pub mod normalize;
mod recover;
pub(crate) mod replay;
pub mod seed;
pub(crate) mod venue;

#[cfg(test)]
mod book_tests;
#[cfg(test)]
mod events_tests;
#[cfg(test)]
mod recorder_tests;

use anyhow::{Context, Result, bail};
use dotenvy::dotenv;
use monte_venues::sui::chain::objects::ObjectReader;
use monte_venues::sui::chain::{
    AftermathExecutedFeed, AftermathStreamConfig, CheckpointFeed, SuiLiveFeed,
};
use std::env;

use crate::sui_onchain::run::{RunConfig, run};
use crate::sui_onchain::source::GrpcCheckpointSource;

use self::config::Config;
pub use self::config::fetch_market_definition;
use self::venue::AftermathPerpsVenue;

/// Top-level archive directory name under `MARKET_DATA_ROOT`.
pub const DATA_DIR_NAME: &str = "afperps";

/// Record Aftermath Perpetuals through the shared Sui on-chain engine: a
/// bounded backfill with `END_CHECKPOINT`, or live follow mode when omitted.
///
/// Set `SUI_FEED_MODE=executed` and `AFPERPS_STREAM_URL` (plus optional
/// `AFPERPS_STREAM_API_KEY`) to target Aftermath's upcoming pre-checkpoint
/// executed-finality streaming API (`AftermathExecutedFeed`); defaults to
/// finalized Sui gRPC v2 checkpoints (`SUI_FEED_MODE=finalized`).
pub async fn run_from_env() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenv().ok();

    let run_config = RunConfig::from_env()?;
    let config = Config::from_env().await?;
    let object_reader = ObjectReader::new(config.graphql_url.clone());
    let venue = AftermathPerpsVenue::new(config.markets)
        .with_object_reader(object_reader, config.seed_from_chain)
        .with_start_checkpoint(run_config.start);
    let publisher = "aftermath-perps-market-data-writer";

    let grpc_url = env::var("SUI_GRPC_URL").context("SUI_GRPC_URL is required")?;
    let checkpoint_feed = CheckpointFeed::connect(grpc_url.trim())?;
    let subscription = match env::var("SUI_FEED_MODE")
        .ok()
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None | Some("finalized") => SuiLiveFeed::Finalized(checkpoint_feed.clone()),
        Some("executed") => {
            let endpoint = env::var("AFPERPS_STREAM_URL")
                .context("AFPERPS_STREAM_URL is required when SUI_FEED_MODE=executed")?;
            let api_key = env::var("AFPERPS_STREAM_API_KEY")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            SuiLiveFeed::Executed(AftermathExecutedFeed::connect(AftermathStreamConfig {
                endpoint,
                api_key,
            })?)
        }
        Some(other) => bail!("SUI_FEED_MODE must be finalized or executed, got {other}"),
    };
    let mut source = GrpcCheckpointSource::with_subscription(checkpoint_feed, subscription);
    if let Ok(value) = env::var("SUI_CHECKPOINTS_IN_FLIGHT") {
        let in_flight = value
            .trim()
            .parse()
            .context("invalid SUI_CHECKPOINTS_IN_FLIGHT")?;
        source = source.with_in_flight(in_flight)?;
    }

    run(venue, &source, &run_config, publisher).await
}
