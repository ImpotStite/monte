//! Recording a concentrated-liquidity protocol's pools: a bounded backfill
//! with `END_BLOCK`, or finalized-block follow mode with `FOLLOW=true`.
use super::venue::{ClmmProtocol, PoolVenue};
use crate::onchain::resolve::{ResolveAt, chain_rpc, ensure_rpc_chain, listed_chain};
use crate::onchain::run::{RunConfig, run};
use crate::recorded_instruments::load_recorded;
use anyhow::{Context, Result, anyhow};
use monte_venues::evm::market_definition::ensure_distinct_names;

const RPC_TIMEOUT_SECS: u64 = 30;

/// Record the pools the recorded instruments file lists.
///
/// Every entry names the same chain, which picks the RPC (`RPC_URL` for
/// Monad); the RPC must serve that chain. Each pool is resolved on it, at the
/// latest block or a backfill's range, and named by the protocol's rule. The
/// RPC must serve state at past blocks: pools are seeded and checked by
/// reading their state at a block.
pub(crate) async fn run_pools<P: ClmmProtocol>() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenvy::dotenv().ok();
    let entries = load_recorded::<P::Entry>()?;
    let chain_id = listed_chain(
        P::VENUE,
        &entries.iter().map(P::entry_chain).collect::<Vec<_>>(),
    )?;
    let rpc = chain_rpc(chain_id, RPC_TIMEOUT_SECS)?;
    ensure_rpc_chain(&rpc, chain_id).await?;
    let run_config = RunConfig::from_env()?;
    let definitions = P::resolve(&rpc, ResolveAt::from_env()?, chain_id, entries).await?;
    let names: Vec<(String, String)> = definitions.iter().map(P::definition_names).collect();
    ensure_distinct_names(
        P::VENUE,
        names
            .iter()
            .map(|(instrument, native)| (instrument.as_str(), native.clone())),
    )
    .map_err(|error| anyhow!(error))?;
    let pools = definitions
        .iter()
        .map(P::market)
        .collect::<Result<Vec<_>>>()?;
    let json = definitions
        .iter()
        .map(|definition| {
            serde_json::to_string(definition)
                .with_context(|| format!("failed to encode a {} definition", P::VENUE))
        })
        .collect::<Result<Vec<_>>>()?;
    for (instrument, native) in &names {
        eprintln!("{}: recording {instrument} (pool {native})", P::VENUE);
    }
    let venue = PoolVenue::<P>::new(chain_id, pools, json, rpc.clone());
    let publisher = format!("{}-market-data-writer", P::ROOT_DIR);
    run(venue, rpc, &run_config, &publisher).await
}
