use super::venue::CrystalVenue;
use super::{CrystalConfig, CrystalMarket, WalkLimits};
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::resolve::{ResolveAt, listed_once};
use crate::onchain::run::RunConfig;
use crate::recorded_instruments::load_recorded;
use anyhow::{Context, Result, anyhow};
use monte_venues::crystal::DEFAULT_ROUTER;
use monte_venues::crystal::definition::{self, MarketDefinition};
use monte_venues::evm::market_definition::ensure_distinct_names;
use serde::Deserialize;
use std::env;

const RPC_TIMEOUT_SECS: u64 = 30;

/// Recording Crystal through the shared on-chain engine: a bounded backfill with
/// `END_BLOCK`, or finalized-block follow mode with `FOLLOW=true`.
pub async fn run_from_env() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenvy::dotenv().ok();
    let rpc = EvmRpcClient::new(
        env::var("CRYSTAL_RPC_HTTP_URL")
            .or_else(|_| env::var("RPC_URL"))
            .unwrap_or_else(|_| "https://rpc.monad.xyz".to_owned()),
        Some(
            env::var("CRYSTAL_RPC_WS_URL")
                .or_else(|_| env::var("RPC_WEBSOCKET_URL"))
                .unwrap_or_else(|_| "wss://rpc.monad.xyz".to_owned()),
        ),
        RPC_TIMEOUT_SECS,
    )?;
    let run_config = RunConfig::from_env()?;
    let (config, definitions) = resolve_markets(&rpc, ResolveAt::from_env()?).await?;
    let venue = CrystalVenue::new(config, rpc.clone()).with_definitions(definitions);
    let publisher = "crystal-market-data-writer";

    // A bounded backfill reads its logs from the ClickHouse mirror, which has
    // no `eth_getLogs` block-range cap and so lets `BATCH_BLOCKS` rise well
    // above the 100 Monad's public RPC allows.
    //
    // Expect a modest gain, not a transformed one: only the logs move. Headers
    // and finality still come from the RPC, and so does every `eth_call` of
    // the per-window book walk, which is where a long Crystal backfill spends
    // most of its time. Measured over 50k blocks, ClickHouse with
    // `BATCH_BLOCKS=4000` ran 132 s against 143 s for the RPC source, for
    // byte-identical output.
    //
    // ClickHouse indexes topic0 only, so it cannot push down the per-market
    // topic1 the RPC filter carries and returns every market on the router.
    // `CrystalVenue::apply_logs` drops logs whose topic1 is not a configured
    // market, so both sources still produce the same archive.
    //
    // An empty value means "not configured", so a run can opt out of the
    // mirror with `CLICKHOUSE_URL=` without editing the environment file
    // `dotenvy` just loaded.
    let clickhouse_url = crate::onchain::run::clickhouse_url_from_env();
    crate::onchain::run::run_with_optional_clickhouse(
        venue,
        rpc,
        &run_config,
        publisher,
        clickhouse_url.as_deref(),
        RPC_TIMEOUT_SECS,
    )
    .await
}

/// One entry of the recorded instruments file: a market address. The
/// instrument ID comes from the naming rule in
/// `monte_venues::crystal::definition`, never from the host.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_address: String,
}

/// The markets the recorded instruments file lists, resolved on the router
/// (`CRYSTAL_ROUTER_ADDRESS`, else Crystal's) at `at`, and each one's
/// definition as JSON for its segments' headers.
pub(super) async fn resolve_markets(
    rpc: &EvmRpcClient,
    at: ResolveAt,
) -> Result<(CrystalConfig, Vec<String>)> {
    let router = env::var("CRYSTAL_ROUTER_ADDRESS")
        .ok()
        .filter(|router| !router.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_ROUTER.to_owned());
    let limits = WalkLimits::from_env()?;
    let addresses = listed_once(
        "Crystal market address",
        load_recorded::<RecordedMarket>()?
            .into_iter()
            .map(|entry| entry.market_address.to_ascii_lowercase())
            .collect(),
    )?;
    let mut definitions: Vec<MarketDefinition> = Vec::with_capacity(addresses.len());
    for address in &addresses {
        let (address, router) = (address.as_str(), router.as_str());
        let what = format!("Crystal market {address}");
        definitions.push(
            at.resolve(rpc, &what, move |views| async move {
                definition::fetch_definition(&views, router, address).await
            })
            .await?,
        );
    }
    ensure_distinct_names(
        definition::VENUE,
        definitions.iter().map(|definition| {
            (
                definition.instrument.as_str(),
                definition.market_address.clone(),
            )
        }),
    )
    .map_err(|error| anyhow!(error))?;
    let markets = definitions
        .iter()
        .map(|definition| CrystalMarket::from_definition(definition, &limits))
        .collect::<Result<Vec<_>>>()?;
    let json = definitions
        .iter()
        .map(|definition| {
            serde_json::to_string(definition).context("failed to encode a Crystal definition")
        })
        .collect::<Result<Vec<_>>>()?;
    let config = CrystalConfig {
        router_address: router,
        markets,
    };
    config.validate()?;
    Ok((config, json))
}
