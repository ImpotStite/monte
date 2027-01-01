use super::store::ROOT_DIR;
use super::venue::Kuru2Venue;
use super::{Kuru2Config, Kuru2Market};
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::resolve::{ResolveAt, listed_once};
use crate::onchain::run::RunConfig;
use crate::recorded_instruments::load_recorded;
use anyhow::{Context, Result, anyhow, bail};
use monte_venues::evm::market_definition::ensure_distinct_names;
use monte_venues::kuru2::definition::{self, MarketDefinition};
use serde::Deserialize;
use std::{env, path::Path};

const RPC_TIMEOUT_SECS: u64 = 30;
/// Monad mainnet: every KURU2 market was deployed after this block (blocks
/// 113639072-113639202, 2026-10-15), so a book is empty here by definition.
pub(crate) const DEPLOYMENT_BLOCK: u64 = 113_639_000;
const MAINNET_CHAIN_ID: u64 = 143;

/// The block before every KURU2 market on `chain_id`, where known. Only
/// mainnet's is: on any other chain (testnet is far below mainnet's block
/// numbers) no `START_BLOCK` can be shown to precede the markets.
fn deployment_block(chain_id: u64) -> Option<u64> {
    (chain_id == MAINNET_CHAIN_ID).then_some(DEPLOYMENT_BLOCK)
}

/// Whether any snapshot is archived under `root`, to seed from.
fn has_snapshot(dir: &Path) -> Result<bool> {
    if !dir.exists() {
        return Ok(false);
    }
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            if has_snapshot(&path)? {
                return Ok(true);
            }
        } else if path.extension().is_some_and(|ext| ext == "avro") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The chain has no per-order book to read, so with nothing archived to seed
/// from, a book is only right if recording starts before the markets existed.
/// Anywhere later it would silently report resting orders as absent.
///
/// `chain_id` is read only when nothing is archived, so a seeded restart makes
/// no extra RPC call.
async fn ensure_seedable<F, Fut>(run_config: &RunConfig, chain_id: F) -> Result<()>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<u64>>,
{
    let snapshots = run_config.root.join(ROOT_DIR).join("snapshot");
    if has_snapshot(&snapshots)? {
        return Ok(());
    }
    let chain_id = chain_id().await?;
    let deployment = deployment_block(chain_id);
    if deployment
        .is_some_and(|deployment| run_config.start.is_some_and(|start| start <= deployment))
    {
        return Ok(());
    }
    if env::var("ALLOW_EMPTY_BOOK_START")
        .is_ok_and(|value| value.trim().eq_ignore_ascii_case("true"))
    {
        eprintln!(
            "KURU2: starting from an empty book on request; orders resting before the start \
             are missing until they change"
        );
        return Ok(());
    }
    match deployment {
        Some(deployment) => bail!(
            "KURU2: nothing archived under {} to seed from, and START_BLOCK {:?} is after the \
             markets' deployment. Start at or before block {deployment} (a ClickHouse-backed \
             bounded backfill is fastest), or set ALLOW_EMPTY_BOOK_START=true to start empty on \
             purpose.",
            snapshots.display(),
            run_config.start
        ),
        None => bail!(
            "KURU2: nothing archived under {} to seed from, and no market deployment block is \
             known for chain {chain_id}, so START_BLOCK {:?} cannot be shown to precede the \
             markets. Set ALLOW_EMPTY_BOOK_START=true to start empty on purpose (orders resting \
             before the start are missing until they change; none are if it precedes the markets).",
            snapshots.display(),
            run_config.start
        ),
    }
}

async fn chain_id(rpc: &EvmRpcClient) -> Result<u64> {
    let hex: String = rpc.rpc("eth_chainId", serde_json::json!([])).await?;
    u64::from_str_radix(hex.trim_start_matches("0x"), 16)
        .with_context(|| format!("eth_chainId returned {hex}"))
}

/// Record KURU2 through the shared on-chain engine: a bounded backfill with
/// `END_BLOCK`, or finalized-block follow mode without it.
///
/// A fresh archive has no snapshot to seed from, and the chain has no
/// per-order book to read, so its first run must start at or before the
/// markets' deployment (`START_BLOCK`), where an empty book is the truth.
pub async fn run_from_env() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenvy::dotenv().ok();
    let rpc = EvmRpcClient::new(
        env::var("KURU2_RPC_HTTP_URL")
            .or_else(|_| env::var("RPC_URL"))
            .unwrap_or_else(|_| "https://rpc.monad.xyz".to_owned()),
        Some(
            env::var("KURU2_RPC_WS_URL")
                .or_else(|_| env::var("RPC_WEBSOCKET_URL"))
                .unwrap_or_else(|_| "wss://rpc.monad.xyz".to_owned()),
        ),
        RPC_TIMEOUT_SECS,
    )?;
    let run_config = RunConfig::from_env()?;
    // Before resolving markets, so a start that cannot be seeded fails fast.
    ensure_seedable(&run_config, || chain_id(&rpc)).await?;
    let (config, definitions) = resolve_markets(&rpc, ResolveAt::from_env()?).await?;
    let venue = Kuru2Venue::new(config, rpc.clone()).with_definitions(definitions);
    let publisher = "kuru2-market-data-writer";

    // A bounded backfill reads logs from the ClickHouse mirror, which has no
    // `eth_getLogs` block-range cap. An empty value opts out.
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

/// One entry of the recorded instruments file: an OrderBook address. The
/// instrument ID comes from the naming rule in
/// `monte_venues::kuru2::definition`, never from the host.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_address: String,
}

/// The markets the recorded instruments file lists, resolved on chain at
/// `at`, and each one's definition as JSON for its segments' headers.
pub(super) async fn resolve_markets(
    rpc: &EvmRpcClient,
    at: ResolveAt,
) -> Result<(Kuru2Config, Vec<String>)> {
    let addresses = listed_once(
        "KURU2 market address",
        load_recorded::<RecordedMarket>()?
            .into_iter()
            .map(|entry| entry.market_address.to_ascii_lowercase())
            .collect(),
    )?;
    let mut definitions: Vec<MarketDefinition> = Vec::with_capacity(addresses.len());
    for address in &addresses {
        let address = address.as_str();
        let what = format!("KURU2 market {address}");
        definitions.push(
            at.resolve(rpc, &what, move |views| async move {
                definition::fetch_definition(&views, address).await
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
        .map(Kuru2Market::from_definition)
        .collect::<Result<Vec<_>>>()?;
    let json = definitions
        .iter()
        .map(|definition| {
            serde_json::to_string(definition).context("failed to encode a KURU2 definition")
        })
        .collect::<Result<Vec<_>>>()?;
    let config = Kuru2Config { markets };
    config.validate()?;
    Ok((config, json))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_env::with_env;

    fn check(root: &Path, start: Option<&str>, allow: Option<&str>) -> Result<()> {
        check_on(MAINNET_CHAIN_ID, root, start, allow)
    }

    fn check_on(
        chain_id: u64,
        root: &Path,
        start: Option<&str>,
        allow: Option<&str>,
    ) -> Result<()> {
        let root = root.to_str().unwrap().to_owned();
        let mut result = Ok(());
        with_env(
            &[
                ("MARKET_DATA_ROOT", Some(&root)),
                ("START_BLOCK", start),
                ("END_BLOCK", None),
                ("FOLLOW", None),
                ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
                ("ALLOW_EMPTY_BOOK_START", allow),
            ],
            || {
                result = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(ensure_seedable(&RunConfig::from_env().unwrap(), || async {
                        Ok(chain_id)
                    }))
            },
        );
        result
    }

    /// Without a snapshot, only a start before deployment gives a true book.
    #[test]
    fn an_empty_archive_must_start_before_deployment() {
        let root = std::env::temp_dir().join(format!("kuru2-seedable-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        assert!(check(&root, Some("113639000"), None).is_ok());
        let error = check(&root, Some("113700000"), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("after the markets' deployment"), "{error}");
        assert!(
            check(&root, None, None).is_err(),
            "the head is after deployment"
        );
        assert!(check(&root, None, Some("true")).is_ok());

        let snapshot = root.join("kuru2/snapshot/0xmarket/2026/10/19");
        std::fs::create_dir_all(&snapshot).unwrap();
        std::fs::write(snapshot.join("1_2.avro"), b"").unwrap();
        assert!(check(&root, Some("113700000"), None).is_ok());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Testnet's block numbers are all below mainnet's deployment block, so
    /// that block must not let any testnet start through unseeded.
    #[test]
    fn a_chain_with_no_known_deployment_needs_a_snapshot_or_an_explicit_empty_start() {
        let root = std::env::temp_dir().join(format!("kuru2-seedable-tn-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let error = check_on(10_143, &root, Some("82651158"), None)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("no market deployment block is known for chain 10143"),
            "{error}"
        );
        assert!(!error.contains("113639000"), "{error}");
        assert!(check_on(10_143, &root, Some("82651158"), Some("true")).is_ok());

        let snapshot = root.join("kuru2/snapshot/0xmarket/2026/11/25");
        std::fs::create_dir_all(&snapshot).unwrap();
        std::fs::write(snapshot.join("1_2.avro"), b"").unwrap();
        assert!(check_on(10_143, &root, Some("82651158"), None).is_ok());
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(test)]
#[path = "recorder_tests.rs"]
mod recorder_tests;
