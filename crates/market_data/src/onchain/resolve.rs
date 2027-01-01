//! Resolving an on-chain recorder's markets from contract views.
//!
//! Each on-chain venue lists its markets in the recorded instruments file by
//! native ID (a market address or market ID) and resolves each one with its
//! resolver in `monte_venues`, which reads contract views through
//! [`RpcViews`]. See `docs/architecture/market-definitions.md`.
//!
//! Following the chain, the views are read at the latest block. A bounded
//! backfill reads them as of the block its range starts at, so a definition
//! describes the state it records from; a market that did not exist yet there
//! (a backfill started before its deployment, as a fresh KURU2 archive must
//! be) is read as of the range's end instead, and one that does not exist by
//! then either is refused.

use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, anyhow, ensure};
use monte_venues::evm::hex::hex_data;
use monte_venues::evm::market_definition::ViewCall;
use serde_json::{Value as JsonValue, json};
use std::future::Future;

/// Contract views read through the recorder's RPC client at one block.
pub(crate) struct RpcViews {
    rpc: EvmRpcClient,
    block: JsonValue,
}

impl RpcViews {
    pub(crate) fn new(rpc: EvmRpcClient, block: JsonValue) -> Self {
        Self { rpc, block }
    }
}

impl ViewCall for RpcViews {
    async fn call(&self, to: String, data: Vec<u8>) -> Result<Vec<u8>, String> {
        self.rpc
            .eth_call(&to, &hex_data(&data), self.block.clone())
            .await
            .map_err(|error| format!("{error:#}"))
    }
}

/// The block a recorder reads its markets' definitions at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResolveAt {
    /// Following the chain: the latest block.
    Latest,
    /// A bounded backfill of `start..=end`.
    Range { start: u64, end: u64 },
}

impl ResolveAt {
    /// From `START_BLOCK` and `END_BLOCK`, as the on-chain `RunConfig` reads
    /// them: `END_BLOCK` makes the run a bounded backfill.
    pub(crate) fn from_env() -> Result<Self> {
        let block = |name: &str| -> Result<Option<u64>> {
            std::env::var(name)
                .ok()
                .map(|value| {
                    value
                        .trim()
                        .parse()
                        .with_context(|| format!("invalid {name}"))
                })
                .transpose()
        };
        Ok(match (block("START_BLOCK")?, block("END_BLOCK")?) {
            (Some(start), Some(end)) => Self::Range { start, end },
            (None, Some(_)) => anyhow::bail!("START_BLOCK is required with END_BLOCK"),
            _ => Self::Latest,
        })
    }

    fn views(rpc: &EvmRpcClient, block: JsonValue) -> RpcViews {
        RpcViews {
            rpc: rpc.clone(),
            block,
        }
    }

    /// Resolve one market with `resolve`, reading views at this block. `what`
    /// names the market in an error.
    pub(crate) async fn resolve<T, F, Fut>(
        &self,
        rpc: &EvmRpcClient,
        what: &str,
        resolve: F,
    ) -> Result<T>
    where
        F: Fn(RpcViews) -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        match *self {
            Self::Latest => resolve(Self::views(rpc, json!("latest")))
                .await
                .map_err(|error| anyhow!(error))
                .with_context(|| format!("failed to resolve {what}")),
            Self::Range { start, end } => {
                let at = |block: u64| Self::views(rpc, json!(format!("0x{block:x}")));
                match resolve(at(start)).await {
                    Ok(resolved) => Ok(resolved),
                    Err(at_start) => resolve(at(end)).await.map_err(|at_end| {
                        anyhow!(
                            "failed to resolve {what} at START_BLOCK {start} ({at_start}) or at \
                             END_BLOCK {end} ({at_end})"
                        )
                    }),
                }
            }
        }
    }
}

/// The one chain a recorder's recorded instruments name, for a venue whose
/// entries name their chain. A recorder reads one chain, through one RPC.
pub(crate) fn listed_chain(venue: &str, listed: &[u64]) -> Result<u64> {
    let Some(first) = listed.first() else {
        anyhow::bail!("{venue} recorded instruments list no chain");
    };
    for chain in listed {
        ensure!(
            chain == first,
            "{venue} recorded instruments list chains {first} and {chain}; one recorder \
             records one chain"
        );
    }
    Ok(*first)
}

/// The RPC for chain `chain_id`, from the environment (falling back to any
/// chain default endpoint): Monad (`143`) uses `RPC_URL`/`RPC_WEBSOCKET_URL`,
/// Ethereum (`1`) `ETHEREUM_RPC_URL`, BNB Smart Chain (`56`) `BSC_RPC_URL`,
/// X Layer (`196`) `XLAYER_RPC_URL`, HyperEVM (`999`) `HYPEREVM_RPC_URL`,
/// Robinhood Chain (`4663`) `ROBINHOOD_RPC_URL`, Base (`8453`) `BASE_RPC_URL`,
/// Plasma (`9745`) `PLASMA_RPC_URL`, Arbitrum One (`42161`) `ARBITRUM_RPC_URL`,
/// and Elysium (`99901`) `ELYSIUM_RPC_URL` (with `*_RPC_WEBSOCKET_URL` for WS).
/// The RPC must then serve the chain it was named for, which [`ensure_rpc_chain`] checks.
pub(crate) fn chain_rpc(chain_id: u64, timeout_secs: u64) -> Result<EvmRpcClient> {
    let chain = monte_venues::clmm::chain_spec(chain_id)
        .ok_or_else(|| anyhow::anyhow!("no RPC is configured for chain {chain_id}"))?;
    let read_opt = |name: &str, default: Option<&str>| {
        std::env::var(name)
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .or_else(|| default.map(str::to_owned))
    };
    let http = read_opt(chain.http_rpc_env, chain.default_http_rpc).ok_or_else(|| {
        anyhow::anyhow!(
            "{} is not set for {} (chain {})",
            chain.http_rpc_env,
            chain.name,
            chain.chain_id
        )
    })?;
    let ws = read_opt(chain.ws_rpc_env, chain.default_ws_rpc);
    EvmRpcClient::new(http, ws, timeout_secs)
}

/// Refuse an RPC that serves another chain than `chain_id`, so a recorder
/// pointed at the wrong one fails to start rather than record another chain
/// under the configured chain's names.
pub(crate) async fn ensure_rpc_chain(rpc: &EvmRpcClient, chain_id: u64) -> Result<()> {
    let raw: String = rpc.rpc("eth_chainId", json!([])).await?;
    let served = crate::evm_rpc::parse_hex_u64(&raw)
        .with_context(|| format!("invalid eth_chainId {raw}"))?;
    ensure!(
        served == chain_id,
        "the recorded instruments name chain {chain_id}, but the RPC serves chain {served}"
    );
    Ok(())
}

/// Each native ID in `entries` once, refusing a repeat. `label` names the
/// venue's identifier in an error, such as `KURU2 market address`.
pub(crate) fn listed_once<T: PartialEq + std::fmt::Debug>(
    label: &str,
    entries: Vec<T>,
) -> Result<Vec<T>> {
    let mut seen: Vec<T> = Vec::with_capacity(entries.len());
    for entry in entries {
        ensure!(!seen.contains(&entry), "{label} {entry:?} is listed twice");
        seen.push(entry);
    }
    Ok(seen)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_env::with_env;

    #[test]
    fn a_recorder_lists_one_chain() {
        assert_eq!(listed_chain("UNIV4", &[143, 143]).unwrap(), 143);
        let error = listed_chain("UNIV4", &[143, 10143]).unwrap_err();
        assert!(error.to_string().contains("one recorder"), "{error}");
        assert!(listed_chain("UNIV4", &[]).is_err());
    }

    /// Each supported chain picks its own RPC env vars and falls back to its
    /// configured default HTTP RPC; unknown chain IDs are refused.
    #[test]
    fn a_chain_reads_its_own_rpc() {
        for chain_id in [1, 56, 143, 196, 999, 4663, 8453, 9745, 42161, 99901] {
            assert!(chain_rpc(chain_id, 1).is_ok(), "chain {chain_id}");
        }
        with_env(
            &[
                ("ETHEREUM_RPC_URL", Some("https://eth.example.com/key")),
                ("BSC_RPC_URL", Some("https://bsc.example.com/key")),
                ("XLAYER_RPC_URL", Some("https://xlayer.example.com/key")),
                ("HYPEREVM_RPC_URL", Some("https://hyperevm.example.com/key")),
                (
                    "ROBINHOOD_RPC_URL",
                    Some("https://robinhood.example.com/key"),
                ),
                ("BASE_RPC_URL", Some("https://base.example.com/key")),
                ("PLASMA_RPC_URL", Some("https://plasma.example.com/key")),
                ("ARBITRUM_RPC_URL", Some("https://arb.example.com/key")),
                ("ELYSIUM_RPC_URL", Some("https://elysium.example.com/key")),
                (
                    "ELYSIUM_RPC_WEBSOCKET_URL",
                    Some("wss://elysium.example.com/key"),
                ),
            ],
            || {
                for chain_id in [1, 56, 143, 196, 999, 4663, 8453, 9745, 42161, 99901] {
                    assert!(chain_rpc(chain_id, 1).is_ok(), "env chain {chain_id}");
                }
            },
        );
        let Err(error) = chain_rpc(999_999, 1) else {
            panic!("unknown chain has no RPC configured");
        };
        assert!(
            error.to_string().contains("no RPC is configured"),
            "{error}"
        );
    }

    /// The fake chain serves Monad mainnet.
    #[test]
    fn an_rpc_serving_another_chain_is_refused() {
        let chain = crate::onchain::test_chain::FakeChain::new(1, 0, 10).serve();
        let rpc = EvmRpcClient::new(chain, None, 5).unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        assert!(runtime.block_on(ensure_rpc_chain(&rpc, 143)).is_ok());
        let error = runtime.block_on(ensure_rpc_chain(&rpc, 10143)).unwrap_err();
        assert!(error.to_string().contains("serves chain 143"), "{error}");
    }

    #[test]
    fn a_bounded_backfill_resolves_at_its_range() {
        for (start, end, expected) in [
            (None, None, Some(ResolveAt::Latest)),
            (Some("10"), None, Some(ResolveAt::Latest)),
            (
                Some("10"),
                Some("20"),
                Some(ResolveAt::Range { start: 10, end: 20 }),
            ),
            (None, Some("20"), None),
        ] {
            with_env(&[("START_BLOCK", start), ("END_BLOCK", end)], || {
                assert_eq!(ResolveAt::from_env().ok(), expected, "{start:?} {end:?}");
            });
        }
    }

    /// A market missing at the range's start is read at its end.
    #[test]
    fn a_market_deployed_inside_the_range_resolves_at_its_end() {
        let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let at = ResolveAt::Range { start: 10, end: 20 };
        let resolved = runtime.block_on(at.resolve(&rpc, "market", |views| async move {
            match views.block.as_str() {
                Some("0xa") => Err("no market".to_owned()),
                Some(block) => Ok(block.to_owned()),
                None => unreachable!(),
            }
        }));
        assert_eq!(resolved.unwrap(), "0x14");
        let error = runtime
            .block_on(at.resolve(&rpc, "market", |_| async {
                Err::<(), _>("no market".to_owned())
            }))
            .unwrap_err();
        assert!(error.to_string().contains("END_BLOCK 20"), "{error}");
    }
}
