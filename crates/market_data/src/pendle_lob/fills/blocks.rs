//! Hash-bound fill and index scans. A successful empty range query on a
//! lagging replica cannot be verified by a header read on another replica.
use super::{
    BlockHeader, EvmRpcClient, JsonValue, RpcLog, VENUE, fetch_block_header, parse_hex_u64,
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde_json::json;
use std::collections::BTreeMap;

// Bound outstanding requests on catch-up without serializing every block.
const IN_FLIGHT: usize = 8;

pub(super) async fn headers(
    rpc: &EvmRpcClient,
    chain_id: u64,
    from: u64,
    to: u64,
    expected_parent: Option<&str>,
    expected_hash: Option<&str>,
) -> Result<BTreeMap<u64, BlockHeader>> {
    let headers: BTreeMap<_, _> = stream::iter(from..=to)
        .map(|number| async move {
            let header = fetch_block_header(rpc, chain_id, &format!("0x{number:x}"))
                .await?
                .with_context(|| format!("{VENUE} chain {chain_id} missing block {number}"))?;
            ensure!(
                header.number == number,
                "{VENUE} chain {chain_id} wrong header for {number}"
            );
            Ok::<_, anyhow::Error>((number, header))
        })
        .buffered(IN_FLIGHT)
        .try_collect()
        .await?;
    // The ancestor probe and this scan may have hit different replicas.
    // Validate the boundary before a fill can enter the deduplicator.
    if let Some(parent) = expected_parent {
        ensure!(
            headers[&from].parent_hash == parent,
            "{VENUE} chain {chain_id} block {from} does not extend the retained chain"
        );
    }
    for (parent, child) in headers.values().zip(headers.values().skip(1)) {
        ensure!(
            parent.hash == child.parent_hash,
            "{VENUE} chain {chain_id} inconsistent parent at {}",
            child.number
        );
    }
    if let Some(expected) = expected_hash {
        ensure!(
            headers[&to].hash == expected,
            "{VENUE} chain {chain_id} block {to} changed during scan"
        );
    }
    Ok(headers)
}

pub(super) async fn logs(
    rpc: &EvmRpcClient,
    chain_id: u64,
    headers: &BTreeMap<u64, BlockHeader>,
    range: std::ops::RangeInclusive<u64>,
    filter: JsonValue,
) -> Result<Vec<RpcLog>> {
    let batches: Vec<Vec<RpcLog>> = stream::iter(range)
        .map(|number| {
            let mut filter = filter.clone();
            let hash = &headers[&number].hash;
            filter["blockHash"] = json!(hash);
            async move {
                let logs: Vec<RpcLog> = rpc
                    .rpc("eth_getLogs", json!([filter]))
                    .await
                    .with_context(|| {
                        format!("{VENUE} chain {chain_id} eth_getLogs block {number} ({hash})")
                    })?;
                for log in &logs {
                    ensure!(
                        log.removed != Some(true)
                            && parse_hex_u64(&log.block_number)? == number
                            && log
                                .block_hash
                                .as_deref()
                                .is_none_or(|h| h.eq_ignore_ascii_case(hash)),
                        "{VENUE} chain {chain_id} log disagrees with block {number} ({hash})"
                    );
                }
                Ok::<_, anyhow::Error>(logs)
            }
        })
        .buffered(IN_FLIGHT)
        .try_collect()
        .await?;
    Ok(batches.into_iter().flatten().collect())
}
