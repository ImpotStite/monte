//! A proposed block's logs, read from its receipts.
//!
//! Do not use `eth_getLogs` for a proposed block, by hash or otherwise. A node
//! behind the RPC's load balancer that has not executed the proposal yet
//! answers an unknown block hash with `[]` instead of an error, and `[]` is
//! also the right answer for a block with none of a venue's logs. Probed
//! against mainnet, 6-17% of proposed blocks came back empty that way while
//! holding 20-180 logs. `eth_getBlockReceipts` answers such a node's unknown
//! hash with `null`, and the receipts' blooms together must reproduce the
//! header's `logsBloom`, so a missing or partial answer is seen and retried.
use super::source::log_position;
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// How long a proposed block's receipts may take before the proposed channel
/// gives up on it and takes that block from the finalized path instead.
/// Receipts were in hand 21 ms (p50) and 49 ms (p99) after the head; a
/// finalized head follows about 570 ms after its proposal.
pub(crate) const RECEIPTS_DEADLINE: Duration = Duration::from_millis(300);
/// Pause between attempts at a proposal's receipts.
const RECEIPTS_RETRY: Duration = Duration::from_millis(25);

/// Set once a head without `logsBloom` has been logged.
static UNCHECKED_WARNED: AtomicBool = AtomicBool::new(false);

/// A block as `monadNewHeads` announced it when proposed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProposedBlock {
    pub number: u64,
    pub hash: String,
    pub parent_hash: String,
    pub timestamp_ns: i64,
    /// The header's `logsBloom`; without it the receipts are taken unchecked.
    pub logs_bloom: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    logs: Vec<RpcLog>,
    logs_bloom: String,
}

/// `block`'s logs matching any of `filters`, in chain order, or `None` if
/// complete receipts did not arrive within [`RECEIPTS_DEADLINE`].
pub(crate) async fn fetch(
    rpc: &EvmRpcClient,
    filters: &[JsonValue],
    block: &ProposedBlock,
) -> Result<Option<Vec<RpcLog>>> {
    let attempts = async {
        let mut last_problem = String::new();
        loop {
            let reply = rpc
                .rpc::<Vec<Receipt>>("eth_getBlockReceipts", json!([block.hash]))
                .await;
            match reply.and_then(|receipts| complete_logs(receipts, block)) {
                Ok(logs) => return (Some(logs), last_problem),
                Err(problem) => last_problem = format!("{problem:#}"),
            }
            tokio::time::sleep(RECEIPTS_RETRY).await;
        }
    };
    let logs = match tokio::time::timeout(RECEIPTS_DEADLINE, attempts).await {
        Ok((logs, _)) => logs,
        Err(_) => {
            eprintln!(
                "proposed block {} ({}): no complete receipts within {:?}; taking it from \
                 the finalized path",
                block.number, block.hash, RECEIPTS_DEADLINE
            );
            return Ok(None);
        }
    };
    Ok(logs.map(|logs| select(logs, filters)))
}

/// Every log in `receipts`, once their blooms reproduce the header's.
fn complete_logs(receipts: Vec<Receipt>, block: &ProposedBlock) -> Result<Vec<RpcLog>> {
    if block.logs_bloom.is_none() && !UNCHECKED_WARNED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "proposed block {}: its head carries no logsBloom, so receipts go unchecked until \
             its finalized updates are compared; warned once",
            block.number
        );
    }
    if let Some(expected) = &block.logs_bloom {
        let mut combined = [0u8; 256];
        for receipt in &receipts {
            for (byte, other) in combined.iter_mut().zip(bloom(&receipt.logs_bloom)?) {
                *byte |= other;
            }
        }
        if combined != bloom(expected)? {
            bail!("receipts' blooms do not reproduce the header's logsBloom");
        }
    }
    Ok(receipts
        .into_iter()
        .flat_map(|receipt| receipt.logs)
        .collect())
}

fn bloom(hex_bloom: &str) -> Result<[u8; 256]> {
    let bytes = hex::decode(hex_bloom.trim_start_matches("0x"))
        .with_context(|| format!("invalid logsBloom {hex_bloom}"))?;
    bytes
        .try_into()
        .map_err(|bytes: Vec<u8>| anyhow::anyhow!("logsBloom is {} bytes, not 256", bytes.len()))
}

/// The logs any of `filters` selects, in chain order, as `eth_getLogs` would
/// have returned them.
pub(crate) fn select(logs: Vec<RpcLog>, filters: &[JsonValue]) -> Vec<RpcLog> {
    let mut selected: Vec<RpcLog> = logs
        .into_iter()
        .filter(|log| log.removed != Some(true))
        .filter(|log| filters.iter().any(|filter| matches(filter, log)))
        .collect();
    selected.sort_by_key(log_position);
    selected
}

/// Whether an `eth_getLogs` filter object selects `log`, ignoring its block
/// range. An absent or null `address` or topic matches anything, as does an
/// empty list; hex compares without regard to case.
pub(crate) fn matches(filter: &JsonValue, log: &RpcLog) -> bool {
    let address_ok = match &filter["address"] {
        JsonValue::Null => true,
        JsonValue::Array(any) if any.is_empty() => true,
        wanted => log
            .address
            .as_deref()
            .is_some_and(|address| one_of(wanted, address)),
    };
    if !address_ok {
        return false;
    }
    let Some(topics) = filter["topics"].as_array() else {
        return true;
    };
    topics.iter().enumerate().all(|(position, wanted)| {
        if wanted.is_null() || wanted.as_array().is_some_and(Vec::is_empty) {
            return true;
        }
        log.topics
            .get(position)
            .is_some_and(|topic| one_of(wanted, topic))
    })
}

/// Whether `value` equals `wanted`, a string or a list of strings.
fn one_of(wanted: &JsonValue, value: &str) -> bool {
    match wanted {
        JsonValue::String(one) => one.eq_ignore_ascii_case(value),
        JsonValue::Array(any) => any
            .iter()
            .filter_map(JsonValue::as_str)
            .any(|one| one.eq_ignore_ascii_case(value)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(address: &str, topics: &[&str], tx: u64, index: u64) -> RpcLog {
        RpcLog {
            address: Some(address.to_owned()),
            topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
            data: "0x".into(),
            block_number: "0x5".into(),
            transaction_index: format!("0x{tx:x}"),
            log_index: format!("0x{index:x}"),
            transaction_hash: format!("0xt{tx}"),
            block_hash: None,
            block_timestamp: None,
            removed: None,
            received_timestamp_ns: None,
        }
    }

    #[test]
    fn a_filter_selects_by_address_and_topic_position_regardless_of_case() {
        let filter =
            json!({"address": ["0xAB", "0xcd"], "topics": [["0x01", "0x02"], null, "0xFF"]});
        assert!(matches(
            &filter,
            &log("0xab", &["0x02", "0x99", "0xff"], 0, 0)
        ));
        assert!(!matches(
            &filter,
            &log("0xef", &["0x02", "0x99", "0xff"], 0, 0)
        ));
        assert!(!matches(
            &filter,
            &log("0xcd", &["0x03", "0x99", "0xff"], 0, 0)
        ));
        assert!(
            !matches(&filter, &log("0xcd", &["0x01", "0x99"], 0, 0)),
            "a log with too few topics cannot match a constrained position"
        );
    }

    #[test]
    fn absent_null_and_empty_constraints_match_anything() {
        let any = log("0x01", &["0x02"], 0, 0);
        assert!(matches(&json!({}), &any));
        assert!(matches(&json!({"address": null, "topics": [[]]}), &any));
        assert!(matches(&json!({"address": "0x01"}), &any));
    }

    #[test]
    fn selection_keeps_any_filters_logs_in_chain_order_and_drops_removed_ones() {
        let mut removed = log("0x01", &[], 0, 0);
        removed.removed = Some(true);
        let logs = vec![
            log("0x02", &[], 2, 0),
            log("0x09", &[], 1, 0),
            log("0x01", &[], 1, 1),
            removed,
            log("0x01", &[], 0, 3),
        ];
        let filters = [json!({"address": "0x01"}), json!({"address": "0x02"})];
        let order: Vec<_> = select(logs, &filters)
            .iter()
            .map(|log| (log.transaction_index.clone(), log.log_index.clone()))
            .collect();
        assert_eq!(
            order,
            [("0x0", "0x3"), ("0x1", "0x1"), ("0x2", "0x0")].map(|(a, b)| (a.into(), b.into()))
        );
        assert!(matches(&json!({"address": []}), &log("0x01", &[], 0, 0)));
    }

    fn bloom_hex(set: &[usize]) -> String {
        let mut bytes = [0u8; 256];
        for bit in set {
            bytes[bit / 8] |= 1 << (bit % 8);
        }
        format!("0x{}", hex::encode(bytes))
    }

    fn block(logs_bloom: Option<String>) -> ProposedBlock {
        ProposedBlock {
            number: 5,
            hash: "0x05".into(),
            parent_hash: "0x04".into(),
            timestamp_ns: 0,
            logs_bloom,
        }
    }

    fn receipt(bits: &[usize]) -> Receipt {
        Receipt {
            logs: vec![log("0x01", &[], 0, 0)],
            logs_bloom: bloom_hex(bits),
        }
    }

    /// A node can answer with some receipts missing; only the header's bloom
    /// shows it.
    #[test]
    fn receipts_must_reproduce_the_headers_bloom() {
        let header = Some(bloom_hex(&[3, 700, 2047]));
        let whole = complete_logs(
            vec![receipt(&[3]), receipt(&[700, 2047])],
            &block(header.clone()),
        );
        assert_eq!(whole.unwrap().len(), 2);
        let partial = complete_logs(vec![receipt(&[3])], &block(header));
        assert!(partial.is_err());
        let unchecked = complete_logs(vec![receipt(&[3])], &block(None));
        assert_eq!(
            unchecked.unwrap().len(),
            1,
            "no header bloom, nothing to check"
        );
    }
}
