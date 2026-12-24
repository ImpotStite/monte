//! Bounded backfill logs and headers over MIP-16 (`eth_queryLogs`,
//! `eth_queryBlocks`).
use super::BlockRef;
use super::source::{
    BLOCK_CACHE_LIMIT, LogSource, MAX_CONCURRENT_LOG_REQUESTS, RpcLogSource, log_position,
};
use crate::evm_rpc::{EvmRpcClient, RpcLog, hex_seconds_to_ns, parse_hex_u64, to_hex_quantity};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, TryStreamExt};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value as JsonValue, json};
use std::collections::HashMap;

const LOG_FIELDS: &[&str] = &[
    "address",
    "blockNumber",
    "transactionHash",
    "transactionIndex",
    "logIndex",
    "topics",
    "data",
];
const BLOCK_FIELDS: &[&str] = &["number", "hash", "timestamp"];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page<T> {
    /// The selected objects, keyed by object type.
    data: HashMap<String, Vec<T>>,
    /// Last block the page covers.
    cursor_block: Cursor,
}

#[derive(Deserialize)]
struct Cursor {
    number: String,
}

#[derive(Deserialize)]
struct Header {
    number: String,
    hash: String,
    timestamp: String,
}

/// Logs and headers over MIP-16. A header no prefetch covered comes from
/// [`RpcLogSource`], which also holds the header cache.
pub(crate) struct Mip16LogSource {
    rpc: EvmRpcClient,
    headers: RpcLogSource,
}

impl Mip16LogSource {
    pub(crate) fn new(rpc: EvmRpcClient) -> Self {
        Self {
            headers: RpcLogSource::new(rpc.clone()),
            rpc,
        }
    }

    /// Every `kind` object `method` selects in `[from, to]`. The server may end
    /// a page at any block, so request from the block after its cursor until
    /// the cursor reaches `to`. A backfill reads only finalized blocks, so pages
    /// cannot straddle a reorg.
    async fn query<T: DeserializeOwned>(
        &self,
        method: &str,
        kind: &str,
        fields: &[&str],
        filter: &JsonValue,
        mut from: u64,
        to: u64,
    ) -> Result<Vec<T>> {
        let mut objects = Vec::new();
        while from <= to {
            let request = json!([{
                "fromBlock": to_hex_quantity(from),
                "toBlock": to_hex_quantity(to),
                "filter": filter,
                "fields": {kind: fields},
            }]);
            let mut page: Page<T> = self
                .rpc
                .rpc(method, request)
                .await
                .with_context(|| format!("{method} failed for blocks {from}..={to}"))?;
            let cursor = parse_hex_u64(&page.cursor_block.number)?;
            ensure!(
                (from..=to).contains(&cursor),
                "{method} returned cursorBlock {cursor} for blocks {from}..={to}"
            );
            objects.extend(
                page.data
                    .remove(kind)
                    .with_context(|| format!("{method} returned no {kind}"))?,
            );
            from = cursor + 1;
        }
        Ok(objects)
    }
}

impl LogSource for Mip16LogSource {
    /// The server sizes the pages, so `BATCH_BLOCKS` does not apply. A batch
    /// only bounds memory: it is the most headers the cache can hold.
    fn batch_blocks(&self, _configured: u64) -> u64 {
        BLOCK_CACHE_LIMIT as u64
    }

    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        let requests = filters
            .iter()
            .map(|filter| self.query("eth_queryLogs", "logs", LOG_FIELDS, filter, from, to));
        let mut logs: Vec<RpcLog> = futures_util::stream::iter(requests)
            .buffer_unordered(MAX_CONCURRENT_LOG_REQUESTS)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .collect();
        logs.sort_by_key(log_position);
        Ok(logs)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        self.headers.block(number).await
    }

    async fn prefetch_blocks(&self, from: u64, to: u64) -> Result<()> {
        // A range that cannot fit would evict itself as it loads.
        if to.saturating_sub(from) as usize >= BLOCK_CACHE_LIMIT
            || (from..=to).all(|number| self.cached_block(number).is_some())
        {
            return Ok(());
        }
        let headers: Vec<Header> = self
            .query(
                "eth_queryBlocks",
                "blocks",
                BLOCK_FIELDS,
                &json!({}),
                from,
                to,
            )
            .await?;
        for header in headers {
            self.remember_block(BlockRef {
                number: parse_hex_u64(&header.number)?,
                timestamp_ns: hex_seconds_to_ns(&header.timestamp)?,
                hash: header.hash,
            });
        }
        Ok(())
    }

    fn remember_block(&self, block: BlockRef) {
        self.headers.remember_block(block);
    }

    fn cached_block(&self, number: u64) -> Option<BlockRef> {
        self.headers.cached_block(number)
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_chain::{FakeChain, MIP16_PAGE_BLOCKS};
    use super::*;

    fn log(address: &str, block: u64, index: u64) -> JsonValue {
        json!({
            "address": address,
            "blockNumber": to_hex_quantity(block),
            "transactionHash": "0x01",
            "transactionIndex": "0x0",
            "logIndex": to_hex_quantity(index),
            "topics": [],
            "data": "0x",
        })
    }

    fn source(logs: Vec<JsonValue>) -> Mip16LogSource {
        let mut chain = FakeChain::new(100, 1_000, 10_000);
        chain.logs = logs;
        Mip16LogSource::new(EvmRpcClient::new(chain.serve(), None, 5).unwrap())
    }

    #[tokio::test]
    async fn logs_follow_the_cursor_and_merge_filters_in_chain_order() {
        let page = MIP16_PAGE_BLOCKS;
        let last = 100 + 2 * page;
        let source = source(vec![
            log("0xa", 99, 0),
            log("0xa", 100, 1),
            log("0xa", 100 + page - 1, 0),
            log("0xa", 100 + page, 0),
            log("0xa", last, 0),
            log("0xa", last + 1, 0),
            log("0xb", 100, 0),
            log("0xb", 100 + page, 1),
            log("0xc", 100, 2),
        ]);

        let logs = source
            .logs(
                &[json!({"address": "0xa"}), json!({"address": "0xb"})],
                100,
                last,
            )
            .await
            .unwrap();

        let got: Vec<_> = logs
            .iter()
            .map(|log| {
                let (block, _, index) = log_position(log);
                (log.address.as_deref().unwrap(), block, index)
            })
            .collect();
        assert_eq!(
            got,
            [
                ("0xb", 100, 0),
                ("0xa", 100, 1),
                ("0xa", 100 + page - 1, 0),
                ("0xa", 100 + page, 0),
                ("0xb", 100 + page, 1),
                ("0xa", last, 0),
            ]
        );
    }

    #[tokio::test]
    async fn prefetch_caches_every_header_of_a_full_batch() {
        let source = source(Vec::new());
        let last = 100 + source.batch_blocks(100) - 1;

        source.prefetch_blocks(100, last).await.unwrap();

        for number in 100..=last {
            let block = source.cached_block(number).expect("header is cached");
            assert_eq!(block.number, number);
            assert_eq!(block.timestamp_ns, (900 + number as i64) * 1_000_000_000);
        }
        assert!(source.cached_block(last + 1).is_none());
    }
}
