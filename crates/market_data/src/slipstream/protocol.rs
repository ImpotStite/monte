//! Slipstream as a [`ClmmProtocol`]: factory `getPool(token0, token1, int24)`
//! resolution, chain-specific storage slots (6/16/17/18 on Base, 6/13/14/15 on
//! Elysium) + `fee()` / `unstakedFee()`, and inverted-book support, sharing
//! `Swap`/`Mint`/`Burn` event decoding with [`crate::univ3`].
use super::SlipstreamMarket;
use super::chain::{read_fees as read_pool_fees, read_pool as read_pool_state};
use super::store::{
    INCREMENTAL, SNAPSHOT, StoredSnapshot, from_stored_row, from_stored_snapshot, to_stored_row,
    to_stored_snapshot,
};
use crate::clmm::address_pool::{self, RecordedPool};
use crate::clmm::pool::PoolState;
use crate::clmm::venue::{ClmmPool, ClmmProtocol, check_expected_instrument};
use crate::clmm::{ClmmMarket, EventContext, PoolChange};
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::onchain::resolve::ResolveAt;
use crate::univ3::events::{PoolEvent, decode};
use crate::univ3::store::StoredEvent;
use anyhow::{Result, anyhow};
use apache_avro::Schema;
use monte_venues::slipstream::definition::{self, MarketDefinition};
use serde_json::Value as JsonValue;

pub(crate) struct Slipstream;

impl ClmmPool for SlipstreamMarket {
    fn chain_id(&self) -> u64 {
        self.chain_id
    }

    fn dir(&self) -> &str {
        &self.pool_address
    }

    fn instrument(&self) -> &str {
        &self.instrument
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn clmm(&self) -> ClmmMarket {
        SlipstreamMarket::clmm(self)
    }
}

impl ClmmProtocol for Slipstream {
    const VENUE: &'static str = definition::VENUE;
    const ROOT_DIR: &'static str = "slipstream";

    type Market = SlipstreamMarket;
    type Entry = RecordedPool;
    type Definition = MarketDefinition;
    type Event = PoolEvent;
    type Row = StoredEvent;
    type Snapshot = StoredSnapshot;

    fn incremental_schema() -> &'static Schema {
        &INCREMENTAL
    }

    fn snapshot_schema() -> &'static Schema {
        &SNAPSHOT
    }

    fn entry_chain(entry: &RecordedPool) -> u64 {
        entry.chain_id
    }

    async fn resolve(
        rpc: &EvmRpcClient,
        at: ResolveAt,
        chain_id: u64,
        entries: Vec<RecordedPool>,
    ) -> Result<Vec<MarketDefinition>> {
        monte_venues::slipstream::storage(chain_id).map_err(|err| anyhow!(err))?;
        let default_factory = monte_venues::slipstream::factory(chain_id);
        let addresses = RecordedPool::addresses(Self::VENUE, &entries)?;
        let mut definitions = Vec::with_capacity(addresses.len());
        for (entry, address) in entries.iter().zip(&addresses) {
            let factory = entry.factory(Self::VENUE, address, &default_factory)?;
            let address = address.as_str();
            let factory_ref = factory.as_str();
            let what = format!("SLIPSTREAM pool {address}");
            let def = at
                .resolve(rpc, &what, move |views| async move {
                    definition::fetch_definition(&views, chain_id, factory_ref, address).await
                })
                .await?;
            check_expected_instrument(
                "SLIPSTREAM",
                address,
                &def.instrument,
                entry.expected_instrument.as_deref(),
            )?;
            definitions.push(def);
        }
        Ok(definitions)
    }

    fn definition_names(definition: &MarketDefinition) -> (String, String) {
        (
            definition.instrument.clone(),
            definition.pool_address.clone(),
        )
    }

    fn market(definition: &MarketDefinition) -> Result<SlipstreamMarket> {
        SlipstreamMarket::from_definition(definition)
    }

    fn log_filters(pools: &[SlipstreamMarket]) -> Vec<JsonValue> {
        address_pool::log_filters(pools.iter().map(|pool| pool.pool_address.as_str()))
    }

    fn pool_of(pools: &[SlipstreamMarket], log: &RpcLog) -> Option<usize> {
        address_pool::pool_of(pools.iter().map(|pool| pool.pool_address.as_str()), log)
    }

    fn decode(log: &RpcLog) -> Result<Option<PoolEvent>> {
        decode(&log.topics, &log.data)
    }

    fn change(event: &PoolEvent) -> Result<PoolChange> {
        event.change()
    }

    fn to_row(event: &PoolEvent, ctx: &EventContext) -> StoredEvent {
        to_stored_row(event, ctx)
    }

    fn from_row(row: &StoredEvent) -> Result<(PoolEvent, EventContext)> {
        from_stored_row(row)
    }

    fn row_timestamp_ns(row: &StoredEvent) -> i64 {
        row.timestamp_ns
    }

    fn row_received_timestamp_ns(row: &StoredEvent) -> Option<i64> {
        row.received_timestamp_ns
    }

    fn row_block(row: &StoredEvent) -> i64 {
        row.block_number
    }

    fn row_log_index(row: &StoredEvent) -> i64 {
        row.log_index
    }

    async fn read_pool(
        rpc: &EvmRpcClient,
        pool: &SlipstreamMarket,
        block: &JsonValue,
        half_width: Option<i32>,
    ) -> Result<PoolState> {
        read_pool_state(rpc, pool, block, half_width).await
    }

    const HAS_DYNAMIC_FEES: bool = true;

    fn to_snapshot(
        pool: &PoolState,
        timestamp_ns: i64,
        block_number: u64,
        block_hash: &str,
    ) -> Result<StoredSnapshot> {
        to_stored_snapshot(pool, timestamp_ns, block_number, block_hash)
    }

    fn from_snapshot(snapshot: &StoredSnapshot) -> Result<PoolState> {
        from_stored_snapshot(snapshot)
    }

    fn snapshot_block(snapshot: &StoredSnapshot) -> i64 {
        snapshot.block_number
    }

    fn snapshot_timestamp_ns(snapshot: &StoredSnapshot) -> i64 {
        snapshot.snapshot_timestamp_ns
    }
    fn snapshot_received_timestamp_ns(snapshot: &StoredSnapshot) -> Option<i64> {
        snapshot.received_timestamp_ns
    }

    async fn read_fees(
        rpc: &EvmRpcClient,
        pool: &SlipstreamMarket,
        block: &JsonValue,
    ) -> Result<Option<(u32, u32)>> {
        read_pool_fees(rpc, &pool.pool_address, block)
            .await
            .map(Some)
    }
}

#[cfg(test)]
#[path = "venue_tests.rs"]
mod tests;
