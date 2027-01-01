//! Uniswap v3 as a [`ClmmProtocol`]: what it differs in from v4.
//!
//! Each v3 pool is its own contract, which logs its own events and keeps its
//! own state. A host lists pool addresses; each must be a pool of Uniswap's
//! factory on the chain.
use super::Univ3Market;
use super::chain::read_pool as read_pool_state;
use super::events::{PoolEvent, decode};
use super::store::{
    INCREMENTAL, SNAPSHOT, StoredEvent, StoredSnapshot, from_stored_event, from_stored_snapshot,
    to_stored_event, to_stored_snapshot,
};
use crate::clmm::address_pool::{self, RecordedPool};
use crate::clmm::pool::PoolState;
use crate::clmm::venue::{ClmmPool, ClmmProtocol, check_expected_instrument};
use crate::clmm::{ClmmMarket, EventContext, PoolChange};
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::onchain::resolve::ResolveAt;
use anyhow::Result;
use apache_avro::Schema;
use monte_venues::univ3::definition::{self, MarketDefinition};
use serde_json::Value as JsonValue;

pub(crate) struct Univ3;

impl ClmmPool for Univ3Market {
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
        Univ3Market::clmm(self)
    }
}

impl ClmmProtocol for Univ3 {
    const VENUE: &'static str = definition::VENUE;
    const ROOT_DIR: &'static str = "univ3";

    type Market = Univ3Market;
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

    /// Each pool is checked against its factory (or the chain's default Uniswap
    /// v3 factory) and resolved from its own views.
    async fn resolve(
        rpc: &EvmRpcClient,
        at: ResolveAt,
        chain_id: u64,
        entries: Vec<RecordedPool>,
    ) -> Result<Vec<MarketDefinition>> {
        let default_factory = monte_venues::univ3::factory(chain_id);
        let addresses = RecordedPool::addresses(Self::VENUE, &entries)?;
        let mut definitions = Vec::with_capacity(addresses.len());
        for (entry, address) in entries.iter().zip(&addresses) {
            let factory = entry.factory(Self::VENUE, address, &default_factory)?;
            let address = address.as_str();
            let factory_ref = factory.as_str();
            let what = format!("UNIV3 pool {address}");
            let def = at
                .resolve(rpc, &what, move |views| async move {
                    definition::fetch_definition(&views, chain_id, factory_ref, address).await
                })
                .await?;
            check_expected_instrument(
                "UNIV3",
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

    fn market(definition: &MarketDefinition) -> Result<Univ3Market> {
        Univ3Market::from_definition(definition)
    }

    /// One filter for every listed pool's events.
    fn log_filters(pools: &[Univ3Market]) -> Vec<JsonValue> {
        address_pool::log_filters(pools.iter().map(|pool| pool.pool_address.as_str()))
    }

    fn pool_of(pools: &[Univ3Market], log: &RpcLog) -> Option<usize> {
        address_pool::pool_of(pools.iter().map(|pool| pool.pool_address.as_str()), log)
    }

    fn decode(log: &RpcLog) -> Result<Option<PoolEvent>> {
        decode(&log.topics, &log.data)
    }

    fn change(event: &PoolEvent) -> Result<PoolChange> {
        event.change()
    }

    fn to_row(event: &PoolEvent, ctx: &EventContext) -> StoredEvent {
        to_stored_event(event, ctx)
    }

    fn from_row(row: &StoredEvent) -> Result<(PoolEvent, EventContext)> {
        from_stored_event(row)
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
        pool: &Univ3Market,
        block: &JsonValue,
        half_width: Option<i32>,
    ) -> Result<PoolState> {
        read_pool_state(rpc, pool, block, half_width).await
    }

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
}

#[cfg(test)]
#[path = "venue_tests.rs"]
mod tests;
