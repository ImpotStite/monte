//! Uniswap v4 as a [`ClmmProtocol`]: what it differs in from v3.
//!
//! Every v4 pool lives in one contract, the pool manager, which logs every
//! pool's events with the pool ID in a topic and keeps every pool's state in
//! its storage. A host lists each pool's key with its pool ID: the ID is the
//! key's hash and nothing on chain maps it back, so the key is checked
//! against the ID rather than searched for.
use super::Univ4Market;
use super::chain::read_pool as read_pool_state;
use super::events::{
    PoolEvent, decode, modify_liquidity_topic, protocol_fee_updated_topic, swap_topic,
};
use super::store::{
    INCREMENTAL, SNAPSHOT, StoredEvent, StoredSnapshot, from_stored_event, from_stored_snapshot,
    to_stored_event, to_stored_snapshot,
};
use crate::clmm::pool::PoolState;
use crate::clmm::venue::{
    ClmmPool, ClmmProtocol, check_expected_instrument, deserialize_non_null_string,
};
use crate::clmm::{ClmmMarket, EventContext, PoolChange};
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::onchain::resolve::{ResolveAt, listed_once};
use anyhow::{Result, anyhow};
use apache_avro::Schema;
use monte_venues::evm::hex::{address_hex, parse_address, parse_contract_address};
use monte_venues::univ4::PoolKey;
use monte_venues::univ4::definition::{self, MarketDefinition};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::collections::BTreeMap;

pub(crate) struct Univ4;

/// One entry of the recorded instruments file: a chain, a pool ID on it, and
/// the pool's key, which must hash to the ID. The instrument ID comes from
/// the naming rule in `monte_venues::univ4::definition`, never from the
/// host. An optional `pool_manager_address` overrides the chain's default pool
/// manager, and an optional `expected_instrument` asserts the resolved
/// instrument ID at startup and refuses to record if it disagrees.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordedPool {
    chain_id: u64,
    pool_id: String,
    currency0: String,
    currency1: String,
    fee: u32,
    tick_spacing: i32,
    hooks: String,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pool_manager_address: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    expected_instrument: Option<String>,
}

impl RecordedPool {
    /// The pool's key, refused unless it hashes to the listed pool ID.
    fn key(&self) -> Result<PoolKey> {
        let address = |field: &str, value: &str| {
            parse_address(value)
                .map_err(|error| anyhow!("UNIV4 pool {} {field} {value:?}: {error}", self.pool_id))
        };
        let key = PoolKey {
            currency0: address("currency0", &self.currency0)?,
            currency1: address("currency1", &self.currency1)?,
            fee: self.fee,
            tick_spacing: self.tick_spacing,
            hooks: address("hooks", &self.hooks)?,
        };
        key.ensure_id(&self.pool_id)
            .map_err(|error| anyhow!(error))?;
        Ok(key)
    }
}

impl ClmmPool for Univ4Market {
    fn chain_id(&self) -> u64 {
        self.chain_id
    }
    fn dir(&self) -> &str {
        &self.pool_id
    }

    fn instrument(&self) -> &str {
        &self.instrument
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn clmm(&self) -> ClmmMarket {
        Univ4Market::clmm(self)
    }
}

impl ClmmProtocol for Univ4 {
    const VENUE: &'static str = definition::VENUE;
    const ROOT_DIR: &'static str = "univ4";

    type Market = Univ4Market;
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

    /// Each pool's listed key is checked against its pool ID, then the pool
    /// is resolved on the pool manager (`pool_manager_address` override or the
    /// chain's default pool manager).
    async fn resolve(
        rpc: &EvmRpcClient,
        at: ResolveAt,
        chain_id: u64,
        entries: Vec<RecordedPool>,
    ) -> Result<Vec<MarketDefinition>> {
        let default_manager = monte_venues::univ4::pool_manager(chain_id).ok();
        listed_once(
            "UNIV4 pool ID",
            entries
                .iter()
                .map(|entry| entry.pool_id.to_ascii_lowercase())
                .collect(),
        )?;
        let keys = entries
            .iter()
            .map(RecordedPool::key)
            .collect::<Result<Vec<_>>>()?;
        let mut definitions = Vec::with_capacity(keys.len());
        for (entry, key) in entries.iter().zip(&keys) {
            let pool_id = key.id_hex();
            let manager: String = match entry.pool_manager_address.as_deref() {
                Some(override_addr) => {
                    let parsed = parse_contract_address(override_addr).map_err(|error| {
                        anyhow!("UNIV4 pool {pool_id} pool_manager_address: {error}")
                    })?;
                    address_hex(&parsed)
                }
                None => default_manager
                    .ok_or_else(|| {
                        anyhow!(monte_venues::univ4::pool_manager(chain_id).unwrap_err())
                    })?
                    .to_owned(),
            };
            let manager_ref = manager.as_str();
            let what = format!("UNIV4 pool {pool_id}");
            let def = at
                .resolve(rpc, &what, move |views| async move {
                    definition::fetch_definition(&views, chain_id, manager_ref, key).await
                })
                .await?;
            check_expected_instrument(
                "UNIV4",
                &pool_id,
                &def.instrument,
                entry.expected_instrument.as_deref(),
            )?;
            definitions.push(def);
        }
        Ok(definitions)
    }

    fn definition_names(definition: &MarketDefinition) -> (String, String) {
        (definition.instrument.clone(), definition.pool_id.clone())
    }

    fn market(definition: &MarketDefinition) -> Result<Univ4Market> {
        Univ4Market::from_definition(definition)
    }

    /// One filter per pool manager, for the events of its listed pools.
    fn log_filters(pools: &[Univ4Market]) -> Vec<JsonValue> {
        let mut by_manager: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for pool in pools {
            by_manager
                .entry(pool.pool_manager.as_str())
                .or_default()
                .push(pool.pool_id.as_str());
        }
        let topics = [
            swap_topic(),
            modify_liquidity_topic(),
            protocol_fee_updated_topic(),
        ];
        by_manager
            .into_iter()
            .map(|(manager, pools)| json!({"address": manager, "topics": [topics, pools]}))
            .collect()
    }

    /// By the pool manager address and pool ID topic.
    fn pool_of(pools: &[Univ4Market], log: &RpcLog) -> Option<usize> {
        let address = log.address.as_deref()?;
        let topic = log.topics.get(1)?;
        pools.iter().position(|pool| {
            pool.pool_manager.eq_ignore_ascii_case(address)
                && pool.pool_id.eq_ignore_ascii_case(topic)
        })
    }

    fn decode(log: &RpcLog) -> Result<Option<PoolEvent>> {
        decode(&log.topics, &log.data)
    }

    fn change(event: &PoolEvent) -> Result<PoolChange> {
        Ok(event.change())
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
        pool: &Univ4Market,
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
