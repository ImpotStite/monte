//! A concentrated-liquidity protocol's pools as an [`OnchainVenue`] for the
//! shared recorder engine.
//!
//! What a protocol differs in, it says through [`ClmmProtocol`]: which logs to
//! fetch and which pool each is for, how a log decodes and archives, and how a
//! pool's state is read from the chain. Everything else is the same for v3
//! and v4 and lives here: each pool's state is read from the chain to seed it
//! and, once per window, to check it; between those it follows the pool's
//! events. A mismatch at a check is logged and the chain wins. The archive
//! holds the events as logged and each pool's whole state every minute; the
//! live stream carries the book [`PoolBook`] draws.
use super::book::{DEPTH_TICKS, PoolBook};
use super::pool::PoolState;
use super::{ClmmMarket, EventContext, PoolChange};
use crate::avro_files::discover_avro_files_at_or_before;
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64};
use crate::onchain::resolve::ResolveAt;
use crate::onchain::source::{STATE_LAG_DELAYS, retry_state_lag};
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, HeldMarkets, MarketKey, OnchainVenue, Seed,
    SeedBlock, VerifyOutcome, block_is_recent_for_verify,
};
use anyhow::{Context, Result};
use apache_avro::Schema;
use apache_avro::types::Value as AvroValue;
use monte_engine::MarketDataUpdate;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value as JsonValue, json};
use std::path::{Path, PathBuf};

/// One pool, as recording and replay read it.
pub(crate) trait ClmmPool: Clone {
    /// EVM chain ID of the pool (used in the archive path `<root_dir>/<chain_id>/...`).
    fn chain_id(&self) -> u64;
    /// The pool's market directory in the archive: its address or ID.
    fn dir(&self) -> &str;
    /// `<VENUE>.<symbol>`.
    fn instrument(&self) -> &str;
    fn symbol(&self) -> &str;
    /// The pool as its book is drawn.
    fn clmm(&self) -> ClmmMarket;
}

/// What a concentrated-liquidity protocol differs in.
pub(crate) trait ClmmProtocol: 'static {
    /// The venue: the instrument ID prefix, and the live feed's exchange.
    const VENUE: &'static str;
    /// The archive's directory under `MARKET_DATA_ROOT`.
    const ROOT_DIR: &'static str;

    type Market: ClmmPool;
    /// One entry of the recorded instruments file.
    type Entry: DeserializeOwned;
    /// A pool's market definition, as segment headers carry it.
    type Definition: Serialize + DeserializeOwned;
    /// A decoded event.
    type Event;
    /// An archived event row.
    type Row: Clone + Send + Serialize + DeserializeOwned + 'static;
    /// An archived pool state.
    type Snapshot: Serialize + DeserializeOwned;

    fn incremental_schema() -> &'static Schema;
    fn snapshot_schema() -> &'static Schema;

    /// The chain an entry names.
    fn entry_chain(entry: &Self::Entry) -> u64;
    /// Resolve the pools `entries` name on chain `chain_id`, reading views at
    /// `at`.
    async fn resolve(
        rpc: &EvmRpcClient,
        at: ResolveAt,
        chain_id: u64,
        entries: Vec<Self::Entry>,
    ) -> Result<Vec<Self::Definition>>;
    /// A definition's instrument ID, and the native ID it was resolved from.
    fn definition_names(definition: &Self::Definition) -> (String, String);
    fn market(definition: &Self::Definition) -> Result<Self::Market>;

    /// `eth_getLogs` filters for the events of `pools`.
    fn log_filters(pools: &[Self::Market]) -> Vec<JsonValue>;
    /// Which of `pools` `log` is for.
    fn pool_of(pools: &[Self::Market], log: &RpcLog) -> Option<usize>;
    /// The event `log` carries, or `None` for one the protocol does not record.
    fn decode(log: &RpcLog) -> Result<Option<Self::Event>>;
    /// What the event does to its pool.
    fn change(event: &Self::Event) -> Result<PoolChange>;
    fn to_row(event: &Self::Event, ctx: &EventContext) -> Self::Row;
    fn from_row(row: &Self::Row) -> Result<(Self::Event, EventContext)>;
    fn row_timestamp_ns(row: &Self::Row) -> i64;
    fn row_received_timestamp_ns(row: &Self::Row) -> Option<i64>;
    fn row_block(row: &Self::Row) -> i64;
    fn row_log_index(row: &Self::Row) -> i64;

    /// The pool's state after `block`, from the chain: every initialized tick
    /// when `half_width` is `None`, or only ticks within
    /// `slot0.tick ± half_width` when `Some`.
    async fn read_pool(
        rpc: &EvmRpcClient,
        pool: &Self::Market,
        block: &JsonValue,
        half_width: Option<i32>,
    ) -> Result<PoolState>;
    fn to_snapshot(
        pool: &PoolState,
        timestamp_ns: i64,
        block_number: u64,
        block_hash: &str,
    ) -> Result<Self::Snapshot>;
    fn from_snapshot(snapshot: &Self::Snapshot) -> Result<PoolState>;
    /// Whether this protocol's swap/unstaked fees change dynamically on chain
    /// (requiring boundary `read_fees` during historical backfill and multi-window replay).
    const HAS_DYNAMIC_FEES: bool = false;

    fn snapshot_block(snapshot: &Self::Snapshot) -> i64;
    /// Returns `timestamp_ns` of a snapshot row.
    fn snapshot_timestamp_ns(snapshot: &Self::Snapshot) -> i64;
    fn snapshot_received_timestamp_ns(snapshot: &Self::Snapshot) -> Option<i64>;

    /// Read current `(dynamic_fee_pips, unstaked_fee_pips)` at `block`, when supported.
    async fn read_fees(
        _rpc: &EvmRpcClient,
        _pool: &Self::Market,
        _block: &JsonValue,
    ) -> Result<Option<(u32, u32)>> {
        Ok(None)
    }
}

/// Deserialize an optional non-null string field for recorded instrument entries.
pub(crate) fn deserialize_non_null_string<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde::Deserialize::deserialize(deserializer).map(Some)
}

/// Refuse recording when a host asserts `expected_instrument` and chain resolution disagrees.
pub(crate) fn check_expected_instrument(
    venue: &str,
    native_id: &str,
    resolved: &str,
    expected: Option<&str>,
) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    if expected.is_empty() || expected != expected.trim() {
        anyhow::bail!("{venue} pool {native_id} has invalid expected_instrument {expected:?}");
    }
    if resolved != expected {
        anyhow::bail!(
            "{venue} pool {native_id} resolved to {resolved}, not expected_instrument {expected}"
        );
    }
    Ok(())
}

fn partition_root<P: ClmmProtocol>(root: &Path, dataset: &str, pool: &P::Market) -> PathBuf {
    root.join(P::ROOT_DIR)
        .join(pool.chain_id().to_string())
        .join(dataset)
        .join(pool.dir())
}

fn legacy_partition_root<P: ClmmProtocol>(root: &Path, dataset: &str, pool: &P::Market) -> PathBuf {
    root.join(P::ROOT_DIR).join(dataset).join(pool.dir())
}

pub(crate) fn incremental_root<P: ClmmProtocol>(root: &Path, pool: &P::Market) -> PathBuf {
    partition_root::<P>(root, "incremental", pool)
}

pub(crate) fn snapshot_root<P: ClmmProtocol>(root: &Path, pool: &P::Market) -> PathBuf {
    partition_root::<P>(root, "snapshot", pool)
}

pub(crate) fn legacy_incremental_root<P: ClmmProtocol>(root: &Path, pool: &P::Market) -> PathBuf {
    legacy_partition_root::<P>(root, "incremental", pool)
}

pub(crate) fn legacy_snapshot_root<P: ClmmProtocol>(root: &Path, pool: &P::Market) -> PathBuf {
    legacy_partition_root::<P>(root, "snapshot", pool)
}

/// Every snapshot in the file at `path`.
pub(crate) fn read_snapshots<P: ClmmProtocol>(path: &Path) -> Result<Vec<P::Snapshot>> {
    crate::avro_decode::read_all(path)
        .with_context(|| format!("invalid {} snapshot {}", P::VENUE, path.display()))
}

/// The block number as a block parameter.
pub(crate) fn at_block(number: u64) -> JsonValue {
    json!(format!("0x{number:x}"))
}

pub(crate) struct PoolVenue<P: ClmmProtocol> {
    chain_id: u64,
    pools: Vec<P::Market>,
    rpc: EvmRpcClient,
    markets: Vec<MarketKey>,
}

/// Every pool's book, in the order the pools are listed.
#[derive(Clone)]
pub(crate) struct PoolStates {
    books: Vec<PoolBook>,
    /// Pools held after an error applying a log or resetting from the chain.
    /// Held pools emit no rows, live updates, or snapshots until `verify`
    /// successfully reloads them from the chain.
    held: Vec<bool>,
}

impl PoolStates {
    fn from_books(books: Vec<PoolBook>, held: Vec<bool>) -> Self {
        debug_assert_eq!(books.len(), held.len());
        Self { books, held }
    }

    pub(crate) fn is_held(&self, index: usize) -> bool {
        self.held.get(index).copied().unwrap_or(false)
    }

    fn hold(&mut self, index: usize) {
        if let Some(slot) = self.held.get_mut(index) {
            *slot = true;
        }
    }

    #[cfg(test)]
    pub(crate) fn new(books: Vec<PoolBook>) -> Self {
        let held = vec![false; books.len()];
        Self::from_books(books, held)
    }

    #[cfg(test)]
    pub(crate) fn books(&self) -> &[PoolBook] {
        &self.books
    }

    #[cfg(test)]
    pub(crate) fn books_mut(&mut self) -> &mut [PoolBook] {
        &mut self.books
    }
}

impl<P: ClmmProtocol> PoolVenue<P> {
    /// `definitions` is each pool's market definition as JSON, for its
    /// segments' headers, in the same order as `pools`.
    pub(crate) fn new(
        chain_id: u64,
        pools: Vec<P::Market>,
        definitions: Vec<String>,
        rpc: EvmRpcClient,
    ) -> Self {
        let markets = pools
            .iter()
            .zip(definitions)
            .map(|(pool, definition)| MarketKey {
                dir: pool.dir().to_owned(),
                instrument: pool.instrument().to_owned(),
                symbol: pool.symbol().to_owned(),
                definition: Some(definition),
            })
            .collect();
        Self {
            chain_id,
            pools,
            rpc,
            markets,
        }
    }

    /// One pool's state after block `number`, read from the chain.
    async fn read_one(
        &self,
        pool: &P::Market,
        number: u64,
        half_width: Option<i32>,
    ) -> Result<PoolState> {
        let block = at_block(number);
        retry_state_lag(
            || P::read_pool(&self.rpc, pool, &block, half_width),
            &STATE_LAG_DELAYS,
        )
        .await
        .with_context(|| {
            format!(
                "reading {} {} at block {number}",
                P::VENUE,
                pool.instrument()
            )
        })
    }

    /// Each pool's newest archived snapshot block, which is how far recording
    /// got for it, in pool order; `None` for a pool with nothing archived.
    pub(crate) fn archived_frontiers(&self, root: &Path) -> Result<Vec<Option<u64>>> {
        let mut frontiers = Vec::with_capacity(self.pools.len());
        for pool in &self.pools {
            let mut dirs = vec![snapshot_root::<P>(root, pool)];
            if pool.chain_id() == monte_venues::clmm::MONAD_CHAIN_ID {
                dirs.push(legacy_snapshot_root::<P>(root, pool));
            }
            let mut newest_block: Option<u64> = None;
            for dir in dirs {
                let files = discover_avro_files_at_or_before(&dir, i64::MAX)?;
                for path in files {
                    if let Some(snapshot) = read_snapshots::<P>(&path)?.into_iter().next_back() {
                        let block = u64::try_from(P::snapshot_block(&snapshot))?;
                        newest_block = Some(newest_block.map_or(block, |prev| prev.max(block)));
                        break;
                    }
                }
            }
            frontiers.push(newest_block);
        }
        Ok(frontiers)
    }

    async fn seed_frontiers(
        &self,
        frontiers: Vec<Option<u64>>,
    ) -> Result<Option<Seed<PoolStates>>> {
        let oldest = frontiers.iter().flatten().min().copied();
        let Some(oldest) = oldest else {
            return Ok(None);
        };
        let mut books = Vec::with_capacity(self.pools.len());
        let mut held = vec![false; self.pools.len()];
        let mut ahead = Vec::new();
        for (index, (pool, frontier)) in self.pools.iter().zip(frontiers).enumerate() {
            let number = frontier.unwrap_or(oldest);
            if number > oldest {
                ahead.push((index, number));
            }
            let state = self.read_one(pool, number, None).await?;
            match PoolBook::new(pool.clmm(), state) {
                Ok(book) => books.push(book),
                Err(err) => {
                    eprintln!(
                        "{} {}: holding pool after error seeding at block {number}: {err:#}",
                        P::VENUE,
                        pool.instrument(),
                    );
                    books.push(
                        PoolBook::new(pool.clmm(), PoolState::empty())
                            .expect("an empty pool draws"),
                    );
                    held[index] = true;
                }
            }
        }
        Ok(Some(Seed {
            at: SeedBlock::At(oldest),
            state: PoolStates::from_books(books, held),
            ahead,
        }))
    }

    fn apply_log(
        &self,
        state: &mut PoolStates,
        index: usize,
        block: &BlockRef,
        timestamp_ns: u64,
        log: &RpcLog,
        output: &mut BlockOutput,
    ) -> Result<()> {
        let Some(event) = P::decode(log)? else {
            return Ok(());
        };
        let ctx = EventContext {
            timestamp_ns,
            block_number: block.number,
            transaction_index: parse_hex_u64(&log.transaction_index)?,
            log_index: parse_hex_u64(&log.log_index)?,
            transaction_hash: log.transaction_hash.to_ascii_lowercase(),
        };
        let row = apache_avro::to_value(P::to_row(&event, &ctx))?;
        let change = P::change(&event)?;
        let updates = state.books[index].apply(&change, &ctx)?;
        output.rows.push((index, row));
        output
            .live
            .extend(updates.into_iter().map(|update| (index, update)));
        Ok(())
    }

    pub(crate) fn reconcile_pool(
        pool: &P::Market,
        book: &mut PoolBook,
        chain: PoolState,
        was_held: bool,
        block: u64,
    ) -> bool {
        if !was_held && *book.pool() == chain {
            return false;
        }
        if !was_held {
            eprintln!(
                "{} {}: pool state differs from the chain after block {}; taking the chain's",
                P::VENUE,
                pool.instrument(),
                block
            );
        }
        match book.reset(chain) {
            Ok(()) => {
                if was_held {
                    eprintln!(
                        "{} {}: recovered held pool from the chain after block {}",
                        P::VENUE,
                        pool.instrument(),
                        block
                    );
                }
                false
            }
            Err(err) => {
                eprintln!(
                    "{} {}: holding pool after error resetting from the chain at block {}: {err:#}",
                    P::VENUE,
                    pool.instrument(),
                    block
                );
                true
            }
        }
    }
}

impl<P: ClmmProtocol> OnchainVenue for PoolVenue<P> {
    type State = PoolStates;

    fn exchange(&self) -> &'static str {
        P::VENUE
    }

    fn market_type(&self) -> &'static str {
        "spot"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: P::ROOT_DIR,
            incremental: DatasetSpec {
                name: "incremental",
                schema: P::incremental_schema(),
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: P::snapshot_schema(),
            },
        }
    }

    fn archive_category(&self) -> Option<String> {
        Some(self.chain_id.to_string())
    }

    fn legacy_archive_root(&self, root: &Path) -> Option<PathBuf> {
        (self.chain_id == monte_venues::clmm::MONAD_CHAIN_ID).then(|| root.join(P::ROOT_DIR))
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    fn log_filters(&self) -> Vec<JsonValue> {
        P::log_filters(&self.pools)
    }

    fn empty_state(&self) -> PoolStates {
        let books = self
            .pools
            .iter()
            .map(|pool| {
                PoolBook::new(pool.clmm(), PoolState::empty()).expect("an empty pool draws")
            })
            .collect();
        PoolStates::from_books(books, vec![false; self.pools.len()])
    }

    /// A pool's state is on chain, so recovery reads it there. A bounded
    /// backfill reads every pool at the block before its start. Resuming live
    /// recording reads each pool at its own newest archived snapshot block,
    /// and a pool with nothing archived at the oldest of them. With nothing
    /// archived at all, recording starts at the finalized head.
    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<PoolStates>>> {
        let mut frontiers = match at {
            Some(at) => vec![Some(at.number); self.pools.len()],
            None => self.archived_frontiers(root)?,
        };
        if frontiers.iter().all(Option::is_none) {
            let (head, _) = self.rpc.finalized_head().await?;
            eprintln!(
                "{}: nothing archived; starting from the pools at finalized block {head}",
                P::VENUE
            );
            frontiers = vec![Some(head); self.pools.len()];
        }
        self.seed_frontiers(frontiers).await
    }

    async fn seed_backfill_resume(
        &self,
        _root: &Path,
        window_before: &BlockRef,
        requested: &BlockRef,
        archived: &[bool],
    ) -> Result<Option<Seed<PoolStates>>> {
        let frontiers = archived
            .iter()
            .map(|&has_archive| {
                Some(if has_archive {
                    window_before.number
                } else {
                    requested.number
                })
            })
            .collect();
        self.seed_frontiers(frontiers).await
    }

    fn apply_block(
        &mut self,
        state: &mut PoolStates,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let timestamp_ns = u64::try_from(block.timestamp_ns)?;
        let mut output = BlockOutput::default();
        for log in logs {
            let Some(index) = P::pool_of(&self.pools, log)
                .filter(|index| !held.contains(*index) && !state.is_held(*index))
            else {
                continue;
            };
            if let Err(err) = self.apply_log(state, index, block, timestamp_ns, log, &mut output) {
                eprintln!(
                    "{} {}: holding pool after error in block {} log {}: {err:#}",
                    P::VENUE,
                    self.pools[index].instrument(),
                    block.number,
                    log.log_index,
                );
                state.hold(index);
            }
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &PoolStates,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        if state.is_held(market) {
            return Ok(None);
        }
        let snapshot = P::to_snapshot(
            state.books[market].pool(),
            timestamp_ns,
            at.number,
            &at.hash,
        )?;
        apache_avro::to_value(snapshot)
            .with_context(|| format!("failed to encode a {} snapshot", P::VENUE))
            .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &PoolStates,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        if state.is_held(market) {
            return None;
        }
        let snapshot = state.books[market].book_snapshot(u64::try_from(timestamp_ns).ok()?);
        Some(MarketDataUpdate::recorder_book_snapshot(snapshot))
    }

    /// Compare each active pool's header and `DEPTH_TICKS` window with the
    /// chain. Old blocks are skipped, checks run concurrently across pools,
    /// and a failed check is logged rather than stopping recording. Only a
    /// pool that is held or drifted fetches a full state to reconcile its
    /// book, keeping out-of-window liquidity ticks intact.
    async fn verify(&self, state: &mut PoolStates, at: &BlockRef) -> Result<VerifyOutcome> {
        let timestamp_ns =
            u64::try_from(at.timestamp_ns).context("negative verify block timestamp")?;
        let mut outcome = VerifyOutcome::default();
        if !block_is_recent_for_verify(at) {
            if !P::HAS_DYNAMIC_FEES {
                return Ok(outcome);
            }
            let active: Vec<usize> = (0..self.pools.len())
                .filter(|&index| !state.is_held(index))
                .collect();
            let block = at_block(at.number);
            let checks = active
                .iter()
                .map(|&index| P::read_fees(&self.rpc, &self.pools[index], &block));
            let results = futures_util::future::join_all(checks).await;
            for (index, result) in active.into_iter().zip(results) {
                let pool = &self.pools[index];
                match result {
                    Ok(Some((fee, unstaked))) => {
                        if state.books[index].pool().dynamic_fee_pips != Some(fee) {
                            match state.books[index].set_dynamic_fee_pips(
                                Some(fee),
                                timestamp_ns,
                                at.number,
                            ) {
                                Ok(update) => {
                                    outcome.state_changed = true;
                                    if let Some(update) = update {
                                        outcome.updates.push((index, update));
                                    }
                                }
                                Err(error) => eprintln!(
                                    "{} {}: updating dynamic fee after historical block {} failed: {error:#}",
                                    P::VENUE,
                                    pool.instrument(),
                                    at.number
                                ),
                            }
                        }
                        if state.books[index].pool().unstaked_fee_pips != Some(unstaked) {
                            state.books[index].set_unstaked_fee_pips(Some(unstaked));
                            outcome.state_changed = true;
                        }
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!(
                        "{} {}: verify fee read after historical block {} failed: {error:#}",
                        P::VENUE,
                        pool.instrument(),
                        at.number
                    ),
                }
            }
            return Ok(outcome);
        }
        let mut active = Vec::new();
        let mut needs_full = Vec::new();
        for index in 0..self.pools.len() {
            if state.is_held(index) {
                needs_full.push(index);
            } else {
                active.push(index);
            }
        }
        let checks = active
            .iter()
            .map(|&index| self.read_one(&self.pools[index], at.number, Some(DEPTH_TICKS)));
        let results = futures_util::future::join_all(checks).await;

        for (index, result) in active.into_iter().zip(results) {
            let pool = &self.pools[index];
            match result {
                Ok(chain) => {
                    if chain.dynamic_fee_pips.is_some()
                        && state.books[index].pool().dynamic_fee_pips != chain.dynamic_fee_pips
                    {
                        match state.books[index].set_dynamic_fee_pips(
                            chain.dynamic_fee_pips,
                            timestamp_ns,
                            at.number,
                        ) {
                            Ok(update) => {
                                outcome.state_changed = true;
                                if let Some(update) = update {
                                    outcome.updates.push((index, update));
                                }
                            }
                            Err(error) => {
                                eprintln!(
                                    "{} {}: updating dynamic fee after block {} failed: {error:#}",
                                    P::VENUE,
                                    pool.instrument(),
                                    at.number
                                );
                                needs_full.push(index);
                                continue;
                            }
                        }
                    }
                    if chain.unstaked_fee_pips.is_some()
                        && state.books[index].pool().unstaked_fee_pips != chain.unstaked_fee_pips
                    {
                        state.books[index].set_unstaked_fee_pips(chain.unstaked_fee_pips);
                        outcome.state_changed = true;
                    }
                    if !state.books[index]
                        .pool()
                        .matches_window(&chain, DEPTH_TICKS)
                    {
                        needs_full.push(index);
                    }
                }
                Err(error) => eprintln!(
                    "{} {}: verify after block {} failed: {error:#}",
                    P::VENUE,
                    pool.instrument(),
                    at.number
                ),
            }
        }
        if needs_full.is_empty() {
            return Ok(outcome);
        }
        let repairs = needs_full
            .iter()
            .map(|&index| self.read_one(&self.pools[index], at.number, None));
        let repair_results = futures_util::future::join_all(repairs).await;
        for (index, result) in needs_full.into_iter().zip(repair_results) {
            let pool = &self.pools[index];
            match result {
                Ok(full_chain) => {
                    let was_held = state.is_held(index);
                    let differs = was_held || *state.books[index].pool() != full_chain;
                    state.held[index] = Self::reconcile_pool(
                        pool,
                        &mut state.books[index],
                        full_chain,
                        was_held,
                        at.number,
                    );
                    if !state.held[index] && differs {
                        outcome.state_changed = true;
                    }
                }
                Err(error) => eprintln!(
                    "{} {}: full-state repair after block {} failed: {error:#}",
                    P::VENUE,
                    pool.instrument(),
                    at.number
                ),
            }
        }
        Ok(outcome)
    }
}
