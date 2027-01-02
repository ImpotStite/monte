//! Pendle V2 AMM pools as an [`OnchainVenue`] for the shared recorder engine.
//!
//! When a pool records both `PT` and `YT`, each half gets its own archive
//! directory (`<market>_pt`, `<market>_yt`) and canonical `MarketKey`, while
//! `PendleVenue` shares logs by market and state reads by market and router.

use super::PendleMarket;
use super::book::PendlePoolBook;
use super::chain::read_pool_state;
use super::events::{
    correlate_pool_block_logs, market_burn_topic, market_mint_topic, market_swap_topic,
    market_update_implied_rate_topic, yt_burn_topic, yt_mint_topic, yt_new_interest_index_topic,
};
use super::math::PendlePoolState;
use super::store::{INCREMENTAL, SNAPSHOT, StoredSnapshot, to_stored_event, to_stored_snapshot};
use crate::avro_files::discover_avro_files_at_or_before;
use crate::events::{BookLoss, LostReason};
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::onchain::source::{STATE_LAG_DELAYS, retry_state_lag};
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, HeldMarkets, MarketKey, OnchainVenue, Seed,
    SeedBlock, SeedTarget, VerifyOutcome, block_is_recent_for_verify,
};
use anyhow::{Context, Result};
use apache_avro::types::Value as AvroValue;
use monte_engine::MarketDataUpdate;
use monte_venues::pendle::definition::VENUE;
use serde_json::{Value as JsonValue, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub(crate) const ROOT_DIR: &str = "pendle";

pub(crate) fn incremental_root(root: &Path, market: &PendleMarket) -> PathBuf {
    root.join(ROOT_DIR)
        .join(market.chain_id.to_string())
        .join("incremental")
        .join(&market.dir)
}

pub(crate) fn snapshot_root(root: &Path, market: &PendleMarket) -> PathBuf {
    root.join(ROOT_DIR)
        .join(market.chain_id.to_string())
        .join("snapshot")
        .join(&market.dir)
}

pub(crate) fn read_snapshots(path: &Path) -> Result<Vec<StoredSnapshot>> {
    crate::avro_decode::read_all(path)
        .with_context(|| format!("invalid {VENUE} snapshot {}", path.display()))
}

fn at_block(number: u64) -> JsonValue {
    json!(format!("0x{number:x}"))
}

#[derive(Clone)]
pub(crate) struct PendleStates {
    books: Vec<PendlePoolBook>,
    held: Vec<bool>,
}

impl PendleStates {
    fn from_books(books: Vec<PendlePoolBook>, held: Vec<bool>) -> Self {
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
    pub(crate) fn new(books: Vec<PendlePoolBook>) -> Self {
        let len = books.len();
        Self::from_books(books, vec![false; len])
    }

    #[cfg(test)]
    pub(crate) fn books(&self) -> &[PendlePoolBook] {
        &self.books
    }
}

pub(crate) struct PendleVenue {
    chain_id: u64,
    pools: Vec<PendleMarket>,
    rpc: EvmRpcClient,
    markets: Vec<MarketKey>,
    follow: bool,
}

impl PendleVenue {
    pub(crate) fn new(
        chain_id: u64,
        pools: Vec<PendleMarket>,
        definitions: Vec<String>,
        rpc: EvmRpcClient,
        follow: bool,
    ) -> Self {
        let markets = pools
            .iter()
            .zip(definitions)
            .map(|(pool, definition)| MarketKey {
                dir: pool.dir.clone(),
                instrument: pool.instrument.clone(),
                symbol: pool.symbol.clone(),
                definition: Some(definition),
            })
            .collect();
        Self {
            chain_id,
            pools,
            rpc,
            markets,
            follow,
        }
    }

    async fn read_unique_pool(
        &self,
        pool: &PendleMarket,
        number: u64,
        retry_lag: bool,
    ) -> Result<PendlePoolState> {
        let block = at_block(number);
        retry_state_lag(
            || {
                read_pool_state(
                    &self.rpc,
                    &pool.market_address,
                    &pool.router_address,
                    &pool.yt_address,
                    &block,
                )
            },
            if retry_lag { &STATE_LAG_DELAYS } else { &[] },
        )
        .await
        .with_context(|| {
            format!(
                "reading {VENUE} {} ({}) at block {number}",
                pool.instrument, pool.market_address
            )
        })
    }

    fn archived_frontiers(&self, root: &Path) -> Result<Vec<Option<u64>>> {
        let mut frontiers = Vec::with_capacity(self.pools.len());
        for pool in &self.pools {
            let dir = snapshot_root(root, pool);
            let files = discover_avro_files_at_or_before(&dir, i64::MAX)?;
            let mut newest: Option<u64> = None;
            for path in files {
                if let Some(snapshot) = read_snapshots(&path)?.into_iter().next_back() {
                    let block = u64::try_from(snapshot.block_number)?;
                    newest = Some(newest.map_or(block, |prev| prev.max(block)));
                    break;
                }
            }
            frontiers.push(newest);
        }
        Ok(frontiers)
    }

    fn apply_block_inner(
        &mut self,
        state: &mut PendleStates,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
        emit_rows: bool,
    ) -> Result<BlockOutput> {
        let timestamp_ns = u64::try_from(block.timestamp_ns)?;
        let mut output = BlockOutput::default();

        // Group active market indices by `market_address` so paired PT/YT
        // books correlate logs and encode Avro rows once per pool.
        let mut by_pool: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (index, pool) in self.pools.iter().enumerate() {
            if !held.contains(index) && !state.is_held(index) {
                by_pool
                    .entry(pool.market_address.as_str())
                    .or_default()
                    .push(index);
            }
        }

        for indices in by_pool.into_values() {
            let rep = &self.pools[indices[0]];
            // From maturity on, the first index call settles YT interest even
            // when the index has not moved. Archive every one.
            let current_py_index = if timestamp_ns >= rep.expiry * 1_000_000_000 {
                0
            } else {
                state.books[indices[0]].pool().py_index
            };
            let events = match correlate_pool_block_logs(
                &rep.market_address,
                &rep.yt_address,
                block.number,
                timestamp_ns,
                logs,
                current_py_index,
            ) {
                Ok(events) => events,
                Err(err) if !self.follow || !block_is_recent_for_verify(block) => {
                    return Err(err).with_context(|| {
                        format!("decoding {} at block {}", rep.instrument, block.number)
                    });
                }
                Err(err) => {
                    for &index in &indices {
                        BookLoss::other(
                            LostReason::ApplyFailed,
                            format!("decoding block {}: {err:#}", block.number),
                        )
                        .log(
                            ROOT_DIR,
                            None,
                            &self.pools[index].symbol,
                            None,
                        );
                        state.hold(index);
                    }
                    continue;
                }
            };
            for (event, ctx) in events {
                let encoded_row = if emit_rows {
                    let stored = to_stored_event(&event, &ctx)?;
                    Some(apache_avro::to_value(stored)?)
                } else {
                    None
                };
                for &index in &indices {
                    if state.is_held(index) {
                        continue;
                    }
                    match state.books[index].apply(&event, &ctx) {
                        Ok(updates) => {
                            if let Some(row) = &encoded_row {
                                output.rows.push((index, row.clone()));
                            }
                            output
                                .live
                                .extend(updates.into_iter().map(|update| (index, update)));
                        }
                        Err(err) if !self.follow || !block_is_recent_for_verify(block) => {
                            return Err(err).with_context(|| {
                                format!(
                                    "applying {} at block {} log {}",
                                    self.pools[index].instrument, block.number, ctx.log_index
                                )
                            });
                        }
                        Err(err) => {
                            BookLoss::other(
                                LostReason::ApplyFailed,
                                format!("block {} log {}: {err:#}", block.number, ctx.log_index),
                            )
                            .log(
                                ROOT_DIR,
                                None,
                                &self.pools[index].symbol,
                                None,
                            );
                            state.hold(index);
                        }
                    }
                }
            }
        }
        Ok(output)
    }
}

impl OnchainVenue for PendleVenue {
    type State = PendleStates;

    fn exchange(&self) -> &'static str {
        VENUE
    }

    fn market_type(&self) -> &'static str {
        "spot"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: ROOT_DIR,
            incremental: DatasetSpec {
                name: "incremental",
                schema: &INCREMENTAL,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &SNAPSHOT,
            },
        }
    }

    fn archive_category(&self) -> Option<String> {
        Some(self.chain_id.to_string())
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    fn log_filters(&self) -> Vec<JsonValue> {
        let markets: Vec<&str> = self
            .pools
            .iter()
            .map(|p| p.market_address.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let yts: Vec<&str> = self
            .pools
            .iter()
            .map(|p| p.yt_address.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        vec![
            json!({
                "address": markets,
                "topics": [[
                    market_swap_topic(),
                    market_mint_topic(),
                    market_burn_topic(),
                    market_update_implied_rate_topic(),
                ]],
            }),
            json!({
                "address": yts,
                "topics": [[
                    yt_mint_topic(),
                    yt_burn_topic(),
                    yt_new_interest_index_topic(),
                ]],
            }),
        ]
    }

    fn empty_state(&self) -> PendleStates {
        let books = self
            .pools
            .iter()
            .map(|pool| PendlePoolBook::new(pool.book_market(), PendlePoolState::empty(), 0))
            .collect();
        PendleStates::from_books(books, vec![false; self.pools.len()])
    }

    async fn seed(
        &self,
        root: &Path,
        target: SeedTarget<'_>,
    ) -> Result<Option<Seed<PendleStates>>> {
        // Deduplicate both block timestamps and pool state reads across paired PT/YT instruments.
        let mut block_ts_cache: BTreeMap<u64, u64> = BTreeMap::new();
        let mut frontiers = match target {
            SeedTarget::At(at) => {
                block_ts_cache.insert(at.number, u64::try_from(at.timestamp_ns)?);
                vec![Some(at.number); self.pools.len()]
            }
            SeedTarget::ResumeOr(_) => self.archived_frontiers(root)?,
        };
        if !frontiers.is_empty() && frontiers.iter().all(Option::is_none) {
            let fallback = target.block();
            let number = target.finalized_block_number(&self.rpc).await?;
            eprintln!(
                "{VENUE}: nothing archived; seeding pools at block {} to start from {}",
                number,
                number + 1
            );
            if number == fallback.number {
                block_ts_cache.insert(number, u64::try_from(fallback.timestamp_ns)?);
            }
            frontiers = vec![Some(number); self.pools.len()];
        }
        let Some(oldest) = frontiers.iter().flatten().min().copied() else {
            return Ok(None);
        };
        let mut pool_state_cache: BTreeMap<_, PendlePoolState> = BTreeMap::new();

        let mut books = Vec::with_capacity(self.pools.len());
        let held = vec![false; self.pools.len()];
        let mut ahead = Vec::new();

        for (index, (pool, frontier)) in self.pools.iter().zip(frontiers).enumerate() {
            let number = frontier.unwrap_or(oldest);
            if number > oldest {
                ahead.push((index, number));
            }
            let ts_ns = match block_ts_cache.get(&number) {
                Some(&ts) => ts,
                None => {
                    let info = self.rpc.block_info(number).await?;
                    let ts = u64::try_from(info.timestamp_ns)?;
                    block_ts_cache.insert(number, ts);
                    ts
                }
            };
            let cache_key = (&pool.market_address, &pool.router_address, number);
            let pool_state = match pool_state_cache.get(&cache_key) {
                Some(cached) => cached.clone(),
                None => {
                    let fetched = self.read_unique_pool(pool, number, true).await?;
                    pool_state_cache.insert(cache_key, fetched.clone());
                    fetched
                }
            };
            books.push(PendlePoolBook::new(pool.book_market(), pool_state, ts_ns));
        }

        Ok(Some(Seed {
            at: SeedBlock::At(oldest),
            state: PendleStates::from_books(books, held),
            ahead,
        }))
    }

    fn apply_block(
        &mut self,
        state: &mut PendleStates,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        self.apply_block_inner(state, block, logs, held, true)
    }

    fn apply_block_live(
        &mut self,
        state: &mut PendleStates,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<Vec<(usize, MarketDataUpdate)>> {
        Ok(self
            .apply_block_inner(state, block, logs, &HeldMarkets::default(), false)?
            .live)
    }

    fn snapshot(
        &self,
        state: &PendleStates,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        if state.is_held(market) {
            return Ok(None);
        }
        let snapshot = to_stored_snapshot(
            state.books[market].pool(),
            timestamp_ns,
            at.number,
            &at.hash,
        )?;
        apache_avro::to_value(snapshot)
            .with_context(|| format!("failed to encode a {VENUE} snapshot"))
            .map(Some)
    }

    fn live_boundary(
        &self,
        state: &mut PendleStates,
        timestamp_ns: i64,
        first_block: u64,
    ) -> Vec<(usize, MarketDataUpdate)> {
        let Ok(ts) = u64::try_from(timestamp_ns) else {
            return Vec::new();
        };
        let mut updates = Vec::new();
        for (index, book) in state.books.iter_mut().enumerate() {
            if !state.held[index]
                && let Some(update) = book.refresh(book.pool().clone(), ts, first_block)
            {
                updates.push((index, update));
            }
        }
        updates
    }

    fn live_snapshot(
        &self,
        state: &PendleStates,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        if state.is_held(market) {
            return None;
        }
        let ts = u64::try_from(timestamp_ns).ok()?;
        let snapshot = state.books[market].book_snapshot(ts);
        Some(MarketDataUpdate::recorder_book_snapshot(snapshot))
    }

    fn live_scalars(
        &self,
        state: &PendleStates,
        market: usize,
        timestamp_ns: i64,
    ) -> Vec<MarketDataUpdate> {
        let Ok(timestamp_ns) = u64::try_from(timestamp_ns) else {
            return Vec::new();
        };
        Vec::from_iter(state.books[market].index_update(timestamp_ns))
    }

    /// Reconcile each unique pool against `readState(router)` + `YT.pyIndexCurrent()`.
    ///
    /// Runs both live (full reserve + dynamic fee + `pyIndex` check and held-pool
    /// recovery) and on historical backfill windows (refreshing `pyIndex` and
    /// router fee overrides when the RPC serves archive state, logging gracefully
    /// if a pruned RPC rejects historical calls).
    async fn verify(&self, state: &mut PendleStates, at: &BlockRef) -> Result<VerifyOutcome> {
        let timestamp_ns =
            u64::try_from(at.timestamp_ns).context("negative verify block timestamp")?;
        let recent = self.follow && block_is_recent_for_verify(at);
        let mut outcome = VerifyOutcome::default();

        // The router determines the fee returned by readState.
        let mut by_pool: BTreeMap<_, Vec<usize>> = BTreeMap::new();
        for (index, pool) in self.pools.iter().enumerate() {
            if recent || !state.is_held(index) {
                by_pool
                    .entry((&pool.market_address, &pool.router_address))
                    .or_default()
                    .push(index);
            }
        }
        let groups: Vec<Vec<usize>> = by_pool.into_values().collect();
        // Pruned historical state cannot catch up. Retrying one such read
        // would exhaust the shared verification deadline for every pool.
        let reads = groups
            .iter()
            .map(|indices| self.read_unique_pool(&self.pools[indices[0]], at.number, recent));
        let results = futures_util::future::join_all(reads).await;

        for (indices, result) in groups.into_iter().zip(results) {
            let rep = &self.pools[indices[0]];
            let chain_state = match result {
                Ok(chain_state) => chain_state,
                Err(error) => {
                    eprintln!(
                        "{VENUE} {}: verify after block {} failed: {error:#}",
                        rep.market_address, at.number
                    );
                    continue;
                }
            };
            for index in indices {
                let pool = &self.pools[index];
                let was_held = state.is_held(index);
                let current = state.books[index].pool();
                let dynamic_changed = current.py_index != chain_state.py_index
                    || current.ln_fee_rate_root != chain_state.ln_fee_rate_root
                    || current.reserve_fee_percent != chain_state.reserve_fee_percent;
                let core_differs = current.total_pt != chain_state.total_pt
                    || current.total_sy != chain_state.total_sy
                    || current.total_lp != chain_state.total_lp
                    || current.last_ln_implied_rate != chain_state.last_ln_implied_rate
                    || current.scalar_root != chain_state.scalar_root
                    || current.expiry != chain_state.expiry;

                // On historical backfill (`!recent`), keep reserve replay exact
                // and only refresh out-of-band `pyIndex` / router fee overrides.
                let repaired = if was_held || (recent && core_differs) {
                    if was_held {
                        // Its loss was logged when it was held.
                        eprintln!(
                            "{VENUE} {}: restoring pool from chain after block {}",
                            pool.instrument, at.number
                        );
                    } else {
                        BookLoss::other(
                            LostReason::SnapshotMismatch,
                            format!(
                                "the pool's state differs from the chain's after block {}",
                                at.number
                            ),
                        )
                        .log(ROOT_DIR, None, &pool.symbol, None);
                    }
                    chain_state.clone()
                } else if dynamic_changed {
                    PendlePoolState {
                        py_index: chain_state.py_index,
                        ln_fee_rate_root: chain_state.ln_fee_rate_root,
                        reserve_fee_percent: chain_state.reserve_fee_percent,
                        ..current.clone()
                    }
                } else {
                    continue;
                };
                let updates = state.books[index].reconcile(repaired, timestamp_ns, at.number);
                outcome
                    .updates
                    .extend(updates.into_iter().map(|update| (index, update)));
                state.held[index] = false;
                outcome.state_changed = true;
            }
        }
        Ok(outcome)
    }
}
