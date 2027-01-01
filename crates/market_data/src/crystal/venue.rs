//! Crystal as an [`OnchainVenue`] for the shared recorder engine.
//!
//! One book per market, keyed by order with raw on-chain sizes, feeds both the
//! archive (incremental events and exact snapshots) and the live feed. The book
//! is seeded and, once per window, checked by walking the contract's on-chain
//! FIFO order queues ([`super::seed`]); a mismatch is logged and the walk wins.
use super::decode::address_topic;
use super::event_book::{fill_topic, orders_topic};
use super::normalize::{CrystalBlockContext, CrystalBookState};
use super::order_events::decode_log;
use super::seed::{
    MAX_SEED_WALK_ORDERS, MAX_VERIFY_WALK_ORDERS, SeedOrder, WalkedBook, seed_orders,
};
use super::store::{
    INCREMENTAL, SNAPSHOT, StoredSide, StoredSnapshot, StoredSnapshotOrder, read_snapshot_file,
    snapshot_partition_root, to_stored_event,
};
use super::{CrystalConfig, CrystalMarket};
use crate::avro_files::discover_avro_files_at_or_before;
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64};
use crate::onchain::source::{STATE_LAG_DELAYS, retry_state_lag};
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, HeldMarkets, MarketKey, OnchainVenue, Seed,
    SeedBlock, block_is_recent_for_verify,
};
use anyhow::{Context, Result};
use apache_avro::types::Value as AvroValue;
use monte_core::Side;
use monte_engine::MarketDataUpdate;
use serde_json::{Value as JsonValue, json};
use std::path::Path;

pub(crate) struct CrystalVenue {
    config: CrystalConfig,
    rpc: EvmRpcClient,
    markets: Vec<MarketKey>,
    /// Market address topic (lowercase) for each market index.
    topics: Vec<String>,
}

/// Every configured market's book, in config order.
#[derive(Clone)]
pub(crate) struct CrystalState {
    books: Vec<CrystalBookState>,
}

impl CrystalVenue {
    pub(crate) fn new(config: CrystalConfig, rpc: EvmRpcClient) -> Self {
        let markets = config
            .markets
            .iter()
            .map(|market| MarketKey {
                dir: market.address.to_ascii_lowercase(),
                instrument: market.instrument(),
                symbol: market.symbol.clone(),
                definition: None,
            })
            .collect();
        let topics = config
            .markets
            .iter()
            .map(|market| address_topic(&market.address).to_ascii_lowercase())
            .collect();
        Self {
            config,
            rpc,
            markets,
            topics,
        }
    }

    /// Write each market's resolved definition, in market order, into its
    /// segments' headers.
    pub(crate) fn with_definitions(mut self, definitions: Vec<String>) -> Self {
        for (market, definition) in self.markets.iter_mut().zip(definitions) {
            market.definition = Some(definition);
        }
        self
    }

    /// Walk one market's resting orders at block `hash`, capped at `max_orders`
    /// FIFO nodes total.
    async fn walk_one(
        &self,
        market: &CrystalMarket,
        hash: &str,
        max_orders: usize,
    ) -> Result<WalkedBook> {
        let walk = || seed_orders(&self.rpc, &self.config, market, hash, max_orders);
        retry_state_lag(walk, &STATE_LAG_DELAYS).await
    }

    /// Each market's newest archived snapshot block, which is how far
    /// recording got for it, in market order; `None` for a market with
    /// nothing archived. Markets snapshot together, but a writer stopped
    /// partway through publishing a window leaves some a window ahead.
    /// Snapshot rows carry the block's hash, so the walk can pin to it
    /// without another lookup.
    fn archived_frontiers(&self, root: &Path) -> Result<Vec<Option<(u64, String)>>> {
        let mut frontiers = Vec::with_capacity(self.markets.len());
        for market in &self.markets {
            let partition = snapshot_partition_root(root, &market.dir);
            let files = discover_avro_files_at_or_before(&partition, i64::MAX)?;
            let snapshot = match files.first() {
                Some(path) => read_snapshot_file(path)?.into_iter().next_back(),
                None => None,
            };
            frontiers.push(match snapshot {
                Some(snapshot) => {
                    Some((u64::try_from(snapshot.block_number)?, snapshot.block_hash))
                }
                None => None,
            });
        }
        Ok(frontiers)
    }

    async fn seed_frontiers(
        &self,
        frontiers: Vec<Option<(u64, String)>>,
    ) -> Result<Option<Seed<CrystalState>>> {
        let Some((oldest, oldest_hash)) =
            frontiers.iter().flatten().min_by_key(|(n, _)| *n).cloned()
        else {
            return Ok(None);
        };
        let mut books = Vec::with_capacity(self.config.markets.len());
        let mut ahead = Vec::new();
        for (index, (market, frontier)) in self.config.markets.iter().zip(frontiers).enumerate() {
            let (number, hash) = frontier.unwrap_or_else(|| (oldest, oldest_hash.clone()));
            if number > oldest {
                ahead.push((index, number));
            }
            let walk = self.walk_one(market, &hash, MAX_SEED_WALK_ORDERS).await?;
            books.push(CrystalBookState::from_orders(market.clone(), &walk.orders));
        }
        Ok(Some(Seed {
            at: SeedBlock::At(oldest),
            state: CrystalState { books },
            ahead,
        }))
    }
}

fn maker_of(log: &RpcLog) -> String {
    log.topics
        .get(2)
        .map(|topic| format!("0x{}", &topic[topic.len().saturating_sub(40)..]))
        .unwrap_or_default()
}

fn stored_side(side: Side) -> StoredSide {
    match side {
        Side::Buy => StoredSide::Buy,
        Side::Sell => StoredSide::Sell,
    }
}

fn sorted(orders: &[SeedOrder]) -> Vec<(bool, u128, u128, u128)> {
    let mut keys: Vec<_> = orders
        .iter()
        .map(|order| {
            (
                order.side == Side::Sell,
                order.price_raw,
                order.order_id,
                order.size_raw,
            )
        })
        .collect();
    keys.sort();
    keys
}

/// Filter `local` orders to the tick ranges actually scanned by a bounded
/// `walk`: bids at or above `walk.bid_min_tick` (or all bids if the chain has
/// none) and asks at or below `walk.ask_max_tick` (or all asks if the chain
/// has none). Orders whose price fails `rules.tick` are kept so corrupt local
/// prices are always flagged.
fn orders_in_walk_range(local: &[SeedOrder], walk: &WalkedBook) -> Vec<SeedOrder> {
    local
        .iter()
        .filter(|order| {
            let Ok(tick) = walk.rules.tick(order.price_raw) else {
                return true;
            };
            match order.side {
                Side::Buy => walk.bid_min_tick.is_none_or(|min| tick >= min),
                Side::Sell => walk.ask_max_tick.is_none_or(|max| tick <= max),
            }
        })
        .cloned()
        .collect()
}

impl OnchainVenue for CrystalVenue {
    type State = CrystalState;

    fn exchange(&self) -> &'static str {
        "CRYSTAL"
    }

    fn market_type(&self) -> &'static str {
        "spot"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "crystal",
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

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    fn log_filters(&self) -> Vec<JsonValue> {
        vec![json!({
            "address": self.config.router_address,
            "topics": [[orders_topic(), fill_topic()], self.topics],
        })]
    }

    fn empty_state(&self) -> CrystalState {
        let books = self
            .config
            .markets
            .iter()
            .cloned()
            .map(CrystalBookState::new)
            .collect();
        CrystalState { books }
    }

    /// Crystal keeps its book on chain, so recovery is a walk rather than a
    /// read of the archive. A bounded backfill walks every market at the
    /// block before its start. Resuming live recording walks each market at
    /// its own newest archived snapshot block (see
    /// [`Self::archived_frontiers`]), and a market with nothing archived at
    /// the oldest of them, where recording resumes.
    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<CrystalState>>> {
        let frontiers = match at {
            Some(at) => vec![Some((at.number, at.hash.clone())); self.markets.len()],
            None => self.archived_frontiers(root)?,
        };
        self.seed_frontiers(frontiers).await
    }

    async fn seed_backfill_resume(
        &self,
        _root: &Path,
        window_before: &BlockRef,
        requested: &BlockRef,
        archived: &[bool],
    ) -> Result<Option<Seed<CrystalState>>> {
        let frontiers = archived
            .iter()
            .map(|&has_archive| {
                Some(if has_archive {
                    (window_before.number, window_before.hash.clone())
                } else {
                    (requested.number, requested.hash.clone())
                })
            })
            .collect();
        self.seed_frontiers(frontiers).await
    }

    fn apply_block(
        &mut self,
        state: &mut CrystalState,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for log in logs {
            let topic = log.topics.get(1).map(|topic| topic.to_ascii_lowercase());
            let Some(index) = self
                .topics
                .iter()
                .position(|t| Some(t) == topic.as_ref())
                .filter(|index| !held.contains(*index))
            else {
                continue;
            };
            let ctx = CrystalBlockContext {
                timestamp_ns: block.timestamp_ns as u64,
                block_number: block.number,
                transaction_index: Some(parse_hex_u64(&log.transaction_index)?),
                log_index: parse_hex_u64(&log.log_index)?,
                transaction_hash: Some(log.transaction_hash.clone()),
            };
            let maker = maker_of(log);
            let value = json!({"topics": log.topics, "data": log.data});
            for event in decode_log(&value)? {
                let row = apache_avro::to_value(to_stored_event(&event, &ctx, &maker))?;
                output.rows.push((index, row));
                for update in state.books[index].apply_decoded(event, &ctx, &maker) {
                    output.live.push((index, update));
                }
            }
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &CrystalState,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        let orders = state.books[market]
            .orders()
            .into_iter()
            .map(|order| StoredSnapshotOrder {
                side: stored_side(order.side),
                price_raw: order.price_raw.to_string(),
                order_id: order.order_id.to_string(),
                size_raw: order.size_raw.to_string(),
            })
            .collect();
        let snapshot = StoredSnapshot {
            snapshot_timestamp_ns: timestamp_ns,
            block_number: i64::try_from(at.number)?,
            block_hash: at.hash.clone(),
            orders,
            received_timestamp_ns: None,
        };
        apache_avro::to_value(snapshot)
            .context("failed to encode Crystal snapshot")
            .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &CrystalState,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let snapshot = state.books[market].book_snapshot(timestamp_ns as u64);
        Some(MarketDataUpdate::crystal_order_book_snapshot(snapshot))
    }

    /// Compare each market's walked price range with the chain. Old blocks are
    /// skipped, checks run concurrently across markets, and a failed check is
    /// logged rather than stopping recording.
    async fn verify(
        &self,
        state: &mut CrystalState,
        at: &BlockRef,
    ) -> Result<super::super::onchain::VerifyOutcome> {
        if !block_is_recent_for_verify(at) {
            return Ok(Default::default());
        }
        let checks = self
            .config
            .markets
            .iter()
            .map(|market| self.walk_one(market, &at.hash, MAX_VERIFY_WALK_ORDERS));
        let results = futures_util::future::join_all(checks).await;
        let mut outcome = super::super::onchain::VerifyOutcome::default();
        for ((market, book), result) in self
            .config
            .markets
            .iter()
            .zip(&mut state.books)
            .zip(results)
        {
            match result {
                Ok(walk) => {
                    let local = orders_in_walk_range(&book.orders(), &walk);
                    if sorted(&local) != sorted(&walk.orders) {
                        eprintln!(
                            "Crystal {}: book differs from the chain after block {}; reseeding \
                             from the walk",
                            market.symbol, at.number
                        );
                        *book = CrystalBookState::from_orders(market.clone(), &walk.orders);
                        outcome.state_changed = true;
                    }
                }
                Err(error) => eprintln!(
                    "Crystal {}: verify after block {} failed: {error:#}",
                    market.symbol, at.number
                ),
            }
        }
        Ok(outcome)
    }
}

#[cfg(test)]
#[path = "venue_tests.rs"]
mod tests;
