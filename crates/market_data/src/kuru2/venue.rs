//! KURU2 as an [`OnchainVenue`] for the shared recorder engine.
//!
//! One book per market feeds the archive (a row per record, a snapshot every
//! minute) and the live feed. The chain has no per-order book to read, so a
//! restart seeds from the archive's newest snapshot, and a fresh archive must
//! start at the markets' deployment, where an empty book is the truth.
use super::book::Kuru2Book;
use super::chain::l2_book;
use super::events::{MARKET_TOPIC0S, decode_log};
use super::store::{
    INCREMENTAL, ROOT_DIR, SNAPSHOT, StoredSnapshot, newest_snapshot_at_or_before, to_stored_event,
};
use super::{Kuru2Config, Kuru2Market};
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, HeldMarkets, MarketKey, OnchainVenue, Seed,
    SeedBlock, SeedTarget, block_is_recent_for_verify,
};
use anyhow::{Context, Result};
use apache_avro::types::Value as AvroValue;
use monte_engine::MarketDataUpdate;
use serde_json::{Value as JsonValue, json};
use std::path::Path;

/// Levels per side compared with `getL2Book` once per window.
const VERIFY_LEVELS: usize = 10;

pub(crate) struct Kuru2Venue {
    config: Kuru2Config,
    rpc: EvmRpcClient,
    markets: Vec<MarketKey>,
    /// Market address (lowercase) per market index, for matching a log.
    addresses: Vec<String>,
}

/// Every configured market's book, in config order.
#[derive(Clone)]
pub(crate) struct Kuru2State {
    pub(crate) books: Vec<Kuru2Book>,
}

impl Kuru2Venue {
    pub(crate) fn new(config: Kuru2Config, rpc: EvmRpcClient) -> Self {
        let addresses: Vec<String> = config
            .markets
            .iter()
            .map(|market| market.address.to_ascii_lowercase())
            .collect();
        let markets = config
            .markets
            .iter()
            .zip(&addresses)
            .map(|(market, address)| MarketKey {
                dir: address.clone(),
                instrument: market.instrument(),
                symbol: market.symbol.clone(),
                definition: None,
            })
            .collect();
        Self {
            config,
            rpc,
            markets,
            addresses,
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
}

/// `market`'s newest archived snapshot at or before `target_ns`.
fn newest_snapshot(
    root: &Path,
    market: &Kuru2Market,
    target_ns: i64,
) -> Result<Option<StoredSnapshot>> {
    newest_snapshot_at_or_before(root, &market.address.to_ascii_lowercase(), target_ns)
}

/// Every market's book, each from its own newest archived snapshot at or
/// before `target_ns`, and the block each is valid as of (see
/// [`Seed::per_market`]). `None` when nothing is archived.
pub(crate) fn recover(
    root: &Path,
    markets: &[Kuru2Market],
    target_ns: i64,
) -> Result<Option<Seed<Kuru2State>>> {
    let mut books = Vec::with_capacity(markets.len());
    let mut blocks = Vec::with_capacity(markets.len());
    let mut missing = Vec::new();
    for market in markets {
        match newest_snapshot(root, market, target_ns)? {
            Some(snapshot) => {
                let block = u64::try_from(snapshot.block_number)?;
                blocks.push(Some(SeedBlock::At(block)));
                books.push(Kuru2Book::from_snapshot(market.clone(), &snapshot)?);
            }
            None => {
                missing.push(market.symbol.clone());
                blocks.push(None);
                books.push(Kuru2Book::new(market.clone()));
            }
        }
    }
    let seed = Seed::per_market(Kuru2State { books }, &blocks);
    if let Some(Seed {
        at: SeedBlock::At(at),
        ..
    }) = &seed
        && !missing.is_empty()
    {
        // A market added to a running archive. Empty is right only if it was
        // deployed after this point; the window check reports it otherwise.
        eprintln!(
            "KURU2: no archived snapshot for {}; starting their books empty at block {at}",
            missing.join(", ")
        );
    }
    Ok(seed)
}

impl OnchainVenue for Kuru2Venue {
    type State = Kuru2State;

    fn exchange(&self) -> &'static str {
        "KURU2"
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

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    /// One filter for every market, so each fetch is a single `eth_getLogs`
    /// however many markets there are. None at all without markets: an empty
    /// address list would match every contract on the chain.
    fn log_filters(&self) -> Vec<JsonValue> {
        if self.addresses.is_empty() {
            return Vec::new();
        }
        vec![json!({"address": self.addresses, "topics": [MARKET_TOPIC0S]})]
    }

    fn empty_state(&self) -> Kuru2State {
        Kuru2State {
            books: self
                .config
                .markets
                .iter()
                .cloned()
                .map(Kuru2Book::new)
                .collect(),
        }
    }

    async fn seed(&self, root: &Path, target: SeedTarget<'_>) -> Result<Option<Seed<Kuru2State>>> {
        let target_ns = match target {
            SeedTarget::At(at) => at.timestamp_ns,
            SeedTarget::ResumeOr(_) => i64::MAX,
        };
        recover(root, &self.config.markets, target_ns)
    }

    fn apply_block(
        &mut self,
        state: &mut Kuru2State,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for log in logs {
            let Some(address) = log.address.as_deref() else {
                continue;
            };
            let Some(index) = self
                .addresses
                .iter()
                .position(|known| known.eq_ignore_ascii_case(address))
                .filter(|index| !held.contains(*index))
            else {
                continue;
            };
            let records = decode_log(log, block.timestamp_ns).with_context(|| {
                format!(
                    "failed to decode KURU2 log {}:{}",
                    log.transaction_hash, log.log_index
                )
            })?;
            for record in &records {
                output
                    .rows
                    .push((index, apache_avro::to_value(to_stored_event(record))?));
                for update in state.books[index].apply(record) {
                    output.live.push((index, update));
                }
            }
        }
        Ok(output)
    }

    fn apply_block_live(
        &mut self,
        state: &mut Kuru2State,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<Vec<(usize, MarketDataUpdate)>> {
        let mut live = Vec::new();
        for log in logs {
            let Some(address) = log.address.as_deref() else {
                continue;
            };
            let Some(index) = self
                .addresses
                .iter()
                .position(|known| known.eq_ignore_ascii_case(address))
            else {
                continue;
            };
            let records = decode_log(log, block.timestamp_ns).with_context(|| {
                format!(
                    "failed to decode KURU2 log {}:{}",
                    log.transaction_hash, log.log_index
                )
            })?;
            for record in &records {
                for update in state.books[index].apply(record) {
                    live.push((index, update));
                }
            }
        }
        Ok(live)
    }

    fn snapshot(
        &self,
        state: &Kuru2State,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        let snapshot = state.books[market].stored_snapshot(timestamp_ns, at.number, &at.hash);
        apache_avro::to_value(snapshot)
            .context("failed to encode KURU2 snapshot")
            .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &Kuru2State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let snapshot = state.books[market].book_snapshot(timestamp_ns as u64);
        Some(MarketDataUpdate::kuru2_order_book_snapshot(snapshot))
    }

    /// Compare the top of each book with `getL2Book`. The book cannot be
    /// repaired from an aggregate view, so a difference is reported, loudly,
    /// rather than fixed; a failed check never stops recording.
    async fn verify(
        &self,
        state: &mut Kuru2State,
        at: &BlockRef,
    ) -> Result<super::super::onchain::VerifyOutcome> {
        if !block_is_recent_for_verify(at) {
            return Ok(Default::default());
        }
        let checks = state.books.iter().map(|book| {
            let market = book.market();
            async move { l2_book(&self.rpc, market, VERIFY_LEVELS, at.number).await }
        });
        let results = futures_util::future::join_all(checks).await;
        for (book, result) in state.books.iter().zip(results) {
            let market = book.market();
            match result {
                Ok(chain) => {
                    let local = book.top_levels(VERIFY_LEVELS);
                    if local != chain {
                        let detail = format!(
                            "differs from getL2Book after block {}: local {local:?}, chain {chain:?}",
                            at.number
                        );
                        crate::events::book_unrepaired(ROOT_DIR, &market.symbol, &detail);
                    }
                }
                Err(error) => eprintln!(
                    "KURU2 {}: getL2Book check after block {} failed: {error:#}",
                    market.symbol, at.number
                ),
            }
        }
        Ok(Default::default())
    }
}
