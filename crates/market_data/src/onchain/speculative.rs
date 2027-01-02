//! The proposed channel: a second live stream, built from proposed blocks.
//!
//! The engine records and publishes finalized blocks only, about 0.57 s
//! (p50) after each block is proposed. The proposed channel publishes each
//! block's updates as soon as its proposal's receipts are in, on
//! `md.<EXCHANGE>.<SYMBOL>.proposed`, beside the finalized `default` channel. A
//! strategy picks one in its `runtime.json` (`onchain_blocks`). Nothing here
//! touches the archive or the `default` channel.
//!
//! It keeps a book of its own: the engine's book as of the last finalized
//! block (the base), with the proposals since applied on top, each one's
//! parent the one before. When a block finalizes:
//!
//! - **It was applied as proposed** (the usual case): nothing is published,
//!   since the channel already carried it. What the channel published for it
//!   must equal what the finalized path did; a difference (receipts that
//!   looked complete but were not) resyncs.
//! - **It was never applied**, because its proposal was missed or its receipts
//!   were late: the channel publishes the finalized path's updates for it, so
//!   the channel is never missing a block, and takes the engine's book.
//! - **A different block was applied at its height**, which happens when a
//!   proposal is abandoned (about once every 2.4 days on mainnet): the
//!   channel **resyncs**. It takes the engine's book, starts a new publisher
//!   session, and publishes a book snapshot of every market, which consumers
//!   re-seed from. Market-list changes resync the same way.
//!
//! What a resync cannot undo is a trade: a consumer has already seen the
//! abandoned block's trades, and no update retracts one.
#[cfg(test)]
use super::HeldMarkets;
use super::engine::Engine;
use super::live::LiveSink;
use super::proposed_logs::ProposedBlock;
use super::source::LogSource;
use super::{BlockRef, MarketKey, OnchainVenue};
use crate::events::{BookLost, LostReason};
use crate::evm_rpc::RpcLog;
use anyhow::Result;
use monte_engine::MarketDataUpdate;
use std::collections::BTreeMap;

/// Heights of proposals kept waiting to apply. Proposals arrive about 2.5 a
/// second and are applied or dropped within one or two, so this only bounds
/// a backlog while finalized blocks stop arriving.
const PENDING_HEIGHTS: usize = 64;

/// Maximum distinct competing proposals retained at a single block height.
const MAX_PENDING_PER_HEIGHT: usize = 16;

/// One packet the finalized path published for a block, kept for the
/// proposed channel to check its own against, or to forward if it never
/// applied that block.
pub(crate) struct Forwarded {
    block: u64,
    exchange: String,
    market_type: String,
    market: MarketKey,
    timestamp_ns: i64,
    received_ns: i64,
    updates: Vec<MarketDataUpdate>,
}

/// The `default` channel's sink while the engine records finalized blocks,
/// keeping a copy of each block's packets after `after`, the proposed
/// channel's base.
pub(crate) struct Tee<'a, S: LiveSink> {
    finalized: &'a mut S,
    after: u64,
    forwarded: Vec<Forwarded>,
}

impl<'a, S: LiveSink> Tee<'a, S> {
    pub(crate) fn new(finalized: &'a mut S, after: u64) -> Self {
        Self {
            finalized,
            after,
            forwarded: Vec::new(),
        }
    }

    pub(crate) fn into_forwarded(self) -> Vec<Forwarded> {
        self.forwarded
    }
}

impl<S: LiveSink> LiveSink for Tee<'_, S> {
    fn publish(
        &mut self,
        exchange: &str,
        market_type: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        self.finalized.publish(
            exchange,
            market_type,
            market,
            timestamp_ns,
            received_ns,
            updates,
        );
    }

    fn publish_block(
        &mut self,
        block: u64,
        exchange: &str,
        market_type: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        if block > self.after {
            self.forwarded.push(Forwarded {
                block,
                exchange: exchange.to_owned(),
                market_type: market_type.to_owned(),
                market: market.clone(),
                timestamp_ns,
                received_ns,
                updates: updates.clone(),
            });
        }
        self.finalized.publish_block(
            block,
            exchange,
            market_type,
            market,
            timestamp_ns,
            received_ns,
            updates,
        );
    }
}

/// A proposal applied to the proposed channel's book.
struct Applied {
    number: u64,
    hash: String,
    timestamp_ns: i64,
    /// What the channel published for it, by market dir, in publish order.
    published: Vec<(String, Vec<MarketDataUpdate>)>,
}

/// The proposed channel's book, once it has started.
struct Book<St> {
    state: St,
    /// The finalized block `state` builds on.
    base: BlockRef,
    /// Proposals applied on top of `base`, consecutive from `base.number + 1`.
    chain: Vec<Applied>,
    /// Market dirs when the book was taken, to notice a list change.
    markets: Vec<String>,
    next_snapshot_ns: i64,
}

pub(crate) struct Speculator<V: OnchainVenue, S: LiveSink> {
    sink: S,
    book: Option<Book<V::State>>,
    /// Proposals not applied yet, by height; competing ones share a height.
    pending: BTreeMap<u64, Vec<ProposedBlock>>,
    snapshot_ns: i64,
    last_received_ns: i64,
    /// Bumped whenever the book is taken from the engine, so logs fetched
    /// before, with the filters of the time, are not applied after.
    generation: u64,
    /// Last finalized `engine.verify_generation()` observed on take/resync.
    last_verify_generation: u64,
}

impl<V: OnchainVenue, S: LiveSink> Speculator<V, S> {
    /// `snapshot_ns` is the interval between book snapshots of every market.
    pub(crate) fn new(sink: S, snapshot_ns: i64) -> Self {
        Self {
            sink,
            book: None,
            pending: BTreeMap::new(),
            snapshot_ns,
            last_received_ns: 0,
            generation: 0,
            last_verify_generation: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn sink(&self) -> &S {
        &self.sink
    }

    /// Start from the engine's book, once it has caught up, with a book
    /// snapshot of every market.
    pub(crate) fn start(&mut self, engine: &Engine<V>) {
        self.take_engine_book(engine);
    }

    /// Bumped on every resync; a fetch started under an older generation is
    /// discarded.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// The finalized block the channel's book builds on: the finalized path
    /// keeps its packets for every block after it.
    pub(crate) fn base(&self) -> u64 {
        self.book.as_ref().map_or(u64::MAX, |book| book.base.number)
    }

    pub(crate) fn on_proposed(&mut self, block: ProposedBlock) {
        if self
            .book
            .as_ref()
            .is_some_and(|book| block.number <= book.base.number)
        {
            return;
        }
        let competing = self.pending.entry(block.number).or_default();
        if !competing
            .iter()
            .any(|seen| seen.hash.eq_ignore_ascii_case(&block.hash))
        {
            if competing.len() >= MAX_PENDING_PER_HEIGHT {
                competing.remove(0);
            }
            competing.push(block);
        }
        while self.pending.len() > PENDING_HEIGHTS {
            self.pending.pop_last();
        }
    }

    /// The pending proposal that extends the book, if one has arrived.
    pub(crate) fn next_fetch(&self) -> Option<ProposedBlock> {
        let book = self.book.as_ref()?;
        let (number, hash) = book
            .chain
            .last()
            .map_or((book.base.number, book.base.hash.as_str()), |tip| {
                (tip.number, tip.hash.as_str())
            });
        self.pending
            .get(&(number + 1))?
            .iter()
            .find(|block| block.parent_hash.eq_ignore_ascii_case(hash))
            .cloned()
    }

    /// Its receipts never arrived in time: the finalized path supplies it.
    pub(crate) fn give_up(&mut self, block: &ProposedBlock) {
        if let Some(competing) = self.pending.get_mut(&block.number) {
            competing.retain(|seen| !seen.hash.eq_ignore_ascii_case(&block.hash));
            if competing.is_empty() {
                self.pending.remove(&block.number);
            }
        }
    }

    /// Handle an explicit notice that a proposed block was abandoned before
    /// finalization. Drops it if still pending; if it was already applied to
    /// the proposed channel's book, resyncs immediately from the engine's
    /// finalized book on a new publisher session.
    pub(crate) fn on_abandoned(&mut self, engine: &Engine<V>, number: u64, hash: &str) {
        if let Some(competing) = self.pending.get_mut(&number) {
            competing.retain(|seen| !seen.hash.eq_ignore_ascii_case(hash));
            if competing.is_empty() {
                self.pending.remove(&number);
            }
        }
        let applied = self.book.as_ref().is_some_and(|book| {
            book.chain
                .iter()
                .any(|entry| entry.number == number && entry.hash.eq_ignore_ascii_case(hash))
        });
        if applied {
            let detail = format!("proposed block {number} ({hash}) was abandoned");
            self.lose_book(engine, LostReason::BlockAbandoned, &detail);
        }
    }

    /// Apply a proposed block's logs, fetched under `generation`, and publish
    /// what they change. A block that no longer extends the book is dropped.
    pub(crate) fn apply_proposed(
        &mut self,
        engine: &mut Engine<V>,
        generation: u64,
        block: ProposedBlock,
        logs: Vec<RpcLog>,
    ) {
        if generation != self.generation || self.next_fetch().as_ref() != Some(&block) {
            return;
        }
        self.give_up(&block);
        if let Err(error) = self.apply(engine.venue_mut(), &block, &logs) {
            let detail = format!("applying proposed block {} failed: {error:#}", block.number);
            self.lose_book(engine, LostReason::ApplyFailed, &detail);
            return;
        }
        self.snapshot_if_due(engine.venue());
    }

    fn apply(&mut self, venue: &mut V, block: &ProposedBlock, logs: &[RpcLog]) -> Result<()> {
        let book = self.book.as_mut().expect("a fetch needs a book");
        let header = BlockRef {
            number: block.number,
            hash: block.hash.clone(),
            timestamp_ns: block.timestamp_ns,
        };
        let mut published = Vec::new();
        // Match the finalized path's aligned boundaries before processing logs.
        // snapshot_if_due advances next_snapshot_ns after this block.
        let mut boundary = book.next_snapshot_ns;
        while boundary <= block.timestamp_ns {
            for (index, update) in venue.live_boundary(&mut book.state, boundary, block.number) {
                let market = &venue.markets()[index];
                published.push((market.dir.clone(), vec![update.clone()]));
                self.sink.publish(
                    venue.exchange(),
                    venue.market_type(),
                    market,
                    boundary,
                    receive_now(&mut self.last_received_ns),
                    vec![update],
                );
            }
            boundary += self.snapshot_ns;
        }
        if !logs.is_empty() {
            let live = venue.apply_block_live(&mut book.state, &header, logs)?;
            let mut by_market: BTreeMap<usize, Vec<MarketDataUpdate>> = BTreeMap::new();
            for (index, update) in live {
                by_market.entry(index).or_default().push(update);
            }
            let received_ns = receive_now(&mut self.last_received_ns);
            for (index, updates) in by_market {
                let market = &venue.markets()[index];
                published.push((market.dir.clone(), updates.clone()));
                self.sink.publish(
                    venue.exchange(),
                    venue.market_type(),
                    market,
                    block.timestamp_ns,
                    received_ns,
                    updates,
                );
            }
        }
        book.chain.push(Applied {
            number: block.number,
            hash: block.hash.clone(),
            timestamp_ns: block.timestamp_ns,
            published,
        });
        Ok(())
    }

    /// Bring the book up to the engine's, which has just recorded through a
    /// newly finalized block. `forwarded` holds the engine's packets for every
    /// block after the base: those the channel applied must match what it
    /// published, and those it never applied are published now.
    pub(crate) async fn on_finalized(
        &mut self,
        engine: &Engine<V>,
        source: &impl LogSource,
        forwarded: Vec<Forwarded>,
    ) -> Result<()> {
        let Some(book) = self.book.as_ref() else {
            return Ok(());
        };
        let finalized = engine.last_block().clone();
        if market_dirs(engine.venue()) != book.markets {
            self.resync_as_planned(engine, "the market list changed");
            return Ok(());
        }
        if engine.verify_generation() != self.last_verify_generation {
            self.last_verify_generation = engine.verify_generation();
            self.resync_as_planned(
                engine,
                "finalized book updated during boundary verification",
            );
            return Ok(());
        }
        let mut by_block: BTreeMap<u64, Vec<Forwarded>> = BTreeMap::new();
        for packet in forwarded {
            by_block.entry(packet.block).or_default().push(packet);
        }
        for applied in book
            .chain
            .iter()
            .take_while(|applied| applied.number <= finalized.number)
        {
            let canonical = source.block(applied.number).await?;
            if !canonical.hash.eq_ignore_ascii_case(&applied.hash) {
                let detail = format!(
                    "proposed block {} ({}) was applied, but {} finalized at its height",
                    applied.number, applied.hash, canonical.hash
                );
                self.lose_book(engine, LostReason::BlockAbandoned, &detail);
                return Ok(());
            }
            let finalized_block = by_block.remove(&applied.number).unwrap_or_default();
            let finalized_packets: Vec<(&str, &Vec<MarketDataUpdate>)> = finalized_block
                .iter()
                .map(|packet| (packet.market.dir.as_str(), &packet.updates))
                .collect();
            let proposed_packets: Vec<(&str, &Vec<MarketDataUpdate>)> = applied
                .published
                .iter()
                .map(|(dir, updates)| (dir.as_str(), updates))
                .collect();
            if finalized_packets != proposed_packets {
                let detail = format!(
                    "proposed block {}'s updates differ from the finalized block's, so its \
                     receipts were incomplete",
                    applied.number
                );
                self.lose_book(engine, LostReason::SnapshotMismatch, &detail);
                return Ok(());
            }
        }
        for packet in by_block.into_values().flatten() {
            debug_assert!(packet.block <= finalized.number);
            self.last_received_ns = packet.received_ns.max(self.last_received_ns + 1);
            self.sink.publish(
                &packet.exchange,
                &packet.market_type,
                &packet.market,
                packet.timestamp_ns,
                self.last_received_ns,
                packet.updates,
            );
        }
        let book = self.book.as_mut().expect("checked above");
        let tip = book.chain.last().map_or(book.base.number, |tip| tip.number);
        book.chain
            .retain(|applied| applied.number > finalized.number);
        if tip < finalized.number {
            // The engine applied blocks this book never saw; their updates
            // went out above, so its book is now the channel's.
            book.state = engine.state().clone();
        }
        book.base = finalized;
        let base = book.base.number;
        self.pending = self.pending.split_off(&(base + 1));
        self.snapshot_if_due(engine.venue());
        Ok(())
    }

    /// Resync because the channel's book, which covers every market, is wrong.
    fn lose_book(&mut self, engine: &Engine<V>, reason: LostReason, detail: &str) {
        BookLost {
            venue: &engine.venue().exchange().to_ascii_lowercase(),
            category: None,
            symbol: None,
            channel: Some("proposed"),
            reason,
            detail,
            gaps_in_a_row: None,
        }
        .log();
        self.resync(engine);
    }

    /// Resync to take a change to the engine's book. Nothing was lost.
    fn resync_as_planned(&mut self, engine: &Engine<V>, why: &str) {
        eprintln!(
            "{}: proposed channel resyncs from finalized block {}: {why}",
            engine.venue().exchange(),
            engine.last_block().number,
        );
        self.resync(engine);
    }

    /// Start over from the engine's book on a new publisher session, so
    /// consumers re-seed from its snapshots.
    fn resync(&mut self, engine: &Engine<V>) {
        self.sink.new_session();
        self.take_engine_book(engine);
    }

    fn take_engine_book(&mut self, engine: &Engine<V>) {
        let base = engine.last_block().clone();
        self.generation += 1;
        self.last_verify_generation = engine.verify_generation();
        self.pending = self.pending.split_off(&(base.number + 1));
        self.book = Some(Book {
            state: engine.state().clone(),
            next_snapshot_ns: 0,
            markets: market_dirs(engine.venue()),
            chain: Vec::new(),
            base,
        });
        self.snapshot_if_due(engine.venue());
    }

    /// Publish a book snapshot of every market once the channel's newest
    /// block reaches the next snapshot time, so a consumer that subscribes
    /// partway through can seed.
    fn snapshot_if_due(&mut self, venue: &V) {
        let Some(book) = self.book.as_mut() else {
            return;
        };
        let at = book
            .chain
            .last()
            .map_or(book.base.timestamp_ns, |tip| tip.timestamp_ns);
        if at < book.next_snapshot_ns {
            return;
        }
        book.next_snapshot_ns =
            at.div_euclid(self.snapshot_ns) * self.snapshot_ns + self.snapshot_ns;
        for (index, market) in venue.markets().iter().enumerate() {
            if let Some(update) = venue.live_snapshot(&book.state, index, at) {
                let mut updates = vec![update];
                updates.extend(venue.live_scalars(&book.state, index, at));
                let received_ns = receive_now(&mut self.last_received_ns);
                self.sink.publish(
                    venue.exchange(),
                    venue.market_type(),
                    market,
                    at,
                    received_ns,
                    updates,
                );
            }
        }
    }
}

fn market_dirs<V: OnchainVenue>(venue: &V) -> Vec<String> {
    venue.markets().iter().map(|key| key.dir.clone()).collect()
}

/// Now, but always later than the last, as the engine stamps its blocks.
fn receive_now(last_received_ns: &mut i64) -> i64 {
    let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
    *last_received_ns = now.max(*last_received_ns + 1);
    *last_received_ns
}

#[cfg(test)]
#[path = "speculative_tests.rs"]
mod tests;
