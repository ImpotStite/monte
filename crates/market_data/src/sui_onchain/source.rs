//! Where the engine reads checkpoints from.
//!
//! Two ways in, both ending in the same [`CheckpointEvents`]. A backfill asks
//! for a range of sequence numbers with [`CheckpointSource::checkpoints`], a
//! few requests in flight at a time. Following subscribes to the node's
//! stream of new checkpoints first and hands them out through a
//! [`Follower`], which fetches by number the checkpoints before the stream's
//! first frame, holding the frames that arrive meanwhile, and any sequence
//! number the stream skips later: checkpoints are the source of truth, and
//! the stream is only the fastest way to hear of one.
//!
//! A checkpoint is final when a full node serves it, so nothing here handles
//! a reorg.
use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use monte_venues::sui::chain::retry::{Backoff, retry};
use monte_venues::sui::chain::{
    CheckpointEvents, CheckpointFeed, EventStream, FeedError, FeedSource,
};
use std::cell::Cell;
use std::collections::VecDeque;
use std::future::Future;
use std::time::Duration;

/// A node's checkpoints, by sequence number and as they are finalized.
pub trait CheckpointSource {
    type Stream: CheckpointStream;

    /// The newest checkpoint the node has finalized.
    fn latest_sequence(&self) -> impl Future<Output = Result<u64>>;

    /// One finalized checkpoint, with every event in it. An error for one the
    /// node does not have: not finalized yet, or pruned.
    fn checkpoint(&self, sequence: u64) -> impl Future<Output = Result<CheckpointEvents>>;

    /// How many [`Self::checkpoint`] requests [`Self::checkpoints`] keeps in
    /// flight.
    fn in_flight(&self) -> usize {
        1
    }

    /// The checkpoints `from..=to`, in sequence order.
    fn checkpoints(
        &self,
        from: u64,
        to: u64,
    ) -> impl Future<Output = Result<Vec<CheckpointEvents>>> {
        // `buffered` yields in request order whatever order the answers land.
        stream::iter(from..=to)
            .map(|sequence| self.checkpoint(sequence))
            .buffered(self.in_flight().max(1))
            .try_collect()
    }

    /// Subscribe to checkpoints as the node finalizes them, from whichever
    /// one comes next.
    fn subscribe(&self) -> impl Future<Output = Result<Self::Stream>>;
}

/// A subscription's checkpoints, in the order the node sends them.
pub trait CheckpointStream {
    /// The next checkpoint, or `None` once the stream has ended.
    fn next(&mut self) -> impl Future<Output = Result<Option<CheckpointEvents>>>;
}

impl CheckpointStream for EventStream {
    async fn next(&mut self) -> Result<Option<CheckpointEvents>> {
        Ok(EventStream::next(self).await?)
    }
}

/// What a [`Follower`] has read so far.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FollowStats {
    /// Checkpoints the subscription delivered and the follower handed out,
    /// whether straight away or after holding them while it fetched the
    /// ones before.
    pub streamed: u64,
    /// Checkpoints fetched by number to join the cursor to the subscription's
    /// first frame, which starts wherever the chain is.
    pub joined: u64,
    /// Times the subscription skipped ahead after its first frame.
    pub gaps: u64,
    /// Checkpoints fetched by number to repair those gaps.
    pub repaired: u64,
    /// Frames for a checkpoint already handed out or held, dropped.
    pub repeated: u64,
}

/// Checkpoints fetched at a time while joining or repairing, so a long
/// stretch is handed out as it is read rather than held whole.
const REPAIR_CHUNK: u64 = 32;

/// Subscription frames a [`Follower`] holds by default while it fetches the
/// checkpoints before them: about 17 minutes of chain at four checkpoints a
/// second. A frame carries every event of its checkpoint, tens of kilobytes
/// on mainnet, so this is also tens of megabytes at most.
pub const DEFAULT_FOLLOW_BUFFER: usize = 4_096;

/// How the subscription ended, noticed while a fetch was in flight and
/// reported once everything already received is handed out.
enum Closed {
    Ended,
    Failed(anyhow::Error),
}

/// Every checkpoint from a cursor on, in sequence order with none missing,
/// read from a subscription.
///
/// The subscription is opened first, in [`Self::start`]. A subscription
/// starts at the chain's tip, wherever the cursor is, so the checkpoints
/// between are fetched by number; the subscription is read all the while,
/// its frames held in a bounded buffer, so the distance to close is fixed
/// when the subscription opens instead of growing while the fetch crawls.
/// The held frames are handed out next, then frames as they arrive. Whenever
/// the subscription skips a sequence number, the checkpoints it skipped are
/// fetched the same way and handed out first. When it ends, stalls, or
/// fails, so does [`Self::next`], once what was already received is handed
/// out: a recorder then exits, and its service manager restarts it. When the
/// buffer would overflow, because the node serves checkpoints by number more
/// slowly than the chain makes them, `next` fails rather than drop a frame.
pub struct Follower<'a, S: CheckpointSource> {
    source: &'a S,
    stream: S::Stream,
    /// The sequence number [`Self::next`] hands out next.
    cursor: u64,
    /// Fetched checkpoints waiting to be handed out, in order from `cursor`.
    fetched: VecDeque<CheckpointEvents>,
    /// Subscription frames past the cursor, in increasing sequence order,
    /// perhaps with gaps between them.
    held: VecDeque<CheckpointEvents>,
    capacity: usize,
    /// The subscription's first frame: a checkpoint fetched below it joins
    /// the cursor to the subscription; one above repairs a gap.
    first_streamed: Option<u64>,
    /// The subscription's newest frame, to tell a gap.
    last_streamed: Option<u64>,
    closed: Option<Closed>,
    stall: Duration,
    caught_up: bool,
    peak_held: usize,
    stats: FollowStats,
}

impl<'a, S: CheckpointSource> Follower<'a, S> {
    /// Subscribe, to hand out checkpoints from sequence number `cursor`. A
    /// subscription that delivers nothing for `stall` while the follower
    /// waits on it is taken to be dead. Holds up to
    /// [`DEFAULT_FOLLOW_BUFFER`] frames; see [`Self::with_capacity`].
    pub async fn start(source: &'a S, cursor: u64, stall: Duration) -> Result<Self> {
        Ok(Self {
            source,
            stream: source.subscribe().await?,
            cursor,
            fetched: VecDeque::new(),
            held: VecDeque::new(),
            capacity: DEFAULT_FOLLOW_BUFFER,
            first_streamed: None,
            last_streamed: None,
            closed: None,
            stall,
            caught_up: false,
            peak_held: 0,
            stats: FollowStats::default(),
        })
    }

    /// Hold at most `capacity` subscription frames while fetching.
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity.max(1);
        self
    }

    pub fn stats(&self) -> FollowStats {
        self.stats
    }

    /// The most subscription frames held at once.
    pub fn peak_held(&self) -> usize {
        self.peak_held
    }

    /// Whether the follower has reached the subscription: the checkpoint
    /// [`Self::next`] last returned was read from it as it arrived, with
    /// nothing fetched or held still to hand out. Stays true from then on.
    /// A frame can still have waited in the transport's own buffer, so the
    /// first few after this may be a little late.
    pub fn caught_up(&self) -> bool {
        self.caught_up
    }

    /// The checkpoint at the cursor. Never `Ok` out of order: an error when
    /// the subscription ends, stalls, or fails, a fetch fails, or the
    /// buffer would overflow.
    pub async fn next(&mut self) -> Result<CheckpointEvents> {
        // Whether the frame at the front of `held` was read just now, with
        // nothing held before it.
        let mut arrived = false;
        loop {
            if let Some(checkpoint) = self.fetched.pop_front() {
                self.cursor = checkpoint.sequence + 1;
                return Ok(checkpoint);
            }
            let Some(front) = self.held.front().map(|checkpoint| checkpoint.sequence) else {
                self.read().await?;
                arrived = true;
                continue;
            };
            if front < self.cursor {
                self.held.pop_front();
                self.stats.repeated += 1;
                continue;
            }
            if front == self.cursor {
                let checkpoint = self.held.pop_front().expect("just looked");
                self.cursor += 1;
                self.stats.streamed += 1;
                if arrived && self.held.is_empty() {
                    self.caught_up = true;
                }
                return Ok(checkpoint);
            }
            let to = (front - 1).min(self.cursor + REPAIR_CHUNK - 1);
            self.fetch(to).await?;
            arrived = false;
        }
    }

    /// Wait for the subscription's next frame and take it in.
    async fn read(&mut self) -> Result<()> {
        if self.closed.is_none() {
            let cursor = self.cursor;
            let frame = tokio::time::timeout(self.stall, self.stream.next())
                .await
                .with_context(|| {
                    format!(
                        "the checkpoint subscription delivered nothing for {:?} while waiting \
                         for checkpoint {cursor}",
                        self.stall
                    )
                })?;
            self.take(frame)?;
        }
        match self.closed.take() {
            None => Ok(()),
            Some(Closed::Ended) => bail!(
                "the checkpoint subscription ended before checkpoint {}",
                self.cursor
            ),
            Some(Closed::Failed(error)) => Err(error.context(format!(
                "the checkpoint subscription failed waiting for checkpoint {}",
                self.cursor
            ))),
        }
    }

    /// Take in one result of reading the subscription.
    fn take(&mut self, frame: Result<Option<CheckpointEvents>>) -> Result<()> {
        let checkpoint = match frame {
            Ok(Some(checkpoint)) => checkpoint,
            Ok(None) => {
                self.closed = Some(Closed::Ended);
                return Ok(());
            }
            Err(error) => {
                self.closed = Some(Closed::Failed(error));
                return Ok(());
            }
        };
        let sequence = checkpoint.sequence;
        let newest_held = self.held.back().map(|held| held.sequence);
        if sequence < self.cursor || newest_held.is_some_and(|newest| sequence <= newest) {
            self.stats.repeated += 1;
            return Ok(());
        }
        // Only a jump after the first frame is a gap in the stream: the first
        // frame is wherever the chain was when the subscription began.
        if let Some(last) = self.last_streamed
            && sequence > last + 1
        {
            self.stats.gaps += 1;
            eprintln!(
                "checkpoint subscription skipped {}..={}; fetching them",
                last + 1,
                sequence - 1
            );
        }
        self.first_streamed.get_or_insert(sequence);
        self.last_streamed = Some(sequence);
        ensure!(
            self.held.len() < self.capacity,
            "the follower's buffer is full: it holds {} subscription frames, from checkpoint {}, \
             while checkpoint {} is still being fetched by number. The node serves checkpoints \
             by number more slowly than the chain makes them; record from a node of your own, \
             or one that allows more requests in flight.",
            self.held.len(),
            self.held.front().map_or(sequence, |held| held.sequence),
            self.cursor,
        );
        self.held.push_back(checkpoint);
        self.peak_held = self.peak_held.max(self.held.len());
        Ok(())
    }

    /// Fetch the checkpoints from the cursor through `to`, which the
    /// subscription went past, reading the subscription meanwhile.
    async fn fetch(&mut self, to: u64) -> Result<()> {
        let from = self.cursor;
        // An empty fetch would leave the cursor where it is and be asked for
        // again at once, forever.
        ensure!(from <= to, "nothing to fetch between {from} and {to}");
        let source = self.source;
        let fetching = source.checkpoints(from, to);
        tokio::pin!(fetching);
        let checkpoints = loop {
            if self.closed.is_some() {
                break fetching.await;
            }
            // Dropping a read the fetch beat loses nothing. tonic's
            // `Streaming::message`, which `EventStream::next` awaits, is a
            // `poll_fn` over `Stream::poll_next` and keeps any partial frame in
            // the stream itself (tonic 0.14.9, `codec/decode.rs`); the fake's
            // frames leave its queue only when returned.
            let frame = tokio::select! {
                biased;
                checkpoints = &mut fetching => break checkpoints,
                frame = self.stream.next() => frame,
            };
            self.take(frame)?;
        };
        let checkpoints = checkpoints
            .with_context(|| format!("fetching the skipped checkpoints {from}..={to}"))?;
        ensure!(
            checkpoints
                .iter()
                .map(|checkpoint| checkpoint.sequence)
                .eq(from..=to),
            "asked for checkpoints {from}..={to}, got {:?}",
            checkpoints
                .iter()
                .map(|checkpoint| checkpoint.sequence)
                .collect::<Vec<_>>()
        );
        for checkpoint in &checkpoints {
            match self.first_streamed {
                Some(first) if checkpoint.sequence < first => self.stats.joined += 1,
                _ => self.stats.repaired += 1,
            }
        }
        self.fetched.extend(checkpoints);
        Ok(())
    }
}

/// Requests [`GrpcCheckpointSource`] keeps in flight unless told otherwise. A
/// public full node answers HTTP 429 at 16; a node of one's own can take
/// more.
pub const DEFAULT_IN_FLIGHT: usize = 2;
const MAX_IN_FLIGHT: usize = 16;

/// Checkpoints over a Sui full node's gRPC API.
///
/// Ranges come from `GetCheckpoint`, retried with exponential backoff while
/// the node throttles or is briefly unreachable. New checkpoints come from
/// `subscription`: the node's own `SubscribeCheckpoints` by default, and any
/// other [`FeedSource`] once one exists, such as an executed-finality feed.
/// Both read the narrow mask, which leaves out each event's JSON rendering.
pub struct GrpcCheckpointSource<F = CheckpointFeed> {
    feed: CheckpointFeed,
    subscription: F,
    in_flight: usize,
    backoff: Backoff,
    retries: Cell<u64>,
}

impl GrpcCheckpointSource {
    /// Read ranges and new checkpoints from one node.
    pub fn new(feed: CheckpointFeed) -> Self {
        Self::with_subscription(feed.clone(), feed)
    }

    /// The node at `SUI_GRPC_URL`, with `SUI_CHECKPOINTS_IN_FLIGHT` requests
    /// in flight (default [`DEFAULT_IN_FLIGHT`]).
    pub fn from_env() -> Result<Self> {
        let url = std::env::var("SUI_GRPC_URL").context("SUI_GRPC_URL is required")?;
        let source = Self::new(CheckpointFeed::connect(url.trim())?);
        match std::env::var("SUI_CHECKPOINTS_IN_FLIGHT") {
            Ok(value) => {
                let in_flight = value
                    .trim()
                    .parse()
                    .context("invalid SUI_CHECKPOINTS_IN_FLIGHT")?;
                source.with_in_flight(in_flight)
            }
            Err(_) => Ok(source),
        }
    }
}

impl<F: FeedSource + Clone> GrpcCheckpointSource<F> {
    /// Read ranges from `feed` and new checkpoints from `subscription`.
    pub fn with_subscription(feed: CheckpointFeed, subscription: F) -> Self {
        Self {
            feed,
            subscription,
            in_flight: DEFAULT_IN_FLIGHT,
            backoff: Backoff::default(),
            retries: Cell::new(0),
        }
    }

    pub fn with_in_flight(mut self, in_flight: usize) -> Result<Self> {
        ensure!(
            (1..=MAX_IN_FLIGHT).contains(&in_flight),
            "checkpoint requests in flight must be 1..={MAX_IN_FLIGHT}, got {in_flight}"
        );
        self.in_flight = in_flight;
        Ok(self)
    }

    pub fn with_backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// Requests retried so far because the node throttled or was unreachable.
    pub fn retries(&self) -> u64 {
        self.retries.get()
    }

    fn count_retry(&self, what: &str, error: &FeedError, delay: Duration) {
        self.retries.set(self.retries.get() + 1);
        eprintln!("{what}: {error}; retrying in {delay:?}");
    }
}

impl<F: FeedSource + Clone> CheckpointSource for GrpcCheckpointSource<F> {
    type Stream = EventStream;

    async fn latest_sequence(&self) -> Result<u64> {
        let latest = retry(
            self.backoff,
            || {
                let mut feed = self.feed.clone();
                async move { feed.latest_sequence().await }
            },
            |error, delay| self.count_retry("latest checkpoint", error, delay),
        )
        .await
        .context("reading the latest checkpoint")?;
        Ok(latest)
    }

    async fn checkpoint(&self, sequence: u64) -> Result<CheckpointEvents> {
        let checkpoint = retry(
            self.backoff,
            || {
                let mut feed = self.feed.clone();
                async move { feed.events(sequence).await }
            },
            |error, delay| self.count_retry(&format!("checkpoint {sequence}"), error, delay),
        )
        .await
        .with_context(|| format!("reading checkpoint {sequence}"))?;
        ensure!(
            checkpoint.sequence == sequence,
            "asked for checkpoint {sequence}, got {}",
            checkpoint.sequence
        );
        Ok(checkpoint)
    }

    fn in_flight(&self) -> usize {
        self.in_flight
    }

    async fn subscribe(&self) -> Result<EventStream> {
        let checkpoints = retry(
            self.backoff,
            || {
                let mut subscription = self.subscription.clone();
                async move { subscription.subscribe().await }
            },
            |error, delay| self.count_retry("checkpoint subscription", error, delay),
        )
        .await
        .context("subscribing to checkpoints")?;
        Ok(EventStream::new(checkpoints))
    }
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
