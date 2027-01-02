//! Turns a depth-limited delta channel into the full images and chained deltas
//! `sequenced_obu` expects, for a venue (Arcus) whose deltas alone do not keep
//! a whole book:
//!
//! - **The subscribe snapshot can lag the first delta.** Deltas are buffered
//!   until an image reaches back to the oldest of them, then replayed on it.
//! - **A level entering the venue's top-N window is not announced.** When
//!   levels near the best price go, deeper ones move into the window silently.
//!   Each side therefore remembers how far it is known, drops anything beyond
//!   that, and asks for a new image once too few levels are left.
//!
//! Images come from a separate periodic channel on the same market sequence,
//! subscribed only while one is needed ([`WindowedBook::take_image_request`]).
//! A refill image is also checked against the levels already held, so a book
//! that has drifted from the venue's is dropped rather than extended.

use crate::events::{BookLoss, LostReason};
use crate::level_events::Level;
use monte_core::Side;
use std::collections::{BTreeMap, VecDeque};
use tokio::time::{Duration, Instant};

/// Ask for a new image once a side with levels beyond its known range has
/// fewer than this many levels. Low, so that the deltas do nearly all the work,
/// but with levels left to last until the images start.
const REFILL_BELOW: usize = 25;
/// Deltas held while waiting for an image. At 200 a second this is over a
/// minute; the oldest are dropped first, so a late image still bridges.
const MAX_BUFFERED: usize = 16_384;
/// Images that may fail to bridge before giving up on the connection: 30 s of
/// them at one every 200 ms.
const MAX_UNUSABLE_IMAGES: u32 = 150;

/// Least time images stay on once they start. A market whose sides keep thinning
/// would otherwise send two requests per refill, and a few such markets use up
/// the venue's message rate limit.
const MIN_IMAGES_ON: Duration = Duration::from_secs(30);

/// Where a message came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowedKind {
    Delta,
    /// The snapshot in a subscription reply. It can predate the subscription,
    /// so it never proves that nothing was missed.
    SubscribeImage,
    PeriodicImage,
    /// The image channel is running, or is not. Neither carries a book.
    ImagesStarted,
    ImagesStopped,
}

/// The image channel. The venue refuses to stop one it has not started yet, or
/// to start one it has not stopped yet, so each request waits for the last. A
/// refusal says which state the channel is in, and so corrects this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Images {
    Off,
    Starting,
    On,
    Stopping,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct WindowedUpdate {
    pub(crate) pair: String,
    pub(crate) kind: WindowedKind,
    /// The market's own sequence, one per delta.
    pub(crate) market_seq: i64,
    /// The exchange-wide sequence, never decreasing. Several deltas in a row
    /// can share one.
    pub(crate) global_seq: i64,
    pub(crate) timestamp_ns: i64,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
}

/// What a message did to the book.
#[derive(Debug, PartialEq)]
pub(crate) enum WindowedStep {
    /// Nothing to publish: buffered, stale, or an image that was not needed.
    Hold,
    /// The whole known book, on seeding.
    Image(WindowedUpdate),
    /// Level changes, with a size of 0 for a level gone or no longer known.
    Delta(WindowedUpdate),
    /// The held book can no longer be trusted, and why.
    Lost(BookLoss),
    /// No image has bridged for too long, and why.
    Stuck(String),
}

/// One side of the book, best price first when ranked.
#[derive(Clone, Debug, Default, PartialEq)]
struct KnownSide {
    levels: BTreeMap<u64, f64>,
    /// The worst price known, or `None` when the venue has shown the whole
    /// side. Levels past it exist but are unknown.
    bound: Option<u64>,
}

/// Positive prices order by their bits.
fn key(price: f64) -> u64 {
    price.to_bits()
}

fn worse(side: Side, price: u64, than: u64) -> bool {
    match side {
        Side::Buy => price < than,
        Side::Sell => price > than,
    }
}

impl KnownSide {
    fn from_image(side: Side, depth: usize, image: &[Level]) -> Self {
        let mut known = Self::default();
        for level in image {
            known.levels.insert(key(level.price), level.size);
        }
        known.trim(side, depth, &mut Vec::new());
        known
    }

    fn worst(&self, side: Side) -> Option<u64> {
        match side {
            Side::Buy => self.levels.first_key_value(),
            Side::Sell => self.levels.last_key_value(),
        }
        .map(|(price, _)| *price)
    }

    fn covers(&self, side: Side, price: u64) -> bool {
        self.bound.is_none_or(|bound| !worse(side, price, bound))
    }

    /// Applies the levels within the known range, then forgets those pushed
    /// out of the venue's window, which it no longer updates. Returns what
    /// changed, forgotten levels included.
    fn apply(&mut self, side: Side, depth: usize, changes: &[Level]) -> Vec<Level> {
        let mut applied = Vec::with_capacity(changes.len());
        for change in changes {
            let price = key(change.price);
            if !self.covers(side, price) {
                continue;
            }
            if change.size > 0.0 {
                self.levels.insert(price, change.size);
            } else {
                self.levels.remove(&price);
            }
            applied.push(change.clone());
        }
        self.trim(side, depth, &mut applied);
        applied
    }

    fn trim(&mut self, side: Side, depth: usize, forgotten: &mut Vec<Level>) {
        while self.levels.len() > depth {
            let (price, _) = match side {
                Side::Buy => self.levels.pop_first(),
                Side::Sell => self.levels.pop_last(),
            }
            .expect("more levels than the depth");
            forgotten.push(Level {
                price: f64::from_bits(price),
                size: 0.0,
            });
        }
        if self.levels.len() == depth {
            self.bound = self.worst(side);
        }
    }

    fn thin(&self) -> bool {
        self.bound.is_some() && self.levels.len() < REFILL_BELOW
    }

    fn exhausted(&self) -> bool {
        self.bound.is_some() && self.levels.is_empty()
    }

    /// The first price both sides know but disagree on.
    fn disagreement(&self, side: Side, other: &Self) -> Option<f64> {
        let both = |price: &u64| self.covers(side, *price) && other.covers(side, *price);
        self.levels
            .keys()
            .chain(other.levels.keys())
            .filter(|price| both(price))
            .find(|price| self.levels.get(price) != other.levels.get(price))
            .map(|price| f64::from_bits(*price))
    }

    /// What turns this side's levels into those of `fresh`, which agrees with
    /// it wherever both are known.
    fn extended_by(&self, side: Side, fresh: &Self) -> Vec<Level> {
        let forgotten = self
            .levels
            .keys()
            .filter(|price| !fresh.levels.contains_key(price));
        fresh
            .ranked(side)
            .into_iter()
            .filter(|level| !self.levels.contains_key(&key(level.price)))
            .chain(forgotten.map(|price| Level {
                price: f64::from_bits(*price),
                size: 0.0,
            }))
            .collect()
    }

    fn ranked(&self, side: Side) -> Vec<Level> {
        let level = |(price, size): (&u64, &f64)| Level {
            price: f64::from_bits(*price),
            size: *size,
        };
        match side {
            Side::Buy => self.levels.iter().rev().map(level).collect(),
            Side::Sell => self.levels.iter().map(level).collect(),
        }
    }
}

#[derive(Clone, Debug)]
struct KnownBook {
    bids: KnownSide,
    asks: KnownSide,
    market_seq: i64,
    global_seq: i64,
    timestamp_ns: i64,
}

impl KnownBook {
    fn from_image(depth: usize, image: &WindowedUpdate) -> Self {
        Self {
            bids: KnownSide::from_image(Side::Buy, depth, &image.bids),
            asks: KnownSide::from_image(Side::Sell, depth, &image.asks),
            market_seq: image.market_seq,
            global_seq: image.global_seq,
            timestamp_ns: image.timestamp_ns,
        }
    }

    fn apply(&mut self, depth: usize, delta: &WindowedUpdate) -> (Vec<Level>, Vec<Level>) {
        self.market_seq = delta.market_seq;
        self.global_seq = self.global_seq.max(delta.global_seq);
        self.timestamp_ns = self.timestamp_ns.max(delta.timestamp_ns);
        (
            self.bids.apply(Side::Buy, depth, &delta.bids),
            self.asks.apply(Side::Sell, depth, &delta.asks),
        )
    }

    fn update(
        &self,
        pair: &str,
        kind: WindowedKind,
        bids: Vec<Level>,
        asks: Vec<Level>,
    ) -> WindowedUpdate {
        WindowedUpdate {
            pair: pair.to_owned(),
            kind,
            market_seq: self.market_seq,
            global_seq: self.global_seq,
            timestamp_ns: self.timestamp_ns,
            bids,
            asks,
        }
    }
}

pub(crate) struct WindowedBook {
    depth: usize,
    book: Option<KnownBook>,
    /// Consecutive deltas since the book was lost, or since images were asked
    /// for.
    recent: VecDeque<WindowedUpdate>,
    /// Levels a refill made known, published with the next delta.
    refilled: (Vec<Level>, Vec<Level>),
    images: Images,
    /// When images were first seen to be on, since they were last off.
    images_since: Option<Instant>,
    /// Whether an image has seeded or refilled the book since they were last off.
    filled: bool,
    /// The last periodic image's sequence while no delta has arrived.
    quiet_seq: Option<i64>,
    unusable_images: u32,
}

impl WindowedBook {
    /// A new connection's subscription asks for images from the start.
    pub(crate) fn new(depth: u16) -> Self {
        Self {
            depth: usize::from(depth),
            book: None,
            recent: VecDeque::new(),
            refilled: Default::default(),
            images: Images::Starting,
            images_since: None,
            filled: false,
            quiet_seq: None,
            unusable_images: 0,
        }
    }

    pub(crate) fn reset(&mut self) {
        *self = Self::new(self.depth as u16);
    }

    pub(crate) fn global_seq(&self) -> Option<i64> {
        self.book.as_ref().map(|book| book.global_seq)
    }

    #[cfg(test)]
    fn market_seq(&self) -> Option<i64> {
        self.book.as_ref().map(|book| book.market_seq)
    }

    /// Whether to start (`true`) or stop (`false`) the image channel, once per
    /// change. Images stay on for at least [`MIN_IMAGES_ON`], and until one has
    /// filled the book: new orders alone can take a side back to
    /// [`REFILL_BELOW`], with nothing to spare.
    pub(crate) fn take_image_request(&mut self, now: Instant) -> Option<bool> {
        let wanted = self
            .book
            .as_ref()
            .is_none_or(|book| book.bids.thin() || book.asks.thin());
        let held = self.images == Images::On
            && now.duration_since(*self.images_since.get_or_insert(now)) >= MIN_IMAGES_ON;
        match (self.images, wanted) {
            (Images::Off, true) => {
                self.images = Images::Starting;
                self.images_off();
                // Deltas buffered for an earlier request need not chain to it.
                if self.book.is_some() {
                    self.recent.clear();
                }
                Some(true)
            }
            (Images::On, false) if held && self.filled => {
                self.images = Images::Stopping;
                self.images_off();
                Some(false)
            }
            _ => None,
        }
    }

    fn images_off(&mut self) {
        self.images_since = None;
        self.filled = false;
    }

    fn buffers(&self) -> bool {
        matches!(self.images, Images::Starting | Images::On)
    }

    pub(crate) fn apply(&mut self, update: WindowedUpdate) -> WindowedStep {
        match update.kind {
            WindowedKind::ImagesStarted => {
                // A stop already sent has its own reply to come.
                if self.images == Images::Starting {
                    self.images = Images::On;
                }
                return WindowedStep::Hold;
            }
            WindowedKind::ImagesStopped => {
                self.images = Images::Off;
                self.images_off();
                return WindowedStep::Hold;
            }
            WindowedKind::SubscribeImage | WindowedKind::PeriodicImage => match self.images {
                Images::Starting => self.images = Images::On,
                // A start the venue had not carried out when it refused the stop.
                // A periodic image is no such sign: it can be one sent before
                // the stop, and waiting on more would leave the book to run out.
                Images::Off if update.kind == WindowedKind::SubscribeImage => {
                    self.recent.clear();
                    self.images = Images::On;
                }
                Images::Off | Images::On | Images::Stopping => {}
            },
            _ => {}
        }
        match (update.kind, self.book.is_some()) {
            (WindowedKind::Delta, true) => self.apply_delta(update),
            (WindowedKind::Delta, false) => {
                self.buffer(update);
                WindowedStep::Hold
            }
            (_, true) => self.refill(&update),
            (_, false) => self.seed(&update),
        }
    }

    fn buffer(&mut self, delta: WindowedUpdate) {
        if let Some(last) = self.recent.back() {
            if delta.market_seq <= last.market_seq {
                return;
            }
            if delta.market_seq != last.market_seq + 1 {
                self.recent.clear();
            }
        }
        if self.recent.len() == MAX_BUFFERED {
            self.recent.pop_front();
        }
        self.recent.push_back(delta);
        self.quiet_seq = None;
    }

    fn lose(&mut self, loss: BookLoss) -> WindowedStep {
        self.book = None;
        self.filled = false;
        self.recent.clear();
        self.refilled = Default::default();
        self.quiet_seq = None;
        self.unusable_images = 0;
        WindowedStep::Lost(loss)
    }

    fn apply_delta(&mut self, delta: WindowedUpdate) -> WindowedStep {
        let depth = self.depth;
        let book = self.book.as_mut().expect("checked by the caller");
        if delta.market_seq <= book.market_seq {
            return WindowedStep::Hold;
        }
        if delta.market_seq != book.market_seq + 1 || delta.global_seq < book.global_seq {
            let reason = format!(
                "expected lastSequenceId {} after globalSequenceId {}, got {} and {}",
                book.market_seq + 1,
                book.global_seq,
                delta.market_seq,
                delta.global_seq
            );
            // The market sequence can chain while the venue-wide one steps back.
            let loss = if delta.market_seq == book.market_seq + 1 {
                BookLoss::other(LostReason::SequenceRestarted, reason)
            } else {
                BookLoss::gap(book.market_seq + 1, Some(delta.market_seq), reason)
            };
            let lost = self.lose(loss);
            self.buffer(delta);
            return lost;
        }
        let (bids, asks) = book.apply(depth, &delta);
        if book.bids.exhausted() || book.asks.exhausted() {
            let lost = self.lose(BookLoss::other(
                LostReason::OutOfRange,
                "the market moved past every known level",
            ));
            self.buffer(delta);
            return lost;
        }
        let (mut all_bids, mut all_asks) = std::mem::take(&mut self.refilled);
        all_bids.extend(bids);
        all_asks.extend(asks);
        let mut step = book.update(&delta.pair, WindowedKind::Delta, all_bids, all_asks);
        step.timestamp_ns = delta.timestamp_ns;
        if self.buffers() {
            self.buffer(delta);
        }
        WindowedStep::Delta(step)
    }

    /// The image with every buffered delta after it applied, if the buffer
    /// reaches back to it.
    fn bridged(&self, image: &WindowedUpdate) -> Option<KnownBook> {
        if self
            .recent
            .front()
            .is_some_and(|oldest| oldest.market_seq > image.market_seq + 1)
        {
            return None;
        }
        let mut book = KnownBook::from_image(self.depth, image);
        for delta in &self.recent {
            if delta.market_seq > image.market_seq {
                book.apply(self.depth, delta);
            }
        }
        Some(book)
    }

    fn seed(&mut self, image: &WindowedUpdate) -> WindowedStep {
        if self.recent.is_empty() {
            // Nothing shows whether a delta was missed before the subscription
            // took effect, unless the sequence stands still across two images.
            if image.kind != WindowedKind::PeriodicImage
                || self.quiet_seq.replace(image.market_seq) != Some(image.market_seq)
            {
                return WindowedStep::Hold;
            }
        }
        match self.bridged(image) {
            Some(book) if !book.bids.exhausted() && !book.asks.exhausted() => {
                self.recent.clear();
                self.unusable_images = 0;
                self.quiet_seq = None;
                let step = book.update(
                    &image.pair,
                    WindowedKind::PeriodicImage,
                    book.bids.ranked(Side::Buy),
                    book.asks.ranked(Side::Sell),
                );
                self.book = Some(book);
                self.filled = true;
                WindowedStep::Image(step)
            }
            _ => {
                self.unusable_images += 1;
                if self.unusable_images < MAX_UNUSABLE_IMAGES {
                    return WindowedStep::Hold;
                }
                WindowedStep::Stuck(format!(
                    "{} images in a row predate the buffered deltas",
                    self.unusable_images
                ))
            }
        }
    }

    fn refill(&mut self, image: &WindowedUpdate) -> WindowedStep {
        let book = self.book.as_ref().expect("checked by the caller");
        let reaches = match self.recent.front() {
            // No delta since the request: only the state already held fits.
            None => image.market_seq == book.market_seq,
            Some(_) => image.market_seq <= book.market_seq,
        };
        if !self.buffers() || !reaches {
            return WindowedStep::Hold;
        }
        let Some(mut fresh) = self.bridged(image) else {
            return WindowedStep::Hold;
        };
        let disagreement = book
            .bids
            .disagreement(Side::Buy, &fresh.bids)
            .or_else(|| book.asks.disagreement(Side::Sell, &fresh.asks));
        if let Some(price) = disagreement {
            return self.lose(BookLoss::other(LostReason::SnapshotMismatch, format!(
                "the held book disagrees with the image at lastSequenceId {} on the level at {price}",
                image.market_seq
            )));
        }
        let bids = book.bids.extended_by(Side::Buy, &fresh.bids);
        let asks = book.asks.extended_by(Side::Sell, &fresh.asks);
        // The image is no newer than the book, whose own clocks stand.
        (fresh.global_seq, fresh.timestamp_ns) = (book.global_seq, book.timestamp_ns);
        self.refilled.0.extend(bids);
        self.refilled.1.extend(asks);
        self.book = Some(fresh);
        self.filled = true;
        self.recent.clear();
        WindowedStep::Hold
    }
}

#[cfg(test)]
#[path = "windowed_book_tests.rs"]
mod tests;
