//! Shared multi-depth book arbitrator for venues that publish fast shallow
//! snapshots (`books1`, `books5`, KuCoin UTA `obu` `depth=1`) alongside a
//! deeper sequenced incremental book (`books50`, `books`, KuCoin UTA
//! `increment@10ms`) sharing one cross-depth sequence space.
//!
//! Each subscribed depth keeps its own book and vouches for its price window:
//! - On bids, from its lowest level (or `0` when holding fewer than `depth`
//!   levels) up to `u64::MAX` (a fresher book saying best bid is 100 implies
//!   nothing rests above 100).
//! - On asks, from `0` up to just past its highest level (or `u64::MAX` when
//!   holding fewer than `depth` levels).
//!
//! Prices are assigned to the freshest synced book (highest `seq`, tie-broken
//! by deeper `depth`) whose window reaches them. Incremental snapshots restart
//! the merged book whole; snapshot-only fast depths emit only the minimal level
//! diffs they cause to the merged book.

use crate::level_events::{Level, LevelChange};
use crate::local_book::{PrevSequenceCheck, SequenceCheck};
use anyhow::{Result, bail};
use monte_core::Side;
use std::collections::BTreeMap;

/// Specification of one subscribed depth channel in a [`MergedBook`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DepthSpec {
    /// Logical depth of this channel (`1`, `5`, `50`, `500`, `u16::MAX` for full depth).
    pub(crate) depth: u16,
    /// `true` for incremental channels (initial snapshot + sequenced deltas),
    /// `false` for snapshot-only fast channels (every frame replaces that depth's
    /// window without restarting the merged book whole).
    pub(crate) incremental: bool,
}

/// What a message did to the merged book.
#[derive(Debug, PartialEq)]
pub(crate) enum MergedUpdate {
    /// The merged book whole: on first sync, when an incremental depth restarts
    /// from a venue snapshot, or empty (`bids: [], asks: []`) once every depth
    /// has been invalidated.
    Snapshot { bids: Vec<Level>, asks: Vec<Level> },
    /// Minimal level changes to the merged book (`size == 0.0` removes a level).
    /// Empty when the merged book did not change.
    Changes(Vec<LevelChange>),
}

/// Outcome of applying a snapshot-only fast depth frame.
#[derive(Debug, PartialEq)]
pub(crate) struct FastApplied {
    pub(crate) update: MergedUpdate,
    /// `false` when the frame was stale (`seq <= depth_book.seq`) and ignored.
    pub(crate) accepted: bool,
}

pub(crate) type Levels = BTreeMap<u64, f64>;

pub(crate) struct DepthBook {
    pub(crate) depth: u16,
    pub(crate) bids: Levels,
    pub(crate) asks: Levels,
    pub(crate) synced: bool,
    pub(crate) seq: Option<i64>,
}

impl DepthBook {
    fn new(depth: u16) -> Self {
        Self {
            depth,
            bids: Levels::new(),
            asks: Levels::new(),
            synced: false,
            seq: None,
        }
    }

    /// Lowest bid price key this book vouches for (`0` if it holds fewer than
    /// `depth` levels, meaning the whole bid side).
    fn bid_floor(&self) -> u64 {
        match self.bids.first_key_value() {
            Some((price, _)) if self.bids.len() >= usize::from(self.depth) => *price,
            _ => 0,
        }
    }

    /// Just past the highest ask price key this book vouches for (`u64::MAX` if
    /// it holds fewer than `depth` levels, meaning the whole ask side).
    fn ask_ceiling(&self) -> u64 {
        match self.asks.last_key_value() {
            Some((price, _)) if self.asks.len() >= usize::from(self.depth) => {
                price.saturating_add(1)
            }
            _ => u64::MAX,
        }
    }

    fn side(&self, side: Side) -> &Levels {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }

    fn invalidate(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.synced = false;
        self.seq = None;
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Band {
    book: usize,
    lo: u64,
    hi: u64,
}

#[derive(Default)]
struct Owners {
    bids: Vec<Band>,
    asks: Vec<Band>,
}

impl Owners {
    fn side(&self, side: Side) -> &[Band] {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }
}

fn owner(bands: &[Band], key: u64) -> Option<usize> {
    bands
        .iter()
        .find(|band| (band.lo..band.hi).contains(&key))
        .map(|band| band.book)
}

/// Some feeds allow a shallower, older window to contribute prices
/// beyond a fresher deep book. Others discard that window entirely.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Coverage {
    IncreasingDepth,
    AllWindows,
}

pub(crate) struct MergedBook {
    coverage: Coverage,
    pub(crate) books: Vec<DepthBook>,
    bids: Levels,
    asks: Levels,
    started: bool,
    owners: Owners,
}

impl MergedBook {
    pub(crate) fn new(specs: &[DepthSpec]) -> Self {
        Self::with_coverage(
            specs.iter().map(|spec| spec.depth),
            Coverage::IncreasingDepth,
        )
    }

    pub(crate) fn all_windows(depths: &[u16]) -> Self {
        Self::with_coverage(depths.iter().copied(), Coverage::AllWindows)
    }

    fn with_coverage(depths: impl Iterator<Item = u16>, coverage: Coverage) -> Self {
        Self {
            coverage,
            books: depths.map(DepthBook::new).collect(),
            bids: Levels::new(),
            asks: Levels::new(),
            started: false,
            owners: Owners::default(),
        }
    }

    fn book_index(&self, depth: u16) -> Result<usize> {
        self.books
            .iter()
            .position(|book| book.depth == depth)
            .ok_or_else(|| anyhow::anyhow!("orderbook depth {depth} is not subscribed"))
    }

    /// True once at least one depth has synced and the merged book has been
    /// emitted whole.
    pub(crate) fn is_started(&self) -> bool {
        self.started
    }

    /// True if the specified depth currently holds a synced book.
    pub(crate) fn is_depth_synced(&self, depth: u16) -> bool {
        self.books
            .iter()
            .find(|book| book.depth == depth)
            .is_some_and(|book| book.synced)
    }

    /// Full merged book snapshot in canonical order (bids descending, asks
    /// ascending), or `None` if not started.
    pub(crate) fn image(&self) -> Option<(Vec<Level>, Vec<Level>)> {
        self.started.then(|| {
            (
                self.bids.iter().rev().map(level).collect(),
                self.asks.iter().map(level).collect(),
            )
        })
    }

    /// Highest `seq` across all currently synced depths.
    pub(crate) fn seq(&self) -> Option<i64> {
        self.books
            .iter()
            .filter(|book| book.synced)
            .filter_map(|book| book.seq)
            .max()
    }

    /// Apply a snapshot-only fast depth frame (e.g. Bitget `books1`/`books5`
    /// or KuCoin UTA `obu` `depth=1`). Ignores stale frames (`seq <= prev_seq`).
    pub(crate) fn apply_fast_snapshot(
        &mut self,
        depth: u16,
        seq: i64,
        bids: &[Level],
        asks: &[Level],
    ) -> Result<FastApplied> {
        let index = self.book_index(depth)?;
        let book = &mut self.books[index];
        if book.synced && book.seq.is_some_and(|prev| seq <= prev) {
            return Ok(FastApplied {
                update: MergedUpdate::Changes(Vec::new()),
                accepted: false,
            });
        }
        let mut touched_bids: Vec<u64> = bids.iter().map(|l| l.price.to_bits()).collect();
        let mut touched_asks: Vec<u64> = asks.iter().map(|l| l.price.to_bits()).collect();
        touched_bids.extend(book.bids.keys());
        touched_asks.extend(book.asks.keys());
        book.bids.clear();
        book.asks.clear();
        for l in bids {
            set_level(&mut book.bids, l.price, l.size);
        }
        for l in asks {
            set_level(&mut book.asks, l.price, l.size);
        }
        book.synced = true;
        book.seq = Some(seq);
        Ok(FastApplied {
            update: self.merge(false, index, [touched_bids, touched_asks]),
            accepted: true,
        })
    }

    /// Apply an incremental depth's full venue snapshot (initial subscribe or
    /// post-gap resubscribe). Always restarts the merged book whole.
    pub(crate) fn apply_incremental_snapshot(
        &mut self,
        depth: u16,
        seq: i64,
        bids: &[Level],
        asks: &[Level],
    ) -> Result<MergedUpdate> {
        let index = self.book_index(depth)?;
        let book = &mut self.books[index];
        book.bids.clear();
        book.asks.clear();
        for l in bids {
            set_level(&mut book.bids, l.price, l.size);
        }
        for l in asks {
            set_level(&mut book.asks, l.price, l.size);
        }
        book.synced = true;
        book.seq = Some(seq);
        Ok(self.merge(true, index, [Vec::new(), Vec::new()]))
    }

    /// The sequence last applied to `depth`, or `None` while it is unsynced.
    pub(crate) fn depth_seq(&self, depth: u16) -> Option<i64> {
        let book = self.books.iter().find(|b| b.depth == depth)?;
        book.seq.filter(|_| book.synced)
    }

    /// Check sequence continuity `(first_seq, last_seq)` for an incremental
    /// depth (KuCoin `O`/`C`, Gate `U`/`u`).
    pub(crate) fn check_sequence(
        &self,
        depth: u16,
        first_seq: i64,
        last_seq: i64,
    ) -> Option<SequenceCheck> {
        let book = self.books.iter().find(|b| b.depth == depth)?;
        if !book.synced {
            return None;
        }
        let prev = book.seq?;
        if last_seq <= prev {
            return Some(SequenceCheck::Stale);
        }
        let expected_next = prev.saturating_add(1);
        if first_seq > expected_next {
            return Some(SequenceCheck::Gap {
                expected_next,
                got_first: first_seq,
            });
        }
        Some(SequenceCheck::Apply)
    }

    /// Check explicit previous-sequence linkage `(prev_seq, seq)` for an
    /// incremental depth (Bitget `pseq`/`seq`).
    pub(crate) fn check_prev_sequence(
        &self,
        depth: u16,
        prev_seq: Option<i64>,
        seq: i64,
    ) -> Option<PrevSequenceCheck> {
        let book = self.books.iter().find(|b| b.depth == depth)?;
        if !book.synced {
            return None;
        }
        let last = book.seq?;
        if seq <= last {
            return Some(PrevSequenceCheck::Stale);
        }
        match prev_seq {
            Some(p) if p == last => Some(PrevSequenceCheck::Apply),
            got_prev => Some(PrevSequenceCheck::Gap {
                expected_prev: last,
                got_prev,
            }),
        }
    }

    /// Apply a verified incremental delta to `depth` and return minimal diffs
    /// to the merged book.
    pub(crate) fn apply_incremental_delta(
        &mut self,
        depth: u16,
        seq: i64,
        changes: &[LevelChange],
    ) -> Result<MergedUpdate> {
        let index = self.book_index(depth)?;
        let book = &mut self.books[index];
        if !book.synced {
            bail!("cannot apply delta to unsynced depth {depth}");
        }
        let mut touched_bids = Vec::new();
        let mut touched_asks = Vec::new();
        for change in changes {
            match change.side {
                Side::Buy => {
                    touched_bids.push(change.price.to_bits());
                    set_level(&mut book.bids, change.price, change.size);
                }
                Side::Sell => {
                    touched_asks.push(change.price.to_bits());
                    set_level(&mut book.asks, change.price, change.size);
                }
            }
        }
        book.seq = Some(seq);
        Ok(self.merge(false, index, [touched_bids, touched_asks]))
    }

    /// Invalidate a single depth after a sequence gap. If no other depth
    /// remains synced, emits an empty `Snapshot` marker to unseed consumers;
    /// otherwise emits `Changes` removing levels that only the gapped depth
    /// supplied.
    pub(crate) fn invalidate_depth(&mut self, depth: u16) -> Result<MergedUpdate> {
        let index = self.book_index(depth)?;
        self.books[index].invalidate();
        Ok(self.merge(false, index, [Vec::new(), Vec::new()]))
    }

    /// Invalidate every depth, as on a lost connection: an empty `Snapshot` to
    /// unseed consumers if the merged book had started, else no change.
    pub(crate) fn invalidate_all(&mut self) -> MergedUpdate {
        self.books.iter_mut().for_each(DepthBook::invalidate);
        self.merge(false, 0, [Vec::new(), Vec::new()])
    }

    fn owners(&self) -> Owners {
        let mut synced = (0..self.books.len())
            .filter(|index| self.books[*index].synced)
            .collect::<Vec<_>>();
        synced.sort_by(|a, b| {
            let (a, b) = (&self.books[*a], &self.books[*b]);
            b.seq.cmp(&a.seq).then(b.depth.cmp(&a.depth))
        });
        let mut owners = Owners::default();
        let (mut bid_hi, mut ask_lo) = (u64::MAX, 0);
        let mut max_depth = 0_u16;
        for index in synced {
            let book = &self.books[index];
            // A book that is older-or-equal and shallower-or-equal than an
            // already-processed book cannot supply valid levels beyond it.
            if self.coverage == Coverage::IncreasingDepth && book.depth <= max_depth {
                continue;
            }
            max_depth = book.depth;
            let bid_lo = bid_hi.min(book.bid_floor());
            if bid_lo < bid_hi {
                owners.bids.push(Band {
                    book: index,
                    lo: bid_lo,
                    hi: bid_hi,
                });
            }
            bid_hi = bid_lo;
            let ask_hi = ask_lo.max(book.ask_ceiling());
            if ask_lo < ask_hi {
                owners.asks.push(Band {
                    book: index,
                    lo: ask_lo,
                    hi: ask_hi,
                });
            }
            ask_lo = ask_hi;
        }
        owners
    }

    fn rebuilt(&self, owners: &Owners, side: Side) -> Levels {
        owners
            .side(side)
            .iter()
            .flat_map(|band| {
                self.books[band.book]
                    .side(side)
                    .range(band.lo..band.hi)
                    .map(|(price, size)| (*price, *size))
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn levels(&self) -> (&Levels, &Levels) {
        (&self.bids, &self.asks)
    }

    /// Compare only prices whose owner changed or whose owner touched them.
    pub(crate) fn merge(
        &mut self,
        restarted: bool,
        changed: usize,
        touched: [Vec<u64>; 2],
    ) -> MergedUpdate {
        if self.books.iter().all(|book| !book.synced) {
            self.bids.clear();
            self.asks.clear();
            self.owners = Owners::default();
            let was_started = std::mem::take(&mut self.started);
            return if was_started {
                MergedUpdate::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                }
            } else {
                MergedUpdate::Changes(Vec::new())
            };
        }
        let owners = self.owners();
        if restarted || !self.started {
            self.started = true;
            self.bids = self.rebuilt(&owners, Side::Buy);
            self.asks = self.rebuilt(&owners, Side::Sell);
            self.owners = owners;
            let (bids, asks) = self.image().expect("just started");
            return MergedUpdate::Snapshot { bids, asks };
        }
        let mut changes = Vec::new();
        let [touched_bids, touched_asks] = touched;
        for (side, touched) in [(Side::Buy, touched_bids), (Side::Sell, touched_asks)] {
            let diffs = side_diffs(
                &self.books,
                match side {
                    Side::Buy => &self.bids,
                    Side::Sell => &self.asks,
                },
                side,
                (self.owners.side(side), owners.side(side)),
                changed,
                touched,
            );
            let merged = match side {
                Side::Buy => &mut self.bids,
                Side::Sell => &mut self.asks,
            };
            for &(price, size) in &diffs {
                if size > 0.0 {
                    merged.insert(price, size);
                } else {
                    merged.remove(&price);
                }
            }
            changes.extend(diffs.into_iter().map(|(price, size)| LevelChange {
                side,
                price: f64::from_bits(price),
                size,
            }));
        }
        self.owners = owners;
        MergedUpdate::Changes(changes)
    }
}

fn side_diffs(
    books: &[DepthBook],
    merged: &Levels,
    side: Side,
    (old, new): (&[Band], &[Band]),
    changed: usize,
    mut touched: Vec<u64>,
) -> Vec<(u64, f64)> {
    let mut diffs = Vec::new();
    let mut bounds = old
        .iter()
        .chain(new)
        .flat_map(|band| [band.lo, band.hi])
        .collect::<Vec<_>>();
    bounds.sort_unstable();
    bounds.dedup();
    for segment in bounds.windows(2) {
        let (lo, hi) = (segment[0], segment[1]);
        let owner_now = owner(new, lo);
        if owner(old, lo) == owner_now {
            continue;
        }
        let supplied = owner_now.map(|book| books[book].side(side).range(lo..hi));
        diff_levels(
            merged.range(lo..hi),
            supplied.into_iter().flatten(),
            &mut diffs,
        );
    }
    touched.sort_unstable();
    touched.dedup();
    let book = books[changed].side(side);
    for price in touched {
        let owner_now = owner(new, price);
        if owner_now != Some(changed) || owner(old, price) != owner_now {
            continue;
        }
        let (was, now) = (merged.get(&price), book.get(&price));
        if was != now {
            diffs.push((price, now.copied().unwrap_or(0.0)));
        }
    }
    diffs.sort_unstable_by_key(|(price, _)| *price);
    diffs
}

fn set_level(side: &mut Levels, price: f64, size: f64) {
    if !price.is_finite() || price <= 0.0 || !size.is_finite() {
        return;
    }
    if size > 0.0 {
        side.insert(price.to_bits(), size);
    } else {
        side.remove(&price.to_bits());
    }
}

pub(crate) fn diff_levels<'a>(
    old: impl Iterator<Item = (&'a u64, &'a f64)>,
    new: impl Iterator<Item = (&'a u64, &'a f64)>,
    diffs: &mut Vec<(u64, f64)>,
) {
    let mut old = old.peekable();
    let mut new = new.peekable();
    loop {
        let change = match (old.peek(), new.peek()) {
            (None, None) => break,
            (Some((old_price, _)), Some((new_price, _))) if old_price < new_price => {
                let (price, _) = old.next().unwrap();
                Some((*price, 0.0))
            }
            (Some((old_price, old_size)), Some((new_price, new_size)))
                if old_price == new_price =>
            {
                let changed = (old_size != new_size).then_some((**new_price, **new_size));
                old.next();
                new.next();
                changed
            }
            (_, Some(_)) => {
                let (price, size) = new.next().unwrap();
                Some((*price, *size))
            }
            (Some(_), None) => {
                let (price, _) = old.next().unwrap();
                Some((*price, 0.0))
            }
        };
        if let Some(change) = change {
            diffs.push(change);
        }
    }
}

fn level((price, size): (&u64, &f64)) -> Level {
    Level {
        price: f64::from_bits(*price),
        size: *size,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lvl(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    fn chg(side: Side, price: f64, size: f64) -> LevelChange {
        LevelChange { side, price, size }
    }

    #[test]
    fn arbitrates_fast_bbo_and_books5_over_books50_by_seq() {
        let mut book = MergedBook::new(&[
            DepthSpec {
                depth: 1,
                incremental: false,
            },
            DepthSpec {
                depth: 5,
                incremental: false,
            },
            DepthSpec {
                depth: 50,
                incremental: true,
            },
        ]);

        // Initial books50 snapshot at seq=100
        let snap = book
            .apply_incremental_snapshot(
                50,
                100,
                &[
                    lvl(100.0, 5.0),
                    lvl(99.9, 4.0),
                    lvl(99.8, 3.0),
                    lvl(99.7, 2.0),
                    lvl(99.6, 1.0),
                    lvl(99.5, 10.0),
                ],
                &[
                    lvl(100.1, 5.0),
                    lvl(100.2, 4.0),
                    lvl(100.3, 3.0),
                    lvl(100.4, 2.0),
                    lvl(100.5, 1.0),
                    lvl(100.6, 10.0),
                ],
            )
            .unwrap();
        assert!(matches!(snap, MergedUpdate::Snapshot { .. }));
        assert_eq!(book.seq(), Some(100));

        // Stale books1 at seq=99 does not overwrite books50
        let stale = book
            .apply_fast_snapshot(1, 99, &[lvl(99.9, 1.0)], &[lvl(100.2, 1.0)])
            .unwrap();
        assert!(stale.accepted);
        assert_eq!(stale.update, MergedUpdate::Changes(vec![]));

        // Fresher books1 at seq=102 wipes 100.0 bid and moves best bid to 99.9 (size 2.5)
        let fast1 = book
            .apply_fast_snapshot(1, 102, &[lvl(99.9, 2.5)], &[lvl(100.1, 3.0)])
            .unwrap();
        assert!(fast1.accepted);
        assert_eq!(
            fast1.update,
            MergedUpdate::Changes(vec![
                chg(Side::Buy, 99.9, 2.5),
                chg(Side::Buy, 100.0, 0.0),
                chg(Side::Sell, 100.1, 3.0),
            ])
        );
        assert_eq!(book.seq(), Some(102));

        // Duplicate/older books1 at seq=102 is rejected as stale
        let dup = book
            .apply_fast_snapshot(1, 102, &[lvl(99.9, 9.9)], &[lvl(100.1, 9.9)])
            .unwrap();
        assert!(!dup.accepted);
        assert_eq!(dup.update, MergedUpdate::Changes(vec![]));

        // books5 at seq=101 (between books50=100 and books1=102) updates levels 2..5
        // without overriding books1's fresher BBO!
        let fast5 = book
            .apply_fast_snapshot(
                5,
                101,
                &[
                    lvl(100.0, 5.0),
                    lvl(99.9, 4.0),
                    lvl(99.8, 3.5),
                    lvl(99.7, 2.0),
                    lvl(99.6, 1.0),
                ],
                &[
                    lvl(100.1, 5.0),
                    lvl(100.2, 4.5),
                    lvl(100.3, 3.0),
                    lvl(100.4, 2.0),
                    lvl(100.5, 1.0),
                ],
            )
            .unwrap();
        assert!(fast5.accepted);
        assert_eq!(
            fast5.update,
            MergedUpdate::Changes(vec![chg(Side::Buy, 99.8, 3.5), chg(Side::Sell, 100.2, 4.5)])
        );

        // books50 catches up to seq=102 with the exact same state -> zero diff!
        assert_eq!(
            book.check_prev_sequence(50, Some(100), 102),
            Some(PrevSequenceCheck::Apply)
        );
        let catchup = book
            .apply_incremental_delta(
                50,
                102,
                &[
                    chg(Side::Buy, 100.0, 0.0),
                    chg(Side::Buy, 99.9, 2.5),
                    chg(Side::Buy, 99.8, 3.5),
                    chg(Side::Sell, 100.1, 3.0),
                    chg(Side::Sell, 100.2, 4.5),
                ],
            )
            .unwrap();
        assert_eq!(catchup, MergedUpdate::Changes(vec![]));
    }

    #[test]
    fn fast_depth_before_deep_snapshot_starts_then_deep_snapshot_restarts_whole() {
        let mut book = MergedBook::new(&[
            DepthSpec {
                depth: 1,
                incremental: false,
            },
            DepthSpec {
                depth: 500,
                incremental: true,
            },
        ]);

        // depth=1 arrives first at C=205
        let first = book
            .apply_fast_snapshot(1, 205, &[lvl(100.5, 1.0)], &[lvl(100.6, 2.0)])
            .unwrap();
        assert!(first.accepted);
        assert_eq!(
            first.update,
            MergedUpdate::Snapshot {
                bids: vec![lvl(100.5, 1.0)],
                asks: vec![lvl(100.6, 2.0)],
            }
        );

        // increment@10ms snapshot arrives at C=200 (older than depth=1's C=205):
        // restarts whole, preserving depth=1's fresher top-of-book over the deeper levels.
        let deep = book
            .apply_incremental_snapshot(
                500,
                200,
                &[lvl(100.0, 5.0), lvl(99.5, 8.0)],
                &[lvl(100.6, 9.0), lvl(101.0, 7.0)],
            )
            .unwrap();
        assert_eq!(
            deep,
            MergedUpdate::Snapshot {
                bids: vec![lvl(100.5, 1.0), lvl(100.0, 5.0), lvl(99.5, 8.0)],
                asks: vec![lvl(100.6, 2.0), lvl(101.0, 7.0)],
            }
        );
    }

    #[test]
    fn invalidating_only_synced_depth_emits_empty_snapshot_marker() {
        let mut book = MergedBook::new(&[
            DepthSpec {
                depth: 1,
                incremental: false,
            },
            DepthSpec {
                depth: 500,
                incremental: true,
            },
        ]);
        book.apply_incremental_snapshot(500, 100, &[lvl(100.0, 1.0)], &[lvl(101.0, 1.0)])
            .unwrap();
        assert!(book.is_started());
        let invalidated = book.invalidate_depth(500).unwrap();
        assert_eq!(
            invalidated,
            MergedUpdate::Snapshot {
                bids: vec![],
                asks: vec![],
            }
        );
        assert!(!book.is_started());
        assert_eq!(book.image(), None);
    }

    #[test]
    fn invalidating_deep_depth_while_fast_depth_synced_keeps_bbo_live() {
        let mut book = MergedBook::new(&[
            DepthSpec {
                depth: 1,
                incremental: false,
            },
            DepthSpec {
                depth: 500,
                incremental: true,
            },
        ]);
        book.apply_incremental_snapshot(
            500,
            100,
            &[lvl(100.0, 1.0), lvl(99.0, 2.0)],
            &[lvl(101.0, 1.0), lvl(102.0, 2.0)],
        )
        .unwrap();
        book.apply_fast_snapshot(1, 101, &[lvl(100.0, 1.5)], &[lvl(101.0, 1.0)])
            .unwrap();

        let invalidated = book.invalidate_depth(500).unwrap();
        assert_eq!(
            invalidated,
            MergedUpdate::Changes(vec![chg(Side::Buy, 99.0, 0.0), chg(Side::Sell, 102.0, 0.0)])
        );
        assert!(book.is_started());
        assert_eq!(
            book.image(),
            Some((vec![lvl(100.0, 1.5)], vec![lvl(101.0, 1.0)]))
        );
    }

    /// A lost connection unseeds every depth; any next frame restarts the book.
    #[test]
    fn invalidating_every_depth_unseeds_and_any_next_frame_restarts_whole() -> Result<()> {
        let spec = |depth, incremental| DepthSpec { depth, incremental };
        let mut book = MergedBook::new(&[spec(1, false), spec(500, true)]);
        assert_eq!(book.invalidate_all(), MergedUpdate::Changes(vec![]));
        let (bids, asks) = (vec![lvl(100.0, 1.0)], vec![lvl(101.0, 1.0)]);
        book.apply_incremental_snapshot(500, 100, &bids, &asks)?;
        book.apply_fast_snapshot(1, 101, &bids, &asks)?;
        let empty = (Vec::new(), Vec::new());
        let snapshot = |(bids, asks)| MergedUpdate::Snapshot { bids, asks };
        assert_eq!(book.invalidate_all(), snapshot(empty));
        assert!(!book.is_started() && !book.is_depth_synced(1) && !book.is_depth_synced(500));
        assert_eq!(book.seq(), None);
        // A fast frame older than before the loss is not stale; no delta
        // applies to the deep depth before its new snapshot.
        let restarted = book.apply_fast_snapshot(1, 50, &bids, &asks)?;
        assert_eq!(restarted.update, snapshot((bids, asks)));
        assert!(book.apply_incremental_delta(500, 51, &[]).is_err());
        Ok(())
    }

    #[test]
    fn stale_shallower_depth_cannot_inject_phantom_levels_beyond_fresher_deeper_depth() {
        let mut book = MergedBook::new(&[
            DepthSpec {
                depth: 1,
                incremental: false,
            },
            DepthSpec {
                depth: 2,
                incremental: true,
            },
        ]);

        // Stale depth=1 at seq=100 has bid at 94.0, ask at 94.1
        book.apply_fast_snapshot(1, 100, &[lvl(94.0, 5.0)], &[lvl(94.1, 5.0)])
            .unwrap();

        // Fresher depth=2 at seq=105 jumps above 94.0 with full 2-level book:
        // bids [100.0, 99.0] (bid_floor=99.0), asks [101.0, 102.0] (ask_ceiling=102.0+ulp)
        book.apply_incremental_snapshot(
            2,
            105,
            &[lvl(100.0, 1.0), lvl(99.0, 2.0)],
            &[lvl(101.0, 1.0), lvl(102.0, 2.0)],
        )
        .unwrap();

        // Stale depth=1 bid 94.0 must NOT be injected as a phantom 3rd bid level
        assert_eq!(
            book.image(),
            Some((
                vec![lvl(100.0, 1.0), lvl(99.0, 2.0)],
                vec![lvl(101.0, 1.0), lvl(102.0, 2.0)],
            ))
        );
    }
}
