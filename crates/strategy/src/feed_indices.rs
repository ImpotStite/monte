//! A strategy's feeds as `FeedIndex`es into the engine a cycle runs against,
//! with whether the strategy needs each one's book.

use crate::{MarketDataEngine, StrategyEngine};
use monte_core::{BookEvent, InstrumentId, Timestamp};
use monte_engine::{FeedIndex, Feeds};
use monte_feed::Feed;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

/// What a strategy needs of one of its feeds.
#[derive(Clone, Copy)]
struct FeedNeeds {
    /// Its `requires_book` setting.
    book: bool,
    /// Whether a scalar seeds the feed in the strategy's own engine. A batch's
    /// shared engine may say otherwise when another case reads the book.
    seed_on_scalar: bool,
}

impl FeedNeeds {
    fn seeded(self, feed: &Feed) -> bool {
        feed.is_valid_for(self.seed_on_scalar)
    }
}

/// Whether the feed at `index` in `feeds` lets the strategy's Actors run: a
/// valid book when the strategy needs it, otherwise a feed neither stale nor
/// gapped. A matured feed always does: its market has ended, which says nothing
/// about the others. A feed the engine lacks never does.
fn lets_actors_run(needs: FeedNeeds, feeds: &Feeds, index: Option<FeedIndex>) -> bool {
    index.is_some_and(|index| {
        if feeds.is_matured_at(index) {
            true
        } else if needs.book {
            feeds.is_valid_for_at(index, needs.seed_on_scalar)
        } else {
            !feeds.is_stale_at(index) && !feeds.is_gapped_at(index)
        }
    })
}

/// Best prices at the last market data cycle, once per traded instrument.
/// A missing side is distinct from every price. Quantity and deeper levels
/// do not affect this wakeup.
#[derive(Default)]
pub struct TradedBookPrices {
    books: Vec<(FeedIndex, [Option<f64>; 2])>,
}

impl TradedBookPrices {
    pub fn new<'a>(
        data: &MarketDataEngine,
        instruments: impl Iterator<Item = &'a InstrumentId>,
    ) -> Self {
        let books = instruments
            .filter_map(|instrument| data.feeds.index_of(instrument))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|index| (index, Self::prices(data, index)))
            .collect();
        Self { books }
    }

    fn prices(data: &MarketDataEngine, index: FeedIndex) -> [Option<f64>; 2] {
        let feed = data.feeds.at(index);
        [
            feed.best_bid().map(|b| b.price),
            feed.best_ask().map(|a| a.price),
        ]
    }

    /// Read the final book once per packet, after every update has applied.
    pub fn update(&mut self, data: &MarketDataEngine, mut changed: impl FnMut(&InstrumentId)) {
        for (index, previous) in &mut self.books {
            let prices = Self::prices(data, *index);
            if *previous != prices {
                *previous = prices;
                changed(data.feeds.at(*index).instrument());
            }
        }
    }
}

/// This strategy's feeds, in its own engine's index order, as indices into
/// its own engine and into the shared engine of a batch run. A feed the
/// shared engine lacks is `None`. An engine only ever adds feeds after its
/// existing ones, so a mapping stays good for as long as its engine lives.
pub(crate) struct FeedIndices {
    own_engine: u64,
    own: Box<[Option<FeedIndex>]>,
    /// In `own` order.
    needs: Box<[FeedNeeds]>,
    /// Whether each feed whose book the strategy does not need has shown
    /// book data in an engine a cycle ran against, in `own` order. A feed
    /// never stops having shown it, so a noted feed stays noted.
    shown_book_data: Box<[bool]>,
    /// Since which cycle each needed book has been missing, in `own` order.
    missing_since: Box<[Option<Timestamp>]>,
    /// Whether any `missing_since` is set, so a valid cycle has one check.
    any_missing: bool,
    /// Optional books still waiting for their first frame.
    waiting: Vec<usize>,
    /// First frames since the last strategy cycle, including those seen
    /// while handling an order event.
    first_books: Vec<InstrumentId>,
    pub(crate) instrument_wakeups: Vec<InstrumentId>,
    traded_prices: TradedBookPrices,
    price_source: Option<(u64, usize)>,
    shared: Option<(u64, Box<[Option<FeedIndex>]>)>,
    /// All strategy feeds exist in the most recently indexed shared engine.
    pub(crate) shared_complete: bool,
}

/// The indices into `market_data`: `own` for the strategy's own engine, or
/// the shared engine's when `shared` maps that one.
fn indices_in<'a>(
    own_engine: u64,
    own: &'a [Option<FeedIndex>],
    shared: &'a Option<(u64, Box<[Option<FeedIndex>]>)>,
    market_data: &MarketDataEngine,
) -> &'a [Option<FeedIndex>] {
    if market_data.id() == own_engine {
        return own;
    }
    match shared {
        Some((id, indices)) if *id == market_data.id() => indices,
        _ => panic!("a strategy's feeds are indexed in a shared engine before a cycle uses it"),
    }
}

impl FeedIndices {
    /// `own`'s feeds, each needing its book when `requires_book` says so of
    /// its instrument.
    pub(crate) fn new(
        own: &MarketDataEngine,
        requires_book: impl Fn(&InstrumentId) -> bool,
    ) -> Self {
        let needs: Box<[FeedNeeds]> = own
            .feeds
            .indices()
            .map(|index| own.feeds.at(index))
            .map(|feed| FeedNeeds {
                book: requires_book(feed.instrument()),
                seed_on_scalar: feed.seed_on_scalar(),
            })
            .collect();
        Self {
            own_engine: own.id(),
            own: own.feeds.indices().map(Some).collect(),
            waiting: (0..needs.len()).filter(|&i| !needs[i].book).collect(),
            first_books: Vec::new(),
            instrument_wakeups: Vec::new(),
            traded_prices: Default::default(),
            price_source: None,
            needs,
            shown_book_data: own.feeds.indices().map(|_| false).collect(),
            missing_since: own.feeds.indices().map(|_| None).collect(),
            any_missing: false,
            shared: None,
            shared_complete: false,
        }
    }

    /// What the strategy needs of `instrument`'s feed; the book of one outside
    /// `own`, the strategy's own engine, counts as needed.
    fn needs_of(&self, own: &MarketDataEngine, instrument: &InstrumentId) -> FeedNeeds {
        own.feeds.index_of(instrument).map_or(
            FeedNeeds {
                book: true,
                seed_on_scalar: false,
            },
            |index| self.needs[index.get()],
        )
    }

    /// Whether each feed, in index order, is crossed in `market_data` and the
    /// strategy needs its book. A book it does not need cancels nothing by
    /// crossing.
    pub(crate) fn needed_books_crossed<'a>(
        &'a self,
        market_data: &'a MarketDataEngine,
    ) -> impl Iterator<Item = bool> + 'a {
        (self.in_engine(market_data).iter())
            .zip(&self.needs)
            .map(|(index, needs)| {
                needs.book
                    && index.is_some_and(|index| {
                        !market_data.feeds.is_matured_at(index)
                            && market_data.feeds.at(index).is_crossed()
                    })
            })
    }

    /// Whether a feed whose book the strategy needs has none in
    /// `market_data`: unseeded, as at startup or after an empty snapshot.
    pub(crate) fn needed_book_unseeded(&self, market_data: &MarketDataEngine) -> bool {
        (self.in_engine(market_data).iter())
            .zip(&self.needs)
            .any(|(index, &needs)| {
                needs.book
                    && index.is_some_and(|index| {
                        !market_data.feeds.is_matured_at(index)
                            && !needs.seeded(market_data.feeds.at(index))
                    })
            })
    }

    /// Whether every feed lets the Actors run in `market_data`, the
    /// strategy's own engine or the shared engine `index_in` last mapped.
    pub(crate) fn needs_met(&self, market_data: &MarketDataEngine) -> bool {
        (self.in_engine(market_data).iter())
            .zip(&self.needs)
            .all(|(&index, &needs)| lets_actors_run(needs, &market_data.feeds, index))
    }

    /// The instruments of `own`'s feeds that hold the Actors in
    /// `market_data`, in instrument order. `market_data` need not be mapped.
    pub(crate) fn needs_unmet<'a>(
        &self,
        own: &'a MarketDataEngine,
        market_data: &MarketDataEngine,
    ) -> Vec<&'a InstrumentId> {
        (own.feeds.keys())
            .filter(|instrument| {
                let index = market_data.feeds.index_of(instrument);
                !lets_actors_run(self.needs_of(own, instrument), &market_data.feeds, index)
            })
            .collect()
    }

    /// The instruments of `own`'s feeds whose book the strategy needs and
    /// `market_data` has none of, or only a crossed one, in instrument order.
    /// A stale mark does not count: it says the book is old, not missing.
    pub(crate) fn needed_books_missing<'a>(
        &self,
        own: &'a MarketDataEngine,
        market_data: &MarketDataEngine,
    ) -> Vec<&'a InstrumentId> {
        (own.feeds.keys())
            .filter(|instrument| {
                let needs = self.needs_of(own, instrument);
                needs.book
                    && !market_data.feed_is_matured(instrument)
                    && market_data
                        .feeds
                        .get(instrument)
                        .is_none_or(|feed| !needs.seeded(feed) || feed.is_crossed())
            })
            .collect()
    }

    /// Notes at a cycle at `timestamp` which needed books are missing from
    /// `market_data`, as [`Self::needed_books_missing`] judges it. One already
    /// missing keeps its time. `feeds_valid` says that none is.
    pub(crate) fn note_missing_books(
        &mut self,
        market_data: &MarketDataEngine,
        timestamp: Timestamp,
        feeds_valid: bool,
    ) {
        if feeds_valid {
            if std::mem::take(&mut self.any_missing) {
                self.missing_since.fill(None);
            }
            return;
        }
        let indices = indices_in(self.own_engine, &self.own, &self.shared, market_data);
        self.any_missing = false;
        for ((index, needs), since) in
            (indices.iter().zip(&self.needs)).zip(&mut self.missing_since)
        {
            let missing = needs.book
                && index.is_none_or(|index| {
                    let feed = market_data.feeds.at(index);
                    !market_data.feeds.is_matured_at(index)
                        && (!needs.seeded(feed) || feed.is_crossed())
                });
            *since = missing.then(|| since.unwrap_or(timestamp));
            self.any_missing |= missing;
        }
    }

    /// The needed books missing at the last cycle, each with the cycle it was
    /// first missing at. `own` is the strategy's own engine.
    pub(crate) fn missing_books_since(
        &self,
        own: &MarketDataEngine,
    ) -> BTreeMap<InstrumentId, Timestamp> {
        (own.feeds.indices().zip(&self.missing_since))
            .filter_map(|(index, since)| {
                Some((own.feeds.at(index).instrument().clone(), (*since)?))
            })
            .collect()
    }

    /// Notes the feeds whose book the strategy does not need that have shown
    /// book data in `market_data`, an engine a cycle runs against, even just
    /// an empty snapshot.
    pub(crate) fn note_book_data(&mut self, market_data: &MarketDataEngine) {
        let indices = indices_in(self.own_engine, &self.own, &self.shared, market_data);
        self.waiting.retain(|&i| {
            let Some(index) = indices[i] else {
                return true;
            };
            let feed = market_data.feeds.at(index);
            if !feed.has_received_book_data() {
                return true;
            }
            self.shown_book_data[i] = true;
            self.first_books.push(feed.instrument().clone());
            false
        });
    }

    pub(crate) fn books_initialized(&self) -> bool {
        self.shared_complete && self.waiting.is_empty() && self.first_books.is_empty()
    }

    pub(crate) fn track_traded_books(
        &mut self,
        data: &MarketDataEngine,
        actors: &[crate::ActorSlot],
    ) {
        let source = (data.id(), actors.len());
        if self.price_source != Some(source) {
            self.traded_prices = TradedBookPrices::new(data, actors.iter().map(|a| &a.instrument));
            self.price_source = Some(source);
        }
    }

    pub(crate) fn update_instrument_wakeups(&mut self, data: &MarketDataEngine) {
        self.instrument_wakeups.clear();
        self.instrument_wakeups.append(&mut self.first_books);
        self.traded_prices.update(data, |instrument| {
            self.instrument_wakeups.push(instrument.clone());
        });
    }

    /// Map this strategy's feeds into `shared`, unless they already are.
    pub(crate) fn index_in(&mut self, own: &MarketDataEngine, shared: &MarketDataEngine) {
        if shared.id() == self.own_engine
            || self
                .shared
                .as_ref()
                .is_some_and(|(id, _)| *id == shared.id())
        {
            return;
        }
        let indices: Box<[_]> = own
            .feeds
            .indices()
            .map(|index| shared.feeds.index_of(own.feeds.at(index).instrument()))
            .collect();
        self.shared_complete = indices.iter().all(Option::is_some);
        self.shared = Some((shared.id(), indices));
    }

    /// The indices into `market_data`: the strategy's own engine, or the
    /// shared engine `index_in` last mapped.
    pub(crate) fn in_engine(&self, market_data: &MarketDataEngine) -> &[Option<FeedIndex>] {
        indices_in(self.own_engine, &self.own, &self.shared, market_data)
    }
}

impl StrategyEngine {
    /// Whether an unseeded or crossed book holds this strategy.
    pub fn feed_requires_book(&self, instrument: &InstrumentId) -> bool {
        self.feed_indices
            .needs_of(&self.market_data, instrument)
            .book
    }

    /// An empty book for each instrument an Actor quotes that has none in
    /// `books`, because its book has no levels, when the strategy does not
    /// need that book and its feed has shown book data. Its Actors then run
    /// against the empty book. One whose feed has shown nothing yet stays
    /// out, so its Actors wait for the first frame.
    pub(crate) fn empty_books<'a>(
        &'a self,
        books: &'a BTreeMap<InstrumentId, BookEvent>,
    ) -> impl Iterator<Item = (InstrumentId, BookEvent)> + 'a {
        (self.actor_instruments())
            .filter(move |instrument| !books.contains_key(*instrument))
            .filter(|instrument| {
                (self.market_data.feeds.index_of(instrument))
                    .is_some_and(|index| self.feed_indices.shown_book_data[index.get()])
            })
            .map(|instrument| {
                let empty = BookEvent::new(instrument.clone(), Vec::new(), Vec::new());
                (instrument.clone(), empty)
            })
    }

    /// `books` with the [`Self::empty_books`] it lacks.
    pub(crate) fn with_empty_books<'b>(
        &self,
        books: &'b BTreeMap<InstrumentId, BookEvent>,
    ) -> Cow<'b, BTreeMap<InstrumentId, BookEvent>> {
        let mut empty = self.empty_books(books).peekable();
        if empty.peek().is_none() {
            return Cow::Borrowed(books);
        }
        let mut with_empty = books.clone();
        with_empty.extend(empty);
        Cow::Owned(with_empty)
    }
}
