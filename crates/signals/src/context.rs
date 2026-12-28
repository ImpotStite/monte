use crate::book_pricing::{BookPricingCache, BookWithoutOwn};
use crate::own_orders::{AdjustedBook, OwnRestingOrders};
use monte_core::{InstrumentId, Side, SignalId};
use monte_feed::Feed;
use std::cell::RefCell;
use std::collections::BTreeMap;

/// Each signal's index in the graph, looked up on every cycle by the
/// strategy's valuations and on every book update. Hashed rather than kept in
/// a tree: a tree lookup compares the id against a dozen keys, and ids of one
/// type share a long prefix (`PriceForNotional:`), so each comparison reads
/// most of both strings. Nothing iterates it, so its order never shows.
pub(crate) type SignalIndices = rustc_hash::FxHashMap<SignalId, usize>;

#[derive(Clone, Debug, PartialEq)]
pub enum SignalValue {
    Number(f64),
    Integer(i128),
    Text(String),
}

impl SignalValue {
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::Integer(value) => Some(*value as f64),
            Self::Text(_) => None,
        }
    }
}

/// The [`SignalValue`] variant a signal publishes while valid.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ValueType {
    #[default]
    Number,
    Integer,
    Text,
}

impl ValueType {
    pub fn of(value: &SignalValue) -> Self {
        match value {
            SignalValue::Number(_) => Self::Number,
            SignalValue::Integer(_) => Self::Integer,
            SignalValue::Text(_) => Self::Text,
        }
    }
}

impl Default for SignalValue {
    fn default() -> Self {
        Self::Number(0.0)
    }
}

impl TryFrom<&SignalValue> for monte_core::signal_envelope::SignalOutputValue {
    type Error = &'static str;

    fn try_from(value: &SignalValue) -> Result<Self, Self::Error> {
        match value {
            SignalValue::Number(v) if v.is_finite() => Ok(Self::Number(*v)),
            SignalValue::Number(_) => Err("non-finite floating-point signal value"),
            SignalValue::Integer(v) => Ok(Self::Integer(*v)),
            SignalValue::Text(v) => Ok(Self::Text(v.clone())),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SignalUpdate {
    /// Marks the signal's value path dirty for downstream consumers.
    ///
    /// Most signals set this when their stored value changes. Impulse signals
    /// may also set it when a same-valued event should still be observed.
    pub value_dirty: bool,
    /// Marks the signal's validity path dirty for downstream consumers.
    pub validity_changed: bool,
}

impl SignalUpdate {
    pub fn none() -> Self {
        Self::default()
    }

    pub fn has_changes(&self) -> bool {
        self.value_dirty || self.validity_changed
    }

    pub fn combine(&mut self, other: Self) {
        self.value_dirty |= other.value_dirty;
        self.validity_changed |= other.validity_changed;
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalSnapshot {
    pub value: SignalValue,
    pub is_valid: bool,
}

/// A signal's read of another signal: the dependency's id and, once the graph
/// is built, its index in the `SignalContext`. Reading through the index costs
/// a `Vec` access instead of an id lookup, which matters because ids sharing
/// long prefixes (`Expression:...`) make each map comparison a long `memcmp`.
#[derive(Clone, Debug)]
pub struct Dependency {
    id: SignalId,
    index: usize,
}

impl Dependency {
    pub fn new(id: SignalId) -> Self {
        Self {
            id,
            index: usize::MAX,
        }
    }

    pub fn id(&self) -> &SignalId {
        &self.id
    }

    /// Panics if `ctx` has no signal with this id. The graph checks that every
    /// dependency exists before it resolves any.
    pub fn resolve(&mut self, ctx: &SignalContext) {
        self.index = ctx
            .signal_index(&self.id)
            .unwrap_or_else(|| panic!("dependency {:?} is not in the signal graph", self.id));
    }
}

/// Whether a clock signal with this number, NaN when invalid or not numeric,
/// tells the signals it gates to act.
pub(crate) fn is_active_clock(number: f64) -> bool {
    number.is_finite() && number != 0.0
}

#[derive(Debug)]
pub struct SignalContext {
    signal_indices: SignalIndices,
    snapshots: Vec<SignalSnapshot>,
    /// Each signal's [`ValueType`], filled in topological order while the graph
    /// is built.
    value_types: Vec<ValueType>,
    // Dense numeric view for repeated dependency reads. NaN represents
    // invalid or nonnumeric values and never escapes to a valid output.
    pub(super) numeric: Vec<f64>,
    /// Timestamp of the event the graph is responding to: a market data
    /// packet, a time-clock event, or a signal sampling clock tick; never the
    /// wall clock. It holds one value from a packet's first update through its
    /// after-packet cleanup. `0` until the first event.
    now_ns: u64,
    /// Monotonic counter bumped at the start of each dependency propagation
    /// pass so signals that implement both `on_signal_update` and
    /// `on_signal_valid_update` can run at most once per propagation pass.
    propagation_id: u64,
    // Identical prints can arrive within a packet, even without an intervening
    // dependency propagation. Give each feed callback dispatch its own identity.
    pub(crate) feed_event_id: u64,
    pub(crate) adjusted_books: BTreeMap<InstrumentId, AdjustedBook>,
    /// This strategy's orders the venue's book shows, by instrument; see
    /// `SignalGraph::set_own_resting_orders`. Empty outside a live strategy.
    own_resting_orders: BTreeMap<InstrumentId, OwnRestingOrders>,
    book_pricing_cache: RefCell<BookPricingCache>,
    /// The same for books priced without this strategy's own orders.
    adjusted_pricing_cache: RefCell<BookPricingCache>,
}

impl Clone for SignalContext {
    fn clone(&self) -> Self {
        Self {
            signal_indices: self.signal_indices.clone(),
            snapshots: self.snapshots.clone(),
            value_types: self.value_types.clone(),
            numeric: self.numeric.clone(),
            now_ns: self.now_ns,
            propagation_id: self.propagation_id,
            feed_event_id: self.feed_event_id,
            adjusted_books: self.adjusted_books.clone(),
            own_resting_orders: self.own_resting_orders.clone(),
            book_pricing_cache: RefCell::new(BookPricingCache::default()),
            adjusted_pricing_cache: RefCell::new(BookPricingCache::default()),
        }
    }
}

impl SignalContext {
    pub(crate) fn new(signal_indices: SignalIndices, snapshots: Vec<SignalSnapshot>) -> Self {
        Self {
            signal_indices,
            numeric: snapshots.iter().map(Self::numeric_value).collect(),
            snapshots,
            value_types: Vec::new(),
            now_ns: 0,
            propagation_id: 0,
            feed_event_id: 0,
            adjusted_books: BTreeMap::new(),
            own_resting_orders: BTreeMap::new(),
            book_pricing_cache: RefCell::new(BookPricingCache::default()),
            adjusted_pricing_cache: RefCell::new(BookPricingCache::default()),
        }
    }

    pub(crate) fn advance_feed_event_id(&mut self) {
        self.feed_event_id = self.feed_event_id.wrapping_add(1);
    }

    /// Identifies a feed callback dispatch within this graph. Subscribers to
    /// the same dispatch see the same ID, even when timestamps repeat across events.
    pub fn feed_event_id(&self) -> u64 {
        self.feed_event_id
    }

    fn capture_book(&mut self, feed: &Feed) {
        if let Some(book) = self.adjusted_books.get_mut(feed.instrument()) {
            book.capture(feed, self.own_resting_orders.get(feed.instrument()));
        }
    }

    pub fn now_ns(&self) -> u64 {
        self.now_ns
    }

    pub(crate) fn set_now_ns(&mut self, now_ns: u64) {
        self.now_ns = now_ns;
    }

    pub fn propagation_id(&self) -> u64 {
        self.propagation_id
    }

    pub(crate) fn advance_propagation_id(&mut self) {
        self.propagation_id = self.propagation_id.wrapping_add(1);
    }

    /// This strategy's orders the venue's book shows on `instrument`; empty
    /// when it has none there, and always outside a live strategy.
    pub fn own_resting_orders(&self, instrument: &InstrumentId) -> Option<&OwnRestingOrders> {
        self.own_resting_orders.get(instrument)
    }

    /// Stores `orders` for `instrument`, returning whether they changed.
    pub(crate) fn set_own_resting_orders(
        &mut self,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
    ) -> bool {
        let current = self.own_resting_orders.get(instrument);
        if current.map_or(orders.is_empty(), |current| *current == orders) {
            return false;
        }
        if let Some(book) = self.adjusted_books.get_mut(instrument) {
            book.refresh(Some(&orders));
        }
        self.clear_book_pricing();
        if orders.is_empty() {
            self.own_resting_orders.remove(instrument);
        } else {
            self.own_resting_orders.insert(instrument.clone(), orders);
        }
        true
    }

    pub(crate) fn update_snapshot(&mut self, index: usize, snapshot: SignalSnapshot) {
        debug_assert!(
            !snapshot.is_valid
                || !matches!(snapshot.value, SignalValue::Number(value) if !value.is_finite()),
            "valid signal snapshot at index {index} has non-finite value: {:?}",
            snapshot.value
        );
        // Only for this crate's signals: an extension's signal may predate
        // `value_type`, and consumers that rely on the type check it themselves.
        #[cfg(test)]
        assert!(
            !snapshot.is_valid
                || self
                    .value_types
                    .get(index)
                    .is_none_or(|declared| *declared == ValueType::of(&snapshot.value)),
            "signal {:?} published {:?} but its value_type is {:?}",
            self.signal_indices.iter().find(|(_, i)| **i == index),
            snapshot.value,
            self.value_types[index],
        );
        self.numeric[index] = Self::numeric_value(&snapshot);
        self.snapshots[index] = snapshot;
    }

    pub(super) fn restore_numeric(&mut self, index: usize) {
        self.numeric[index] = Self::numeric_value(&self.snapshots[index]);
    }

    fn numeric_value(snapshot: &SignalSnapshot) -> f64 {
        if snapshot.is_valid {
            snapshot.value.as_f64().unwrap_or(f64::NAN)
        } else {
            f64::NAN
        }
    }

    #[inline]
    pub(crate) fn numeric_or_nan(&self, dependency: &Dependency) -> f64 {
        self.numeric[dependency.index]
    }

    pub fn snapshot(&self, id: &SignalId) -> Option<&SignalSnapshot> {
        self.signal_indices
            .get(id)
            .and_then(|index| self.snapshots.get(*index))
    }

    pub fn signal_index(&self, id: &SignalId) -> Option<usize> {
        self.signal_indices.get(id).copied()
    }

    pub fn snapshot_by_index(&self, index: usize) -> Option<&SignalSnapshot> {
        self.snapshots.get(index)
    }

    pub(crate) fn push_value_type(&mut self, value_type: ValueType) {
        self.value_types.push(value_type);
    }

    pub fn value_type_by_index(&self, index: usize) -> Option<ValueType> {
        self.value_types.get(index).copied()
    }

    /// The type `dependency` publishes, for a signal that passes its input's
    /// value through. Panics if `dependency` was never resolved.
    pub fn dependency_value_type(&self, dependency: &Dependency) -> ValueType {
        self.value_types[dependency.index]
    }

    /// Panics if `dependency` was never resolved.
    pub fn dependency_snapshot(&self, dependency: &Dependency) -> &SignalSnapshot {
        &self.snapshots[dependency.index]
    }

    pub fn dependency_is_valid(&self, dependency: &Dependency) -> bool {
        self.dependency_snapshot(dependency).is_valid
    }

    /// The dependency's numeric value if it is valid, else `None`.
    pub fn valid_number(&self, dependency: &Dependency) -> Option<f64> {
        let snapshot = self.dependency_snapshot(dependency);
        snapshot.is_valid.then(|| snapshot.value.as_f64()).flatten()
    }

    /// The dependency's numeric value if it is valid and finite, else `None`.
    pub fn valid_finite_number(&self, dependency: &Dependency) -> Option<f64> {
        let value = self.numeric_or_nan(dependency);
        value.is_finite().then_some(value)
    }

    pub fn number(&self, id: &SignalId) -> Option<f64> {
        self.snapshot(id)
            .and_then(|snapshot| snapshot.value.as_f64())
    }

    pub fn is_valid(&self, id: &SignalId) -> bool {
        self.snapshot(id)
            .map(|snapshot| snapshot.is_valid)
            .unwrap_or(false)
    }

    #[inline]
    pub(crate) fn prepare_book_update(&mut self, feed: &Feed) {
        self.clear_book_pricing();
        // Keep the instrument lookup off the path for graphs that read only the feed.
        if !self.adjusted_books.is_empty() {
            self.capture_book(feed);
        }
    }

    #[inline]
    fn clear_book_pricing(&mut self) {
        self.book_pricing_cache.get_mut().clear();
        self.adjusted_pricing_cache.get_mut().clear();
    }

    /// Prices `feed`'s book through the cache its signals share.
    pub(crate) fn price_book(
        &self,
        feed: &Feed,
        price: impl FnOnce(&mut BookPricingCache, &Feed) -> Option<f64>,
    ) -> Option<f64> {
        price(&mut self.book_pricing_cache.borrow_mut(), feed)
    }

    /// The same for `feed`'s book without `own`, this strategy's orders in it.
    pub(crate) fn price_adjusted_book(
        &self,
        feed: &Feed,
        own: &OwnRestingOrders,
        price: impl FnOnce(&mut BookPricingCache, &BookWithoutOwn) -> Option<f64>,
    ) -> Option<f64> {
        let book = BookWithoutOwn { feed, own };
        price(&mut self.adjusted_pricing_cache.borrow_mut(), &book)
    }

    pub fn price_for_size(
        &self,
        feed: &Feed,
        side: Side,
        target_qty: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        self.book_pricing_cache.borrow_mut().price_for_size(
            feed,
            side,
            target_qty,
            invalid_if_out_of_size,
            max_depth_bps,
        )
    }

    pub fn price_for_notional(
        &self,
        feed: &Feed,
        side: Side,
        target_notional: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        self.book_pricing_cache.borrow_mut().price_for_notional(
            feed,
            side,
            target_notional,
            invalid_if_out_of_size,
            max_depth_bps,
        )
    }

    pub fn resting_quantity(&self, feed: &Feed, side: Side, levels: usize) -> Option<f64> {
        self.book_pricing_cache
            .borrow_mut()
            .resting_quantity(feed, side, levels)
    }

    pub fn price_for_resting_quantity(
        &self,
        feed: &Feed,
        resting_side: Side,
        levels: usize,
        max_size: Option<f64>,
        max_depth_bps: f64,
    ) -> Option<f64> {
        self.book_pricing_cache
            .borrow_mut()
            .price_for_resting_quantity(feed, resting_side, levels, max_size, max_depth_bps)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_reads_match_snapshots_across_updates_and_clones() {
        let mut input = Dependency::new("test".into());
        let mut ctx = SignalContext::new(
            [(input.id.clone(), 0)].into_iter().collect(),
            vec![SignalSnapshot {
                value: SignalValue::Integer(42),
                is_valid: true,
            }],
        );
        input.resolve(&ctx);
        let original = ctx.clone();
        for (value, is_valid) in [
            (SignalValue::Text("missing".into()), true),
            (SignalValue::Number(1.0), false),
            (SignalValue::Number(f64::NAN), false),
            (SignalValue::Integer(i128::MAX), true),
            (SignalValue::Number(-0.0), true),
        ] {
            ctx.update_snapshot(0, SignalSnapshot { value, is_valid });
            assert_eq!(
                ctx.valid_finite_number(&input).map(f64::to_bits),
                ctx.valid_number(&input)
                    .filter(|n| n.is_finite())
                    .map(f64::to_bits)
            );
        }
        assert_eq!(original.valid_finite_number(&input), Some(42.0));
    }
}
