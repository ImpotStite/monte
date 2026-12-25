//! Common operations for passive book flow. Projections choose their window,
//! weighting, and how to revise an earlier contribution after a partial fill.
use crate::BuildError;
use monte_config::SignalConfig;
use monte_core::Side;
use monte_feed::{Feed, TradeUpdate};
use rustc_hash::FxHashMap;
use std::collections::hash_map::Entry;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Unit {
    Notional,
    Base,
    Normalized,
}

impl Unit {
    pub(super) fn parse(config: &SignalConfig, default: Self) -> Result<Self, BuildError> {
        let Some(raw) = config.params.get("unit") else {
            return Ok(default);
        };
        let Some(s) = raw.as_str() else {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "unit".to_owned(),
                message: "must be a string".to_owned(),
            });
        };
        match s {
            "notional" => Ok(Self::Notional),
            "base" => Ok(Self::Base),
            "normalized" => Ok(Self::Normalized),
            other => Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "unit".to_owned(),
                message: format!("must be notional, base, or normalized, got {other}"),
            }),
        }
    }

    pub(super) fn price_weight(self, price: f64) -> f64 {
        match self {
            Self::Base => 1.0,
            Self::Notional | Self::Normalized => price,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct BboState {
    pub(super) bid_price: f64,
    pub(super) bid_qty: f64,
    pub(super) ask_price: f64,
    pub(super) ask_qty: f64,
}

pub(super) fn valid_book_bbo(feed: &Feed) -> Option<(f64, BboState)> {
    if !feed.is_valid() {
        return None;
    }
    let bid = feed.best_bid()?;
    let ask = feed.best_ask()?;
    if bid.price > 0.0 && ask.price > 0.0 && bid.price <= ask.price {
        Some((
            (bid.price + ask.price) * 0.5,
            BboState {
                bid_price: bid.price,
                bid_qty: bid.quantity,
                ask_price: ask.price,
                ask_qty: ask.quantity,
            },
        ))
    } else {
        None
    }
}

/// Merge two best-first price streams. A missing level has zero quantity.
/// Both callers choose the visible window before interpreting a change.
pub(super) fn visit_levels<const BID: bool>(
    previous: &[(f64, f64)],
    current: impl Iterator<Item = (f64, f64)>,
    mut visit: impl FnMut(f64, f64, f64),
) {
    let mut previous = previous.iter().copied();
    let mut current = current;
    let mut old = previous.next();
    let mut new = current.next();
    loop {
        match (old, new) {
            (Some((p, a)), Some((q, b))) if p == q => {
                visit(p, a, b);
                old = previous.next();
                new = current.next();
            }
            (Some((p, a)), Some((q, _))) if (p > q) == BID => {
                visit(p, a, 0.);
                old = previous.next();
            }
            (_, Some((q, b))) => {
                visit(q, 0., b);
                new = current.next();
            }
            (Some((p, a)), None) => {
                visit(p, a, 0.);
                old = previous.next();
            }
            (None, None) => break,
        }
    }
}

// Feed levels are compared by exact price. Valid prices are finite and positive.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct Level {
    bid: bool,
    price: u64,
}

impl Level {
    pub(super) fn new(resting: Side, price: f64) -> Self {
        Self {
            bid: resting == Side::Buy,
            price: price.to_bits(),
        }
    }

    pub(super) fn execution(taker: Side, price: f64) -> Self {
        Self {
            bid: taker == Side::Sell,
            price: price.to_bits(),
        }
    }
}

/// A leading trade can also clear better prices. Only the reduction at
/// the execution price uses up the print. Keep the rest as passive flow.
pub(super) struct Execution {
    pub(super) level: Level,
    pub(super) remaining: f64,
}

impl Execution {
    pub(super) fn new(trade: &TradeUpdate) -> Self {
        Self {
            level: Level::execution(trade.side, trade.price),
            remaining: trade.size,
        }
    }

    pub(super) fn residual(&mut self, level: Level, before: f64, mut removed: f64) -> f64 {
        if self.level == level {
            consume_quantity(&mut removed, &mut self.remaining, before);
        }
        removed
    }
}

#[derive(Clone, Debug)]
struct Pending<T> {
    level: Level,
    linked: bool,
    next: usize,
    before: f64,
    qty: f64,
    effect: T,
}

// Append in callback order. Most packets have only one kind of update, so
// build price queues only when an opposite update actually needs a match.
// Indices into one reusable buffer avoid allocating a deque per price.
#[derive(Clone, Debug, Default)]
pub(super) struct PendingLevels<T> {
    parts: Vec<Pending<T>>,
    indexed: usize,
    queues: FxHashMap<Level, Queue>,
}

#[derive(Clone, Debug)]
struct Queue {
    head: usize,
    tail: usize,
}

const END: usize = usize::MAX;

impl<T> PendingLevels<T> {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            parts: Vec::with_capacity(capacity),
            indexed: 0,
            queues: FxHashMap::default(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    pub(super) fn push(&mut self, level: Level, linked: bool, before: f64, qty: f64, effect: T) {
        self.parts.push(Pending {
            level,
            linked,
            next: END,
            before,
            qty,
            effect,
        });
    }

    pub(super) fn clear(&mut self) {
        self.parts.clear();
        self.indexed = 0;
        self.queues.clear();
    }

    fn index_new(&mut self) {
        for i in self.indexed..self.parts.len() {
            match self.queues.entry(self.parts[i].level) {
                Entry::Vacant(slot) => {
                    slot.insert(Queue { head: i, tail: i });
                }
                Entry::Occupied(mut slot) => {
                    let q = slot.get_mut();
                    if self.parts[i].linked {
                        self.parts[i].next = q.head;
                        q.head = i;
                    } else {
                        self.parts[q.tail].next = i;
                        q.tail = i;
                    }
                }
            }
        }
        self.indexed = self.parts.len();
    }

    /// Match in base units. Each output revises its own contribution using the
    /// original and remaining quantity of each matched part.
    pub(super) fn consume(
        &mut self,
        level: Level,
        qty: &mut f64,
        before: f64,
        mut revise: impl FnMut(&mut T, f64, f64),
    ) {
        if self.parts.is_empty() || *qty == 0. {
            return;
        }
        let mut consume = |part: &mut Pending<T>, qty: &mut f64| {
            let original = part.qty;
            consume_quantity(&mut part.qty, qty, part.before.max(before));
            revise(&mut part.effect, original, part.qty);
        };
        // A TradeOrder delivers its print immediately after its reduction.
        // Handle that pair directly, keeping any dust at the front of its queue.
        if self.indexed < self.parts.len()
            && let Some(last) = self.parts.last_mut()
            && last.linked
            && last.level == level
        {
            consume(last, qty);
            if last.qty == 0. {
                self.parts.pop();
            }
            if *qty == 0. {
                return;
            }
        }
        self.index_new();
        if let Some(q) = self.queues.get_mut(&level) {
            while *qty > 0. {
                let part = &mut self.parts[q.head];
                consume(part, qty);
                if part.qty > 0. {
                    break;
                }
                if part.next == END {
                    self.queues.remove(&level);
                    break;
                }
                q.head = part.next;
            }
        }
    }
}

// Subtracting two displayed quantities can lose precision at the scale of
// the original level. Avoid amplifying those few ulps with power=0 or 0.5.
pub(super) fn consume_quantity(a: &mut f64, b: &mut f64, before: f64) {
    if (*a - *b).abs() <= 4. * f64::EPSILON * before {
        *a = 0.;
        *b = 0.;
    } else {
        let matched = a.min(*b);
        *a -= matched;
        *b -= matched;
    }
}
