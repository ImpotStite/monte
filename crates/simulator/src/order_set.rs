use monte_core::InternalOrderId;
use std::collections::{BTreeMap, BTreeSet};

/// A set of one strategy's orders, such as those that fully filled, kept for
/// the whole run.
///
/// A batch can send millions of orders, so each is one bit at its number. The
/// order manager numbers a strategy's orders from 1 without gaps, whatever
/// their Actor or side, and a simulator serves one strategy, so a number
/// names one order. Only the numbers near an order in the set take space: any
/// number of others can come between two that are in it.
#[derive(Debug, Default)]
pub(crate) struct OrderSet {
    /// 64 orders to an entry, keyed by their number divided by 64.
    by_nonce: BTreeMap<u64, u64>,
    /// Orders whose ID holds no number.
    other: BTreeSet<InternalOrderId>,
}

impl OrderSet {
    pub(crate) fn insert(&mut self, order: &InternalOrderId) {
        if let Some((word, bit)) = word_and_bit(order) {
            *self.by_nonce.entry(word).or_default() |= bit;
        } else {
            self.other.insert(order.clone());
        }
    }

    pub(crate) fn contains(&self, order: &InternalOrderId) -> bool {
        match word_and_bit(order) {
            Some((word, bit)) => self.by_nonce.get(&word).is_some_and(|bits| bits & bit != 0),
            None => self.other.contains(order),
        }
    }
}

fn word_and_bit(order: &InternalOrderId) -> Option<(u64, u64)> {
    let nonce = order.nonce_hint()?;
    Some((nonce / 64, 1 << (nonce % 64)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remembers_only_the_orders_that_filled() {
        let id = |text: &str| InternalOrderId::from(text);
        let orders = [
            "s|a|buy|1",
            "s|b|sell|64",
            "s|a|buy|18446744073709551615",
            "external",
        ];
        let mut filled = OrderSet::default();
        for order in orders {
            filled.insert(&id(order));
        }
        for order in orders {
            assert!(filled.contains(&id(order)), "{order}");
        }
        for order in ["s|a|buy|2", "s|a|buy|65", "s|a|buy|9999", "unknown"] {
            assert!(!filled.contains(&id(order)), "{order}");
        }
        assert_eq!(filled.other.len(), 1);
    }

    /// A case can send any number of orders that never fill before one does.
    #[test]
    fn stays_compact_after_a_long_gap() {
        let id = |nonce: u64| InternalOrderId::from(format!("s|a|buy|{nonce}"));
        let mut filled = OrderSet::default();
        for nonce in (65_600..65_728).chain(10_000_000..10_000_064) {
            filled.insert(&id(nonce));
        }
        assert!(filled.other.is_empty());
        assert_eq!(filled.by_nonce.len(), 3);
        assert!(filled.contains(&id(65_727)));
        assert!(!filled.contains(&id(65_728)));
    }
}
