use monte_core::{InstrumentId, InternalOrderId};
use std::collections::BTreeMap;

/// How far past the last order the table may grow at once, so an ID whose
/// number is not one of ours cannot make it allocate without bound.
const MAX_GAP: usize = 1 << 16;

/// The instrument of every order a case has sent, for the whole run: a
/// response names only its order, and can arrive after the order manager has
/// pruned it.
///
/// A case can send a million orders a day and a batch holds many cases, so an
/// order costs two bytes here. The order manager numbers orders from 1 without
/// gaps, and each entry sits at its order's number.
#[derive(Debug, Default)]
pub(crate) struct OrderInstruments {
    /// The distinct instruments seen, of which a case has a handful.
    instruments: Vec<InstrumentId>,
    /// One more than the order's index into `instruments`, or 0 for none.
    by_nonce: Vec<u16>,
    /// Orders whose ID holds no usable number.
    other: BTreeMap<InternalOrderId, InstrumentId>,
}

impl OrderInstruments {
    pub(crate) fn insert(&mut self, order: &InternalOrderId, instrument: &InstrumentId) {
        if let Some(slot) = self.slot(order)
            && let Some(entry) = self.entry(instrument)
        {
            if slot >= self.by_nonce.len() {
                self.by_nonce.resize(slot + 1, 0);
            }
            self.by_nonce[slot] = entry;
        } else {
            self.other.insert(order.clone(), instrument.clone());
        }
    }

    pub(crate) fn get(&self, order: &InternalOrderId) -> Option<&InstrumentId> {
        let entry = order
            .nonce_hint()
            .and_then(|nonce| self.by_nonce.get(usize::try_from(nonce).ok()?))
            .copied()
            .unwrap_or(0);
        match entry {
            0 => self.other.get(order),
            entry => self.instruments.get(usize::from(entry) - 1),
        }
    }

    fn slot(&self, order: &InternalOrderId) -> Option<usize> {
        let slot = usize::try_from(order.nonce_hint()?).ok()?;
        (slot <= self.by_nonce.len() + MAX_GAP).then_some(slot)
    }

    fn entry(&mut self, instrument: &InstrumentId) -> Option<u16> {
        let index = match self.instruments.iter().position(|seen| seen == instrument) {
            Some(index) => index,
            None => {
                self.instruments.push(instrument.clone());
                self.instruments.len() - 1
            }
        };
        u16::try_from(index + 1).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(text: &str) -> InternalOrderId {
        InternalOrderId::from(text)
    }

    #[test]
    fn finds_each_orders_instrument() {
        let (sol, eth) = (
            InstrumentId::from("LIGHTER.SOLUSDCP"),
            InstrumentId::from("LIGHTER.ETHUSDCP"),
        );
        let mut orders = OrderInstruments::default();
        orders.insert(&id("s|a|buy|1"), &sol);
        orders.insert(&id("s|b|sell|2"), &eth);
        orders.insert(&id("s|a|buy|4"), &sol);
        // A cancel names its order again.
        orders.insert(&id("s|a|buy|1"), &sol);

        assert_eq!(orders.get(&id("s|a|buy|1")), Some(&sol));
        assert_eq!(orders.get(&id("s|b|sell|2")), Some(&eth));
        assert_eq!(orders.get(&id("s|a|buy|3")), None);
        assert_eq!(orders.get(&id("s|a|buy|4")), Some(&sol));
        assert_eq!(orders.get(&id("s|a|buy|5")), None);
        assert_eq!(orders.instruments.len(), 2);
        assert!(orders.other.is_empty());
    }

    #[test]
    fn keeps_ids_without_a_usable_number() {
        let sol = InstrumentId::from("LIGHTER.SOLUSDCP");
        let mut orders = OrderInstruments::default();
        orders.insert(&id("external"), &sol);
        orders.insert(&id("s|a|buy|18446744073709551615"), &sol);

        assert_eq!(orders.get(&id("external")), Some(&sol));
        assert_eq!(orders.get(&id("s|a|buy|18446744073709551615")), Some(&sol));
        assert_eq!(orders.get(&id("unknown")), None);
        assert!(orders.by_nonce.is_empty());
    }
}
