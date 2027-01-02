//! The latest valid PnL mark of each instrument a case holds or trades.
use monte_core::{InstrumentId, Timestamp};
use serde::Serialize;
use std::collections::BTreeMap;

/// An open position valued at an old mark, because its PnL mark was invalid at
/// the end of the run.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub(crate) struct StaleMark {
    /// When the mark became invalid.
    pub(crate) open_since_ns: Timestamp,
}

/// Empty until every instrument has had a valid mark at the same time, which
/// is when the strategy first values its positions. From then on each
/// instrument keeps its own latest valid mark, so losing one does not freeze
/// the others.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct LastMarks {
    prices: BTreeMap<InstrumentId, f64>,
    invalid_since: BTreeMap<InstrumentId, Timestamp>,
}

impl LastMarks {
    pub(super) fn get(&self) -> Option<&BTreeMap<InstrumentId, f64>> {
        (!self.prices.is_empty()).then_some(&self.prices)
    }

    pub(super) fn any_invalid(&self) -> bool {
        !self.invalid_since.is_empty()
    }

    /// Record marks that are all valid. Runs for most strategy cycles, so they
    /// are copied into the map already held when it has the same instruments,
    /// which it always does once one cycle has marked.
    pub(super) fn record_all(&mut self, marks: &BTreeMap<InstrumentId, f64>) {
        self.invalid_since.clear();
        if self.prices.keys().eq(marks.keys()) {
            for (last, mark) in self.prices.values_mut().zip(marks.values()) {
                *last = *mark;
            }
        } else {
            self.prices.clone_from(marks);
        }
    }

    /// Record the marks at `at`, `None` where one is invalid.
    pub(super) fn record_each<'a>(
        &mut self,
        at: Timestamp,
        marks: impl Iterator<Item = (&'a InstrumentId, Option<f64>)>,
    ) {
        if self.prices.is_empty() {
            return;
        }
        for (instrument, mark) in marks {
            if let Some(mark) = mark {
                self.prices.insert(instrument.clone(), mark);
                self.invalid_since.remove(instrument);
            } else if !self.invalid_since.contains_key(instrument) {
                self.invalid_since.insert(instrument.clone(), at);
            }
        }
    }

    /// The instruments among `positions` still open at a mark that is no
    /// longer valid.
    pub(super) fn stale(
        &self,
        positions: &BTreeMap<InstrumentId, f64>,
    ) -> BTreeMap<InstrumentId, StaleMark> {
        self.invalid_since
            .iter()
            .filter(|(id, _)| positions.get(*id).is_some_and(|&position| position != 0.0))
            .map(|(id, &open_since_ns)| (id.clone(), StaleMark { open_since_ns }))
            .collect()
    }
}
