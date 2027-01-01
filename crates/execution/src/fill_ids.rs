use smallvec::SmallVec;

/// The fills an order has had, sorted. Live, filled orders are kept for the
/// whole run, and most have a single fill, which is held inline: a `BTreeSet` would
/// allocate a node with room for eleven.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct FillIds(SmallVec<[Box<str>; 1]>);

impl FillIds {
    pub(crate) fn contains(&self, fill_id: &str) -> bool {
        self.position(fill_id).is_ok()
    }

    pub(crate) fn insert(&mut self, fill_id: &str) {
        if let Err(index) = self.position(fill_id) {
            self.0.insert(index, fill_id.into());
        }
    }

    fn position(&self, fill_id: &str) -> Result<usize, usize> {
        self.0.binary_search_by(|seen| seen.as_ref().cmp(fill_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holds_each_fill_once_in_order() {
        let mut ids = FillIds::default();
        assert!(!ids.contains("b"));
        for id in ["b", "c", "a", "b"] {
            ids.insert(id);
        }
        assert!(["a", "b", "c"].iter().all(|id| ids.contains(id)));
        assert!(!ids.contains("d"));
        assert_eq!(
            ids.0.iter().map(|id| &**id).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
    }
}
