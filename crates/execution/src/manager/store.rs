use super::{BTreeMap, InternalOrderId, LiveOrder};
use std::sync::OnceLock;

// A bounded direct-mapped window. Retained orders can outlive a wrap,
// so occupied slots never get overwritten. Group accounting IDs use overflow.
const SLOTS: usize = 64;

pub(super) struct OrderStore {
    recent: Box<[Option<LiveOrder>]>,
    // Keep tree nodes small even when many retained orders spill.
    overflow: BTreeMap<InternalOrderId, Box<LiveOrder>>,
    // Never populated by the live scan paths. Invalidate before any mutation.
    sorted: OnceLock<BTreeMap<InternalOrderId, LiveOrder>>,
}

impl Default for OrderStore {
    fn default() -> Self {
        Self {
            recent: vec![None; SLOTS].into_boxed_slice(),
            overflow: BTreeMap::new(),
            sorted: OnceLock::new(),
        }
    }
}

impl OrderStore {
    pub(super) fn values(&self) -> impl Iterator<Item = &LiveOrder> {
        self.recent
            .iter()
            .flatten()
            .chain(self.overflow.values().map(Box::as_ref))
    }

    pub(super) fn ordered_values(&self) -> impl ExactSizeIterator<Item = &LiveOrder> {
        // Only the bounded window needs sorting. Merge it with the ordered overflow.
        let mut recent = self
            .recent
            .iter()
            .flatten()
            .collect::<smallvec::SmallVec<[_; SLOTS]>>();
        recent.sort_unstable_by(|a, b| a.internal_order_id.cmp(&b.internal_order_id));
        let mut recent = recent.into_iter().peekable();
        let mut stored = self.overflow.values().map(Box::as_ref).peekable();
        // Each step consumes one order. Keep the exact length so Vec can reserve once.
        (0..recent.len() + stored.len()).map(move |_| {
            match (recent.peek(), stored.peek()) {
                (Some(x), Some(y)) if x.internal_order_id < y.internal_order_id => recent.next(),
                (_, Some(_)) => stored.next(),
                _ => recent.next(),
            }
            .expect("merge length matches retained orders")
        })
    }

    pub(super) fn sorted(&self) -> &BTreeMap<InternalOrderId, LiveOrder> {
        self.sorted.get_or_init(|| {
            self.values()
                .map(|order| (order.internal_order_id.clone(), order.clone()))
                .collect()
        })
    }

    pub(super) fn insert_pending(&mut self, order: LiveOrder) {
        self.sorted.take();
        let slot = &mut self.recent[order.nonce as usize % SLOTS];
        if slot.is_none() {
            *slot = Some(order);
        } else {
            self.overflow
                .insert(order.internal_order_id.clone(), Box::new(order));
        }
    }

    // Fully filled records are retained indefinitely. Move them off
    // the direct path on fill so they cannot pin slots forever.
    pub(super) fn archive_fill(&mut self, id: &InternalOrderId) {
        if let Some(n) = id.nonce_hint() {
            let slot = &mut self.recent[n as usize % SLOTS];
            if slot.as_ref().is_some_and(|o| {
                o.internal_order_id == *id && o.status == crate::OrderStatus::Filled
            }) {
                self.sorted.take();
                let order = slot.take().unwrap();
                self.overflow
                    .insert(order.internal_order_id.clone(), Box::new(order));
            }
        }
    }

    pub(super) fn insert_group(
        &mut self,
        id: InternalOrderId,
        order: LiveOrder,
    ) -> Option<LiveOrder> {
        self.sorted.take();
        self.overflow.insert(id, Box::new(order)).map(|o| *o)
    }

    pub(super) fn get(&self, id: &InternalOrderId) -> Option<&LiveOrder> {
        if let Some(n) = id.nonce_hint()
            && let Some(o) = &self.recent[n as usize % SLOTS]
            && o.internal_order_id == *id
        {
            return Some(o);
        }
        self.overflow.get(id).map(Box::as_ref)
    }

    pub(super) fn contains_key(&self, id: &InternalOrderId) -> bool {
        self.get(id).is_some()
    }

    pub(super) fn get_mut(&mut self, id: &InternalOrderId) -> Option<&mut LiveOrder> {
        self.sorted.take();
        if let Some(n) = id.nonce_hint()
            && let Some(o) = &mut self.recent[n as usize % SLOTS]
            && o.internal_order_id == *id
        {
            return Some(o);
        }
        self.overflow.get_mut(id).map(Box::as_mut)
    }

    pub(super) fn remove(&mut self, id: &InternalOrderId) -> Option<LiveOrder> {
        self.sorted.take();
        if let Some(n) = id.nonce_hint() {
            let slot = &mut self.recent[n as usize % SLOTS];
            if slot.as_ref().is_some_and(|o| o.internal_order_id == *id) {
                return slot.take();
            }
        }
        self.overflow.remove(id).map(|o| *o)
    }
}

impl std::ops::Index<&InternalOrderId> for OrderStore {
    type Output = LiveOrder;
    fn index(&self, id: &InternalOrderId) -> &LiveOrder {
        self.get(id).expect("missing order")
    }
}

#[cfg(test)]
impl super::OrderManager {
    pub(crate) fn direct_order_count(&self) -> usize {
        self.orders.recent.iter().flatten().count()
    }
}
