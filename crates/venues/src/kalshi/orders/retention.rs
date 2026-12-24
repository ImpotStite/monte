use super::KalshiOrderTracker;
use crate::kalshi::live::FILL_LOOKBACK_SECS;
use monte_core::Timestamp;

impl KalshiOrderTracker {
    pub(super) fn remember_trade(&mut self, id: &str, ts_ms: Option<u64>, now: Timestamp) -> bool {
        if id.is_empty() {
            return true;
        }
        if self.seen_trade_ids.contains_key(id) {
            return false;
        }
        let received_secs = now / 1_000_000_000;
        let venue_secs = ts_ms.unwrap_or_default() / 1_000;
        self.seen_trade_ids
            .insert(id.to_owned(), received_secs.max(venue_secs) as i64);
        true
    }

    /// Run on the connected worker's heartbeat, never in the middle of recovery.
    /// Keep terminal orders for delayed fills and retain deduplication keys for
    /// every trade that an inclusive REST lookback could still return.
    pub(in crate::kalshi) fn prune(&mut self, now: Timestamp, min_fill_secs: i64) {
        let cutoff = now.saturating_sub(FILL_LOOKBACK_SECS as u64 * 1_000_000_000);
        self.seen_trade_ids
            .retain(|_, seconds| *seconds >= min_fill_secs);
        self.orders.retain(|_, order| {
            if order.terminal_at.is_none_or(|ended| ended >= cutoff) {
                return true;
            }
            self.by_cloid.remove(&order.client_order_id);
            // A later amend may now own the same venue ID.
            if let Some(vid) = order.core.venue().map(|v| v.as_str())
                && self.by_venue_id.get(vid) == Some(&order.core.id)
            {
                self.by_venue_id.remove(vid);
            }
            self.successors.remove(&order.core.id);
            false
        });
    }
}

#[cfg(test)]
mod tests {
    use super::super::{KalshiCategory, KalshiMarketRules, TrackedOrder};
    use super::*;
    use monte_core::{InternalOrderId, Side};

    fn tracker() -> KalshiOrderTracker {
        let rules = KalshiMarketRules {
            category: KalshiCategory::Event,
            ticker: "KXTEST".into(),
            contract_size: 1.0,
            min_tick_ticks: 100,
            price_bands: vec![],
            min_qty_lots: 100,
            qty_step_lots: 100,
            fractional_trading_enabled: false,
            exchange_index: None,
            market_version: None,
        };
        KalshiOrderTracker::new(rules, "test".into(), 0)
    }

    #[test]
    fn pruning_preserves_active_amends_and_deduplication_at_the_watermark() {
        let mut tracker = tracker();
        let parent = InternalOrderId::from("parent");
        let child = InternalOrderId::from("child");
        let second = 1_000_000_000;
        for (id, client, terminal_at) in [
            (parent.clone(), "old", Some(second)),
            (child.clone(), "current", None),
        ] {
            let mut core =
                crate::recovery::Order::submitted_lots(id.clone(), Side::Buy, 100, false);
            core.state = crate::recovery::OrderState::Accepted("shared".into());
            let order = TrackedOrder {
                core,
                client_order_id: client.into(),
                terminal_at,
                closure_stamp: None,
            };
            tracker.orders.insert(id.clone(), order);
            tracker.by_cloid.insert(client.into(), id.clone());
            tracker.by_venue_id.insert("shared".into(), id);
        }
        tracker.successors.insert(parent.clone(), child.clone());
        tracker.remember_trade("old", Some(1000), second);
        tracker.remember_trade("boundary", Some(2000), 2 * second);
        let window = FILL_LOOKBACK_SECS as u64 * second;
        tracker.prune(window + second, 1);
        assert!(tracker.orders.contains_key(&parent));
        assert_eq!(tracker.successors.get(&parent), Some(&child));
        tracker.prune(window + 2 * second, 2);
        assert_eq!(tracker.orders.len(), 1);
        assert!(tracker.successors.is_empty());
        assert!(!tracker.by_cloid.contains_key("old"));
        assert_eq!(tracker.by_venue_id["shared"], child);
        assert!(!tracker.seen_trade_ids.contains_key("old"));
        assert!(!tracker.remember_trade("boundary", Some(2000), window + 2 * second));
        tracker.orders.get_mut(&child).unwrap().terminal_at = Some(window + 3 * second);
        tracker.prune(2 * window + 4 * second, 4);
        assert!(tracker.orders.is_empty());
        assert!(tracker.by_cloid.is_empty());
        assert!(tracker.by_venue_id.is_empty());
        assert!(tracker.seen_trade_ids.is_empty());
    }
}
