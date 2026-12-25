//! Split missed trades between an in-place modify's two strategy orders.
//!
//! Both share one exchange order ID, so a trade does not say which limit it
//! ran at. If the modify tightened the limit (a lower buy or higher sell),
//! fills from before it can be worse than the child's limit, and execution
//! validation refuses them there. They belong to the parent.
use super::order::Order;
use super::{RestOrderStatus, RestTrade};
use crate::binance::units::OrderUnits;
use crate::worker::Stamp;
use monte_core::{InternalOrderId, Side};
use monte_execution::ExecutionError;
use std::collections::{BTreeMap, HashSet};

/// A modify the order query showed as applied, waiting for the order's missed
/// trades before the child takes over.
#[derive(Debug)]
pub(crate) struct HeldModify {
    pub(crate) parent: InternalOrderId,
    pub(crate) child: InternalOrderId,
    pub(crate) status: RestOrderStatus,
    pub(crate) orig_qty: Option<u64>,
    pub(crate) stamp: Stamp,
}

fn worse(side: Side, price: u64, limit: u64) -> bool {
    match side {
        Side::Buy => price > limit,
        Side::Sell => price < limit,
    }
}

/// Whether a missed fill at the parent's limit could be invalid on the child.
pub(crate) fn needs_split<C>(
    parent: &Order<C>,
    child: &Order<C>,
    status: &RestOrderStatus,
) -> bool {
    status.executed > parent.live.executed()
        && parent
            .price_ticks
            .zip(child.price_ticks)
            .is_some_and(|(old, new)| worse(parent.live.side(), old, new))
}

impl HeldModify {
    /// The missed trades that ran before the modify, oldest first: every one
    /// up to the last that is worse than the child's limit. `None` while the
    /// history does not yet add up to the queried total, since a missing
    /// earlier trade could still belong to the parent.
    pub(crate) fn parent_trades<'a, C>(
        &self,
        trades: &'a [RestTrade],
        seen: &HashSet<u64>,
        parent: &Order<C>,
        child: &Order<C>,
        units: &OrderUnits,
    ) -> Result<Option<Vec<&'a RestTrade>>, ExecutionError> {
        let missed: BTreeMap<u64, &RestTrade> = trades
            .iter()
            .filter(|t| t.order_id == self.status.order_id && !seen.contains(&t.trade_id))
            .map(|t| (t.trade_id, t))
            .collect();
        let mut total = parent.live.executed();
        let mut before_modify = 0;
        for (index, trade) in missed.values().enumerate() {
            let steps = units
                .qty_from_str(&trade.qty_str)
                .map_err(ExecutionError::new)?;
            total = total.saturating_add(steps);
            let price = units.price_to_ticks(trade.price);
            if child
                .price_ticks
                .is_some_and(|limit| worse(child.live.side(), price, limit))
            {
                before_modify = index + 1;
            }
        }
        if total != self.status.executed {
            return Ok(None);
        }
        Ok(Some(missed.into_values().take(before_modify).collect()))
    }
}
