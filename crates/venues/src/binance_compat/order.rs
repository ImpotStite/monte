//! One exchange order can span multiple strategy orders. Wire IDs and
//! outstanding requests stay here. The ledger owns execution and closure.
use super::{FillInput, RestOrderStatus};
use crate::recovery::live::{Execution, LiveOrder};
use crate::worker::{Stamp, VenueEvent};
use monte_core::InternalOrderId;
use monte_execution::{ExecutionError, FillLiquidity, RejectReason};
use std::collections::HashMap;

#[derive(Debug)]
pub(crate) struct Order<C> {
    pub live: LiveOrder,
    pub client_order_id: String,
    pub order_id: Option<u64>,
    pub post_only: bool,
    pub placing: bool,
    pub cancel: C,
    pub cancel_early: bool,
    pub pending_replace: Option<InternalOrderId>,
    // The submitted limit, to recognize a price-only amendment.
    pub price_ticks: Option<u64>,
    // Based tracks targeted cancel-all retries.
    pub cancel_all_followup: bool,
}

impl<C> Order<C> {
    // A newer trade ID cannot be used as a lower bound while the ledger
    // still expects earlier executions. Replay from session start instead.
    pub(crate) fn replay_watermark(
        orders: &HashMap<InternalOrderId, Self>,
        latest: Option<u64>,
    ) -> Option<u64> {
        latest.filter(|_| {
            !orders
                .values()
                .any(|order| order.live.reported() > order.live.executed())
        })
    }

    pub(crate) fn transfer(
        &mut self,
        child: &mut Self,
        oid: Option<u64>,
        orig_qty: Option<u64>,
        stamp: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let total = orig_qty.unwrap_or(child.live.quantity());
        self.live.supersede(&mut child.live, total, stamp, events)?;
        self.pending_replace = None;
        child.order_id = oid.or(self.order_id);
        child.placing = false;
        child.accept(stamp, events);
        Ok(())
    }

    pub(crate) fn observe_rest(&mut self, info: &RestOrderStatus) -> Result<(), ExecutionError> {
        if info.status == "REJECTED" && info.executed != 0 {
            return Err(ExecutionError::new("rejected order reports executions"));
        }
        self.live.observe(
            info.executed,
            info.ends_order() || info.status == "REJECTED",
        )
    }

    pub(crate) fn settle_order(
        orders: &mut HashMap<InternalOrderId, Self>,
        id: &InternalOrderId,
        info: &RestOrderStatus,
        cancel_pending: bool,
        at: Stamp,
        now: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = orders.get_mut(id) else {
            return Ok(());
        };
        if !info.reconciled(order.live.executed(), order.live.reported()) {
            return Ok(());
        }
        let Some(reason) = order.settle(
            info,
            cancel_pending || order.pending_replace.is_some(),
            at,
            events,
        )?
        else {
            return Ok(());
        };
        let parent_cloid = order.client_order_id.clone();
        if let Some(child_id) = order.pending_replace.take()
            && let Some(child) = orders.get_mut(&child_id)
            && !child.live.complete()
            && !child.live.accepted()
            && child.client_order_id == parent_cloid
        {
            child.live.reject(reason, now, events)?;
        }
        Ok(())
    }

    pub(crate) fn accept(&mut self, at: Stamp, events: &mut Vec<VenueEvent>) {
        let venue = self.order_id.map(|id| id.to_string());
        self.live.accept(
            venue.as_deref().unwrap_or(&self.client_order_id),
            at,
            events,
        );
    }

    pub(crate) fn end(
        &mut self,
        total: u64,
        cancelled: bool,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if self.live.complete() {
            return self.live.closure().check(false, total, at);
        }
        if cancelled {
            self.live.cancel();
        } else {
            self.live.cancel_refused();
        }
        self.live
            .report(&self.client_order_id, total, Some(at), None, events)
    }

    pub(crate) fn execute(
        &mut self,
        input: &FillInput<'_>,
        id: String,
        steps: u64,
        quantity: f64,
        fee_quote: f64,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.live.rejected() || self.live.complete() {
            return Err(ExecutionError::new(format!(
                "fill for rejected order or completed order {}",
                self.live.id()
            )));
        }
        let mut events = Vec::new();
        // Stage the cumulative observation and trade together. A bad trade
        // must not advance the terminal total or publish an acceptance.
        let mut live = self.live.clone();
        if input.order_id > 0 {
            live.bind(&input.order_id.to_string())?;
        }
        if let Some((total, terminal)) = input.report {
            live.report(
                &self.client_order_id,
                total,
                terminal.then_some(input.stamp),
                None,
                &mut events,
            )?;
        }
        live.execute(
            &self.client_order_id,
            Execution {
                id,
                steps,
                side: live.side(),
                price: input.price,
                quantity,
                fee_quote,
                liquidity: if input.is_maker {
                    FillLiquidity::Passive
                } else {
                    FillLiquidity::Aggressive
                },
                at: input.stamp,
            },
            &mut events,
        )?;
        self.live = live;
        self.placing = false;
        if input.order_id > 0 {
            self.order_id = Some(input.order_id);
        }
        Ok(events)
    }

    fn settle(
        &mut self,
        info: &RestOrderStatus,
        cancel_pending: bool,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<Option<RejectReason>, ExecutionError> {
        if self.live.complete() {
            return Ok(Some(RejectReason::ReplacedOrderGone));
        }
        match info.status.as_str() {
            _ if info.ends_order() => {
                self.end(
                    info.executed,
                    cancel_pending && matches!(info.status.as_str(), "FILLED" | "CANCELED"),
                    at,
                    events,
                )?;
                Ok(Some(RejectReason::NotSent(
                    "modify interrupted by reconnect".to_owned(),
                )))
            }
            "REJECTED" => {
                self.live.reject(
                    RejectReason::VenueError("order rejected by venue".into()),
                    at,
                    events,
                )?;
                Ok(Some(RejectReason::ReplacedOrderGone))
            }
            _ => Ok(None),
        }
    }
}
