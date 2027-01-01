//! The transactions a strategy would send to trade on Pendle, which Monte does
//! not trade live. Posting an order on `PENDLELOB` only signs an offer, which
//! costs nothing; canceling it or taking liquidity is a transaction.

use monte_core::OrderType;
use monte_execution::OrderRequest;

/// What each Pendle transaction pays gas for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PendleGas {
    /// A transaction that cancels one order.
    pub(super) cancel: u64,
    /// Each further order it cancels.
    pub(super) cancel_extra: u64,
    pub(super) ioc: u64,
}

impl PendleGas {
    /// Medians of transactions to Pendle's router and limit router in late
    /// December 2026, between buying and selling PT and YT. Where the chain
    /// bills the gas limit, they include the margin senders leave on it: 30%
    /// for a cancel and 50% for a swap. An IOC on `PENDLELOB` is one that
    /// takes a single maker's order; each further one adds about 140k, or
    /// 500k on Monad. The cost of canceling further orders is from
    /// `eth_estimateGas` on `cancelBatch`, with the same margin.
    pub(super) fn measured(takes_orders: bool, bills_gas_limit: bool) -> Self {
        let (cancel, cancel_extra) = if bills_gas_limit {
            (122_000, 50_000)
        } else {
            (65_000, 32_000)
        };
        let ioc = match (takes_orders, bills_gas_limit) {
            (true, true) => 1_500_000,
            (true, false) => 570_000,
            (false, true) => 900_000,
            (false, false) => 350_000,
        };
        Self {
            cancel,
            cancel_extra,
            ioc,
        }
    }

    /// Each transaction's gas for one cycle's requests: one for all its
    /// cancels, as `cancelBatch` allows, and one per IOC. A modify cancels
    /// the old order and signs the new one.
    pub(super) fn limits(&self, requests: &[OrderRequest]) -> Vec<u64> {
        let mut limits = Vec::new();
        let mut cancels = 0;
        for request in requests {
            match request {
                OrderRequest::Cancel(_) | OrderRequest::Replace(_) => cancels += 1,
                OrderRequest::Submit(submit) if submit.order_type == OrderType::Ioc => {
                    limits.push(self.ioc);
                }
                OrderRequest::Submit(_) => {}
            }
        }
        if cancels > 0 {
            limits.push(self.cancel + self.cancel_extra * (cancels - 1));
        }
        limits
    }
}
