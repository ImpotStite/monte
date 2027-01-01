//! The transactions a strategy sends on Crystal and Uniswap. As live, each
//! request is its own, and on Uniswap the venue also withdraws an order that
//! has filled, before the price can turn back.

use monte_core::OrderType;
use monte_execution::OrderRequest;
use monte_venues::{clmm::venue::ClmmGas, crystal::CrystalGas};

/// What each transaction pays gas for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DexGas {
    pub(super) place: u64,
    pub(super) replace: u64,
    pub(super) cancel: u64,
    pub(super) ioc: u64,
}

impl DexGas {
    /// The live venue's limits, all of which Monad charges.
    pub(super) fn crystal() -> Self {
        let live = CrystalGas::default();
        Self {
            place: live.place,
            replace: live.replace,
            cancel: live.cancel,
            ioc: live.ioc,
        }
    }

    /// The live venue's limits where the chain charges them. Elsewhere, the
    /// middle of what simulated `MonteClmmExecutor` calls used on Ethereum,
    /// Arbitrum and Base in late December 2026, over v3, v4, and ticks with
    /// and without liquidity. They were within 25% of it.
    pub(super) fn uniswap(bills_gas_limit: bool) -> Self {
        if !bills_gas_limit {
            return Self {
                place: 270_000,
                replace: 290_000,
                cancel: 120_000,
                ioc: 120_000,
            };
        }
        let live = ClmmGas::default();
        Self {
            place: live.place,
            replace: live.replace,
            cancel: live.cancel,
            ioc: live.ioc,
        }
    }

    pub(super) fn limits(&self, requests: &[OrderRequest]) -> Vec<u64> {
        requests
            .iter()
            .map(|request| match request {
                OrderRequest::Submit(submit) if submit.order_type == OrderType::Ioc => self.ioc,
                OrderRequest::Submit(_) => self.place,
                OrderRequest::Replace(_) => self.replace,
                OrderRequest::Cancel(_) => self.cancel,
            })
            .collect()
    }
}
