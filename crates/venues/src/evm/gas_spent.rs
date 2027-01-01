//! What an account's sends have spent on gas this run, summed as each
//! transaction's receipt comes in. Monad charges the gas limit, not the gas a
//! transaction used (see `fees`), so each fee is `gas_limit` times the
//! receipt's `effectiveGasPrice`, whether the transaction succeeded or reverted.

use super::chains::bills_gas_limit;
use super::hex::{parse_hex_u64, parse_hex_u128};
use std::sync::{Arc, Mutex};

const WEI_PER_MON: f64 = 1e18;

/// A running total shared by the threads that see receipts and the strategy
/// thread that reports it.
#[derive(Clone, Debug, Default)]
pub struct GasSpent(Arc<Mutex<u128>>);

impl GasSpent {
    /// Add the fee of a transaction sent with `gas_limit`, from its receipt's
    /// `effectiveGasPrice`. Adds nothing when the receipt has none.
    pub(crate) fn charge(&self, gas_limit: u64, effective_gas_price: Option<&str>) {
        let Some(price) = effective_gas_price.and_then(|price| parse_hex_u128(price).ok()) else {
            return;
        };
        let mut wei = self.0.lock().unwrap_or_else(|e| e.into_inner());
        *wei = wei.saturating_add(u128::from(gas_limit).saturating_mul(price));
    }

    /// Add the fee of a receipt using Monad's `gas_limit` billing on
    /// Monad-family chains (mainnet `143` and testnet `10143`) and standard EVM
    /// `gasUsed` billing on other chains (falling back to `gas_limit` if
    /// `gasUsed` is absent or unparseable).
    pub(crate) fn charge_for_chain(
        &self,
        chain_id: u64,
        gas_limit: u64,
        gas_used: Option<&str>,
        effective_gas_price: Option<&str>,
    ) {
        let billed = if bills_gas_limit(chain_id) {
            gas_limit
        } else {
            gas_used
                .and_then(|used| parse_hex_u64(used).ok())
                .unwrap_or(gas_limit)
        };
        self.charge(billed, effective_gas_price);
    }

    pub fn wei(&self) -> u128 {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn mon(&self) -> f64 {
        self.wei() as f64 / WEI_PER_MON
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::chains::{MONAD_CHAIN_ID, MONAD_TESTNET_CHAIN_ID};

    #[test]
    fn charges_the_gas_limit_at_the_effective_price() {
        let gas = GasSpent::default();
        // 375,000 gas at 102 gwei.
        gas.charge(375_000, Some("0x17bfac7c00"));
        gas.clone().charge(315_000, Some("0x17bfac7c00"));
        gas.charge(315_000, None);
        assert_eq!(gas.wei(), 690_000 * 102_000_000_000);
        assert!((gas.mon() - 0.07038).abs() < 1e-12);
    }

    #[test]
    fn charges_gas_used_on_non_monad_chains_and_gas_limit_on_monad() {
        let monad = GasSpent::default();
        // 450,000 limit, 150,000 used (0x249f0), 10 gwei (0x2540be400).
        monad.charge_for_chain(
            MONAD_CHAIN_ID,
            450_000,
            Some("0x249f0"),
            Some("0x2540be400"),
        );
        assert_eq!(monad.wei(), 450_000 * 10_000_000_000);

        let testnet = GasSpent::default();
        testnet.charge_for_chain(
            MONAD_TESTNET_CHAIN_ID,
            450_000,
            Some("0x249f0"),
            Some("0x2540be400"),
        );
        assert_eq!(testnet.wei(), 450_000 * 10_000_000_000);

        let base = GasSpent::default();
        base.charge_for_chain(8453, 450_000, Some("0x249f0"), Some("0x2540be400"));
        assert_eq!(base.wei(), 150_000 * 10_000_000_000);

        // Falls back to gas_limit if gasUsed is missing.
        let fallback = GasSpent::default();
        fallback.charge_for_chain(8453, 450_000, None, Some("0x2540be400"));
        assert_eq!(fallback.wei(), 450_000 * 10_000_000_000);
    }
}
