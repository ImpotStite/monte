//! Aftermath Perpetuals on Sui.

pub mod balances;
pub mod definition;
pub mod order_entry;

/// The least an order may be worth, in USD: every market's `min_order_usd_value`,
/// which recordings do not hold.
pub const MIN_ORDER_NOTIONAL: f64 = 1.0;
