mod accumulator;
mod aggregate;
mod aggressor_trade_impulse;
mod blockchain_attr;
mod bollinger_band;
mod book_activity_impulse;
mod book_field;
mod book_price;
mod book_signal;
mod candle_field;
mod cond;
mod constant;
mod ema;
mod ew_covariance;
mod expression;
mod external_scalar;
mod hold;
mod implied_apy;
mod invalid;
mod linear_combination;
mod market_data_counter;
mod microprice;
mod midpoint;
mod now;
mod passive_flow;
mod passive_ofi_impulse;
mod previous_packet;
mod price_for_notional;
mod price_for_resting_quantity;
mod price_for_size;
mod realized_apy;
mod rolling_rank;
mod time_clock;
mod time_lag;
mod time_to_expiry;
mod trade_attr_impulse;
mod trade_impact_impulse;
mod trade_packet_accumulator_impulse;
mod tree_ensemble;
mod volume_clocked_ema;
mod weighted_ema;

pub(crate) use accumulator::build_accumulator_signal;
pub(crate) use aggregate::build_aggregate_signal;
pub(crate) use aggressor_trade_impulse::AggressorTradeFactory;
pub(crate) use blockchain_attr::build_blockchain_attr_signal;
pub(crate) use bollinger_band::BollingerBandFactory;
pub(crate) use book_activity_impulse::BookActivityFactory;
pub(crate) use book_field::build_book_field_signal;
pub(crate) use candle_field::build_candle_field_signal;
pub(crate) use cond::build_cond_signal;
pub(crate) use constant::build_constant_signal;
pub(crate) use ema::build_ema_signal;
pub(crate) use ew_covariance::EwCovarianceFactory;
pub(crate) use expression::build_expression_signal;
pub(crate) use external_scalar::build_external_scalar_signal;
pub(crate) use hold::build_hold_signal;
pub(crate) use implied_apy::build_implied_apy_signal;
pub(crate) use invalid::build_invalid_signal;
pub(crate) use linear_combination::build_linear_combination_signal;
pub(crate) use market_data_counter::build_market_data_counter_signal;
pub(crate) use microprice::build_microprice_signal;
pub(crate) use midpoint::build_midpoint_signal;
pub(crate) use now::build_now_signal;
pub(crate) use passive_ofi_impulse::PassiveOfiFactory;
pub(crate) use previous_packet::build_previous_packet_signal;
pub(crate) use price_for_notional::build_price_for_notional_signal;
pub(crate) use price_for_resting_quantity::build_price_for_resting_quantity_signal;
pub(crate) use price_for_size::build_price_for_size_signal;
pub(crate) use realized_apy::build_realized_apy_signal;
pub(crate) use rolling_rank::RollingRankFactory;
pub(crate) use time_clock::build_time_clock_signal;
pub use time_clock::time_clock_interval_ns;
pub(crate) use time_lag::build_time_lag_signal;
pub(crate) use time_to_expiry::build_time_to_expiry_signal;
pub(crate) use trade_attr_impulse::build_trade_attr_impulse_signal;
pub(crate) use trade_impact_impulse::build_trade_impact_impulse_signal;
pub(crate) use trade_packet_accumulator_impulse::TradePacketFactory;
pub(crate) use tree_ensemble::build_tree_ensemble_signal;
pub(crate) use volume_clocked_ema::build_volume_clocked_ema_signal;
pub(crate) use weighted_ema::build_weighted_ema_signal;

/// Deduplicates `on_signal_update` and `on_signal_valid_update` calls within a
/// single dependency propagation pass.
#[derive(Clone, Copy, Debug, Default)]
pub struct PropagationGate {
    last_propagation_id: Option<u64>,
}

impl PropagationGate {
    /// Returns `true` on the first call for a propagation pass and `false` on
    /// subsequent calls within the same pass.
    pub fn enter(&mut self, ctx: &crate::SignalContext) -> bool {
        let propagation_id = ctx.propagation_id();
        if self.last_propagation_id == Some(propagation_id) {
            return false;
        }
        self.last_propagation_id = Some(propagation_id);
        true
    }
}

/// Returns `true` when `clock` is valid, finite, and nonzero.
fn clock_active(ctx: &crate::SignalContext, clock: &crate::Dependency) -> bool {
    crate::context::is_active_clock(ctx.numeric_or_nan(clock))
}

/// Standard EMA smoothing factor `2 / (max(length, 2) + 1)`.
///
/// Callers must pass a finite `length` (e.g. from `SignalContext::valid_finite_number`).
fn ema_alpha(length: f64) -> f64 {
    debug_assert!(length.is_finite());
    2.0 / (length.max(2.0) + 1.0)
}

#[cfg(test)]
mod tests {
    use super::ema_alpha;

    #[test]
    fn ema_alpha_clamps_lengths_below_two_and_scales_above() {
        let clamped = 2.0 / 3.0;
        assert_eq!(ema_alpha(-5.0), clamped);
        assert_eq!(ema_alpha(0.0), clamped);
        assert_eq!(ema_alpha(1.5), clamped);
        assert_eq!(ema_alpha(2.0), clamped);
        assert_eq!(ema_alpha(3.0), 0.5);
        assert_eq!(ema_alpha(9.0), 0.2);
    }
}
