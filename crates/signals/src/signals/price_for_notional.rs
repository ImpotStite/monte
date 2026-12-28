//! `PriceForNotional` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `target_notional`: positive quote-asset notional to walk through aggregate
//!   book depth.
//! - `metric`: `mean`, `bid`, or `ask`. Defaults to `mean` when omitted.
//! - `invalid_if_out_of_size`: if `true`, insufficient displayed depth makes
//!   the signal invalid. Defaults to `true`.
//! - `max_depth_bps`: optional non-negative limit, in basis points from the
//!   best level on the walked side. Omitted walks the whole displayed book.
//! - `exclude_own_orders`: see `book_price`.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - `mean` walks bid depth to price a sale receiving `target_notional`, walks
//!   ask depth to price a purchase spending `target_notional`, and emits the
//!   average of those two VWAP prices. It is invalid unless both sides have
//!   enough displayed notional.
//! - `bid` walks only bid depth and emits the average fill price for a sale
//!   receiving `target_notional`.
//! - `ask` walks only ask depth and emits the average fill price for a purchase
//!   spending `target_notional`.
//! - When `invalid_if_out_of_size` is `false`, the outermost available level on
//!   a non-empty side is treated as having all remaining notional.
//! - With `max_depth_bps`, levels priced beyond the limit are ignored, so stray
//!   far-away orders cannot drag the average. Depth missing inside the limit
//!   makes the signal invalid, or with `invalid_if_out_of_size = false` is
//!   priced at the limit price, matching `PriceForRestingQuantity`.

use monte_config::SignalConfig;
use monte_core::Side;

use super::book_price::{BookPriceSignal, BookSidePricer, book_price_metric};
use crate::book_pricing::{BookPricingCache, PricedBook};
use crate::{
    BookReach, BuildError, Signal, optional_bool_param, optional_f64_param, required_f64_param,
};

#[derive(Clone, Debug)]
struct NotionalPricer {
    target_notional: f64,
    invalid_if_out_of_size: bool,
    max_depth_bps: Option<f64>,
}

impl BookSidePricer for NotionalPricer {
    fn price(
        &self,
        cache: &mut BookPricingCache,
        book: &impl PricedBook,
        side: Side,
    ) -> Option<f64> {
        cache.price_for_notional(
            book,
            side,
            self.target_notional,
            self.invalid_if_out_of_size,
            self.max_depth_bps,
        )
    }

    fn reach(&self) -> BookReach {
        BookReach::bps(self.max_depth_bps)
    }
}

pub(crate) fn build_price_for_notional_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let target_notional = required_f64_param(config, "target_notional")?;
    if target_notional <= 0.0 {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "target_notional".to_owned(),
            message: "must be positive".to_owned(),
        });
    }
    let metric = book_price_metric(config)?;
    let invalid_if_out_of_size = optional_bool_param(config, "invalid_if_out_of_size", true)?;
    let max_depth_bps = optional_f64_param(config, "max_depth_bps")?;
    if max_depth_bps.is_some_and(|value| value < 0.0) {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "max_depth_bps".to_owned(),
            message: "must be non-negative".to_owned(),
        });
    }

    Ok(Box::new(BookPriceSignal::build(
        config,
        metric,
        NotionalPricer {
            target_notional,
            invalid_if_out_of_size,
            max_depth_bps,
        },
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{apply_book_from_levels, assert_signal_number_close, signal_config},
    };
    use monte_core::SignalId;
    use serde_json::Value;

    #[test]
    fn price_for_notional_metric_selects_bid_ask_or_mean_fill_price() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PriceForNotional:bid",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(60)),
                        ("metric", Value::String("bid".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForNotional:ask",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(60)),
                        ("metric", Value::String("ask".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForNotional:mean",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(60)),
                        ("metric", Value::String("mean".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 5.0), (11.0, 2.0)],
        );

        assert_signal_number_close(&runtime, "PriceForNotional:bid", 96.0 / 11.0);
        assert_signal_number_close(&runtime, "PriceForNotional:ask", 132.0 / 13.0);
        assert_signal_number_close(&runtime, "PriceForNotional:mean", 1350.0 / 143.0);
    }

    #[test]
    fn price_for_notional_single_side_metrics_only_require_the_selected_side() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PriceForNotional:bid",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(60)),
                        ("metric", Value::String("bid".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForNotional:ask",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(60)),
                        ("metric", Value::String("ask".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForNotional:mean",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(60)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 1.0)],
        );

        assert!(runtime.is_valid(&SignalId::from("PriceForNotional:bid")));
        assert!(!runtime.is_valid(&SignalId::from("PriceForNotional:ask")));
        assert!(!runtime.is_valid(&SignalId::from("PriceForNotional:mean")));
    }

    #[test]
    fn price_for_notional_can_use_outermost_price_when_out_of_size_is_allowed() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PriceForNotional:bid",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(1000)),
                        ("metric", Value::String("bid".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                    ],
                ),
                signal_config(
                    "PriceForNotional:ask",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(1000)),
                        ("metric", Value::String("ask".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                    ],
                ),
                signal_config(
                    "PriceForNotional:mean",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(1000)),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 1.0)],
        );

        assert_signal_number_close(&runtime, "PriceForNotional:bid", 1600.0 / 199.0);
        assert_signal_number_close(&runtime, "PriceForNotional:ask", 10.0);
        assert_signal_number_close(&runtime, "PriceForNotional:mean", 1795.0 / 199.0);
        assert!(runtime.is_valid(&SignalId::from("PriceForNotional:bid")));
        assert!(runtime.is_valid(&SignalId::from("PriceForNotional:ask")));
        assert!(runtime.is_valid(&SignalId::from("PriceForNotional:mean")));
    }

    #[test]
    fn price_for_notional_rejects_non_positive_target() {
        let error = SignalGraph::from_configs(
            &[signal_config(
                "PriceForNotional:depth",
                "PriceForNotional",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("target_notional", Value::from(0)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::InvalidField {
                signal: Some(SignalId::from("PriceForNotional:depth")),
                field: "target_notional".to_owned(),
                message: "must be positive".to_owned(),
            }
        );
    }

    #[test]
    fn price_for_notional_max_depth_bps_ignores_far_levels() {
        // $500 of real bids at 100 plus a stray 5-unit bid at 0.02.
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PriceForNotional:unbounded",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(1000)),
                        ("metric", Value::String("bid".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                    ],
                ),
                signal_config(
                    "PriceForNotional:limited",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(1000)),
                        ("metric", Value::String("bid".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
                signal_config(
                    "PriceForNotional:limited_strict",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(1000)),
                        ("metric", Value::String("bid".to_owned())),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
                signal_config(
                    "PriceForNotional:limited_in_size",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(400)),
                        ("metric", Value::String("bid".to_owned())),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
                signal_config(
                    "PriceForNotional:limited_short_book",
                    "PriceForNotional",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_notional", Value::from(2000)),
                        ("metric", Value::String("ask".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(100.0, 5.0), (0.02, 5.0)],
            vec![(101.0, 10.0)],
        );

        let stray_notional = 0.02 * 5.0;
        let unbounded_qty = 10.0 + (1000.0 - 500.0 - stray_notional) / 0.02;
        assert_signal_number_close(
            &runtime,
            "PriceForNotional:unbounded",
            1000.0 / unbounded_qty,
        );
        assert_signal_number_close(
            &runtime,
            "PriceForNotional:limited",
            1000.0 / (5.0 + 500.0 / 99.5),
        );
        assert!(!runtime.is_valid(&SignalId::from("PriceForNotional:limited_strict")));
        assert_signal_number_close(&runtime, "PriceForNotional:limited_in_size", 100.0);
        assert!(runtime.is_valid(&SignalId::from("PriceForNotional:limited_in_size")));
        // The ask book ends inside the limit, so the shortfall uses its last level.
        assert_signal_number_close(&runtime, "PriceForNotional:limited_short_book", 101.0);
    }

    #[test]
    fn price_for_notional_rejects_negative_max_depth_bps() {
        let error = SignalGraph::from_configs(
            &[signal_config(
                "PriceForNotional:depth",
                "PriceForNotional",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("target_notional", Value::from(1000)),
                    ("metric", Value::String("bid".to_owned())),
                    ("max_depth_bps", Value::from(-1)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::InvalidField {
                signal: Some(SignalId::from("PriceForNotional:depth")),
                field: "max_depth_bps".to_owned(),
                message: "must be non-negative".to_owned(),
            }
        );
    }
}
