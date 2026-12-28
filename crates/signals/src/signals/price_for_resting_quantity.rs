//! `PriceForRestingQuantity` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `metric`: `mean`, `bid`, or `ask`. Defaults to `mean` when omitted.
//! - `levels`: positive number of inside levels to use when summing resting
//!   quantity. Defaults to `1`.
//! - `max_depth_bps`: required maximum depth, in basis points, from the
//!   resting-side average price. Remaining size is priced at the depth cap.
//! - `max_size`: optional cap on resting quantity.
//! - `exclude_own_orders`: see `book_price`.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - `ask` sums quantity resting on the inside `levels` bids, then walks ask
//!   depth and emits the average fill price to buy that quantity.
//! - `bid` sums quantity resting on the inside `levels` asks, then walks bid
//!   depth and emits the average fill price to sell that quantity.
//! - `mean` emits the average of those two prices. It is invalid unless both
//!   component prices are valid.
//! - When the opposite side crosses the configured depth cap or runs out of
//!   displayed levels, remaining quantity is filled at the capped price.

use monte_config::SignalConfig;
use monte_core::Side;

use super::book_price::{BookPriceSignal, BookSidePricer, book_price_metric};
use crate::book_pricing::{BookPricingCache, PricedBook};
use crate::{
    BookReach, BuildError, Signal, optional_f64_param, optional_usize_param, required_f64_param,
};

#[derive(Clone, Debug)]
struct RestingQuantityPricer {
    levels: usize,
    max_size: Option<f64>,
    max_depth_bps: f64,
}

impl BookSidePricer for RestingQuantityPricer {
    /// The bid prices a sale of the quantity resting on the asks, and the ask
    /// a purchase of the quantity resting on the bids.
    fn price(
        &self,
        cache: &mut BookPricingCache,
        book: &impl PricedBook,
        side: Side,
    ) -> Option<f64> {
        let resting_side = match side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        cache.price_for_resting_quantity(
            book,
            resting_side,
            self.levels,
            self.max_size,
            self.max_depth_bps,
        )
    }

    fn reach(&self) -> BookReach {
        BookReach {
            levels: self.levels,
            bps: self.max_depth_bps,
            ..BookReach::BEST
        }
    }
}

pub(crate) fn build_price_for_resting_quantity_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let metric = book_price_metric(config)?;
    let levels = optional_usize_param(config, "levels", 1)?;
    if levels == 0 {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "levels".to_owned(),
            message: "must be positive".to_owned(),
        });
    }
    let max_depth_bps = required_f64_param(config, "max_depth_bps")?;
    if max_depth_bps < 0.0 {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "max_depth_bps".to_owned(),
            message: "must be non-negative".to_owned(),
        });
    }
    let max_size = optional_f64_param(config, "max_size")?;
    if max_size.is_some_and(|value| value <= 0.0) {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "max_size".to_owned(),
            message: "must be positive".to_owned(),
        });
    }

    Ok(Box::new(BookPriceSignal::build(
        config,
        metric,
        RestingQuantityPricer {
            levels,
            max_size,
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
    fn price_for_resting_quantity_requires_max_depth_bps() {
        let error = SignalGraph::from_configs(
            &[signal_config(
                "PriceForRestingQuantity:depth",
                "PriceForRestingQuantity",
                vec![("instrument", Value::String("EX.A".to_owned()))],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::MissingField {
                signal: Some(SignalId::from("PriceForRestingQuantity:depth")),
                field: "max_depth_bps".to_owned(),
            }
        );
    }

    #[test]
    fn price_for_resting_quantity_defaults_to_inside_level_mean() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "PriceForRestingQuantity:depth",
                "PriceForRestingQuantity",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("max_depth_bps", Value::from(10_000)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 5.0), (11.0, 2.0)],
        );

        assert_signal_number_close(&runtime, "PriceForRestingQuantity:depth", 9.5);
        assert!(runtime.is_valid(&SignalId::from("PriceForRestingQuantity:depth")));
    }

    #[test]
    fn price_for_resting_quantity_metric_selects_bid_ask_or_mean_price() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PriceForRestingQuantity:bid",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("metric", Value::String("bid".to_owned())),
                        ("levels", Value::from(2)),
                        ("max_depth_bps", Value::from(10_000)),
                    ],
                ),
                signal_config(
                    "PriceForRestingQuantity:ask",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("metric", Value::String("ask".to_owned())),
                        ("levels", Value::from(2)),
                        ("max_depth_bps", Value::from(10_000)),
                    ],
                ),
                signal_config(
                    "PriceForRestingQuantity:mean",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("metric", Value::String("mean".to_owned())),
                        ("levels", Value::from(2)),
                        ("max_depth_bps", Value::from(10_000)),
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

        assert_signal_number_close(&runtime, "PriceForRestingQuantity:bid", 61.0 / 7.0);
        assert_signal_number_close(&runtime, "PriceForRestingQuantity:ask", 72.0 / 7.0);
        assert_signal_number_close(&runtime, "PriceForRestingQuantity:mean", 133.0 / 14.0);
    }

    #[test]
    fn price_for_resting_quantity_single_side_metrics_require_relevant_depth() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PriceForRestingQuantity:bid",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("metric", Value::String("bid".to_owned())),
                        ("levels", Value::from(2)),
                        ("max_depth_bps", Value::from(10_000)),
                    ],
                ),
                signal_config(
                    "PriceForRestingQuantity:ask",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("metric", Value::String("ask".to_owned())),
                        ("levels", Value::from(2)),
                        ("max_depth_bps", Value::from(10_000)),
                    ],
                ),
                signal_config(
                    "PriceForRestingQuantity:mean",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("levels", Value::from(2)),
                        ("max_depth_bps", Value::from(10_000)),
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
            vec![(10.0, 7.0)],
        );

        assert!(!runtime.is_valid(&SignalId::from("PriceForRestingQuantity:bid")));
        assert!(runtime.is_valid(&SignalId::from("PriceForRestingQuantity:ask")));
        assert!(!runtime.is_valid(&SignalId::from("PriceForRestingQuantity:mean")));
    }

    #[test]
    fn price_for_resting_quantity_caps_resting_size() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "PriceForRestingQuantity:ask",
                "PriceForRestingQuantity",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("metric", Value::String("ask".to_owned())),
                    ("max_depth_bps", Value::from(10_000)),
                    ("max_size", Value::from(6)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(100.0, 10.0)],
            vec![(101.0, 5.0), (103.0, 20.0)],
        );

        assert_signal_number_close(&runtime, "PriceForRestingQuantity:ask", 608.0 / 6.0);
        assert!(runtime.is_valid(&SignalId::from("PriceForRestingQuantity:ask")));
    }

    #[test]
    fn price_for_resting_quantity_uses_depth_cap_before_far_levels() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PriceForRestingQuantity:ask",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("metric", Value::String("ask".to_owned())),
                        ("max_depth_bps", Value::from(100)),
                    ],
                ),
                signal_config(
                    "PriceForRestingQuantity:bid",
                    "PriceForRestingQuantity",
                    vec![
                        ("instrument", Value::String("EX.B".to_owned())),
                        ("metric", Value::String("bid".to_owned())),
                        ("max_depth_bps", Value::from(100)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(100.0, 10.0)],
            vec![(100.5, 2.0), (102.0, 20.0)],
        );
        apply_book_from_levels(
            &mut runtime,
            "EX.B",
            vec![(99.5, 2.0), (98.0, 20.0)],
            vec![(100.0, 10.0)],
        );

        assert_signal_number_close(&runtime, "PriceForRestingQuantity:ask", 100.9);
        assert_signal_number_close(&runtime, "PriceForRestingQuantity:bid", 99.1);
    }

    #[test]
    fn price_for_resting_quantity_uses_depth_cap_when_opposite_side_runs_out() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "PriceForRestingQuantity:ask",
                "PriceForRestingQuantity",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("metric", Value::String("ask".to_owned())),
                    ("max_depth_bps", Value::from(100)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(100.0, 10.0)],
            vec![(100.5, 2.0)],
        );

        assert_signal_number_close(&runtime, "PriceForRestingQuantity:ask", 100.9);
        assert!(runtime.is_valid(&SignalId::from("PriceForRestingQuantity:ask")));
    }

    #[test]
    fn price_for_resting_quantity_rejects_zero_levels() {
        let error = SignalGraph::from_configs(
            &[signal_config(
                "PriceForRestingQuantity:depth",
                "PriceForRestingQuantity",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("levels", Value::from(0)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::InvalidField {
                signal: Some(SignalId::from("PriceForRestingQuantity:depth")),
                field: "levels".to_owned(),
                message: "must be positive".to_owned(),
            }
        );
    }
}
