//! `BookField` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `side`: `bid` or `ask`.
//! - `field`: `price`, `quantity`, `near_price`, or `far_price`. The last two
//!   are the ends of the AMM curve range a level drawn from a pool covers
//!   (the side's `CurveTable`), before fees: `near_price` at level 0 is the
//!   pool's price.
//! - `level`: zero-based aggregate book level index.
//! - `exclude_own_orders` (default `false`): read the book without this
//!   strategy's own resting orders, as `Microprice` does. For `price` and
//!   `quantity` only.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - On each subscribed book update, reads the requested aggregate book level
//!   from the requested side.
//! - Emits either that level's price or aggregate quantity.
//! - With `exclude_own_orders`, our quantity is taken off each level first and
//!   a level left empty is skipped, so `level` counts the levels holding
//!   someone else's quantity. Also recomputes when only our orders change.
//! - Becomes invalid when the requested level is not present, and for
//!   `near_price` or `far_price` when the level has no curve range.

use super::book_signal::{self, BookReader};
use crate::own_orders::AdjustedBook;
use crate::{BuildError, Signal, optional_bool_param, required_string_param, required_usize_param};
use monte_config::SignalConfig;
use monte_core::Side;
use monte_feed::Feed;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookFieldSide {
    Bid,
    Ask,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookFieldKind {
    Price,
    Quantity,
    NearPrice,
    FarPrice,
}

struct BookField {
    side: BookFieldSide,
    field: BookFieldKind,
    level: usize,
}

impl BookReader for BookField {
    fn adjusted_depth(&self) -> [usize; 2] {
        let n = self.level.saturating_add(1);
        match self.side {
            BookFieldSide::Bid => [n, 0],
            BookFieldSide::Ask => [0, n],
        }
    }

    // Inline the level lookup into the specialized callback so direct reads
    // avoid an extra call and returning an intermediate Option.
    #[inline(always)]
    fn read(&self, feed: &Feed) -> Option<f64> {
        let (levels, curves) = match self.side {
            BookFieldSide::Bid => (feed.buy_book().levels(), feed.buy_book().curves()),
            BookFieldSide::Ask => (feed.sell_book().levels(), feed.sell_book().curves()),
        };
        levels.get(self.level).and_then(|level| match self.field {
            BookFieldKind::Price => Some(level.price),
            BookFieldKind::Quantity => Some(level.quantity()),
            BookFieldKind::NearPrice => curves.get(level.price).map(|curve| curve.near_price),
            BookFieldKind::FarPrice => curves.get(level.price).map(|curve| curve.far_price),
        })
    }

    fn read_adjusted(&self, book: &AdjustedBook) -> Option<f64> {
        let side = match self.side {
            BookFieldSide::Bid => Side::Buy,
            BookFieldSide::Ask => Side::Sell,
        };
        let level = book.level(side, self.level)?;
        match self.field {
            BookFieldKind::Price => Some(level.price),
            BookFieldKind::Quantity => Some(level.quantity),
            // Refused with `exclude_own_orders` when the signal is built.
            BookFieldKind::NearPrice | BookFieldKind::FarPrice => None,
        }
    }
}

pub(crate) fn build_book_field_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let side = match required_string_param(config, "side")?.as_str() {
        "bid" => BookFieldSide::Bid,
        "ask" => BookFieldSide::Ask,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "side".to_owned(),
                message: format!("must be bid or ask, got {other}"),
            });
        }
    };
    let field = match required_string_param(config, "field")?.as_str() {
        "price" => BookFieldKind::Price,
        "quantity" => BookFieldKind::Quantity,
        "near_price" => BookFieldKind::NearPrice,
        "far_price" => BookFieldKind::FarPrice,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "field".to_owned(),
                message: format!("must be price, quantity, near_price, or far_price, got {other}"),
            });
        }
    };

    let exclude_own_orders = optional_bool_param(config, "exclude_own_orders", false)?;
    if exclude_own_orders && matches!(field, BookFieldKind::NearPrice | BookFieldKind::FarPrice) {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "exclude_own_orders".to_owned(),
            message: "applies to price and quantity only".to_owned(),
        });
    }

    let level = required_usize_param(config, "level")?;
    book_signal::build(config, BookField { side, field, level }, exclude_own_orders)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        OwnRestingOrders, SignalGraph, SignalRegistry, SignalValue,
        test_support::{apply_book_from_levels, assert_notification, signal_config},
    };
    use monte_core::{InstrumentId, SignalId};
    use serde_json::{Value, json};

    #[test]
    fn book_field_reads_requested_book_level() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "BookField:bid_price",
                    "BookField",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("side", Value::String("bid".to_owned())),
                        ("field", Value::String("price".to_owned())),
                        ("level", Value::from(1)),
                    ],
                ),
                signal_config(
                    "BookField:ask_quantity",
                    "BookField",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("side", Value::String("ask".to_owned())),
                        ("field", Value::String("quantity".to_owned())),
                        ("level", Value::from(0)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let updates = apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 7.0), (11.0, 3.0)],
        );

        assert_notification(&updates, "BookField:bid_price", true, true);
        assert_eq!(
            runtime.signal_value(&SignalId::from("BookField:bid_price")),
            Some(SignalValue::Number(8.0))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("BookField:ask_quantity")),
            Some(SignalValue::Number(7.0))
        );
    }

    #[test]
    fn book_field_is_invalid_when_level_is_missing() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "BookField:missing",
                "BookField",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("side", Value::String("bid".to_owned())),
                    ("field", Value::String("quantity".to_owned())),
                    ("level", Value::from(2)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let updates =
            apply_book_from_levels(&mut runtime, "EX.A", vec![(9.0, 5.0)], vec![(10.0, 7.0)]);

        assert!(updates.is_empty());
        assert!(!runtime.is_valid(&SignalId::from("BookField:missing")));
    }

    fn excluding(id: &str, field: &str, level: usize) -> monte_config::SignalConfig {
        signal_config(
            id,
            "BookField",
            vec![
                ("instrument", json!("EX.A")),
                ("side", json!("bid")),
                ("field", json!(field)),
                ("level", json!(level)),
                ("exclude_own_orders", json!(true)),
            ],
        )
    }

    #[test]
    fn levels_are_counted_without_our_orders() {
        let mut graph = SignalGraph::from_configs(
            &[
                excluding("BookField:price", "price", 0),
                excluding("BookField:quantity", "quantity", 0),
                excluding("BookField:deep", "price", 18),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let read = |graph: &SignalGraph, id: &str| {
            let id = SignalId::from(id);
            match graph.signal_value(&id) {
                Some(SignalValue::Number(value)) if graph.is_valid(&id) => Some(value),
                _ => None,
            }
        };
        let instrument = InstrumentId::from("EX.A");
        let bids = |best: f64| {
            let mut bids: Vec<_> = (0..20).map(|n| (100.0 - f64::from(n), 6.0)).collect();
            bids[0].1 = best;
            bids
        };

        // Alone on the best bid, we are not a level at all.
        graph.set_own_resting_orders(
            &instrument,
            OwnRestingOrders::from_orders([(Side::Buy, 100.0, 4.0)]),
            None,
        );
        apply_book_from_levels(&mut graph, "EX.A", bids(4.0), vec![(102.0, 2.0)]);
        assert_eq!(read(&graph, "BookField:price"), Some(99.0));
        assert_eq!(read(&graph, "BookField:quantity"), Some(6.0));
        assert_eq!(read(&graph, "BookField:deep"), Some(81.0));

        // Sharing it, only our part comes off.
        apply_book_from_levels(&mut graph, "EX.A", bids(5.0), vec![(102.0, 2.0)]);
        assert_eq!(read(&graph, "BookField:price"), Some(100.0));
        assert_eq!(read(&graph, "BookField:quantity"), Some(1.0));

        // Cancelled, the level counts whole again, with no book update.
        graph.set_own_resting_orders(&instrument, OwnRestingOrders::default(), None);
        assert_eq!(read(&graph, "BookField:quantity"), Some(5.0));
    }

    #[test]
    fn deeper_subscribers_do_not_extend_the_own_order_cutoff() {
        let mut graph = SignalGraph::from_configs(
            &[
                excluding("BookField:second", "price", 1),
                excluding("BookField:deep", "price", 18),
                excluding("BookField:missing", "price", usize::MAX),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let instrument = InstrumentId::from("EX.A");
        let second = SignalId::from("BookField:second");
        let bids = (0..40).map(|i| (100.0 - f64::from(i), 1.0)).collect();
        apply_book_from_levels(&mut graph, "EX.A", bids, vec![(102.0, 1.0)]);
        assert!(!graph.is_valid(&SignalId::from("BookField:missing")));

        // Keep the first bid external, then empty 15 or 16 consecutive levels.
        let orders = |n| {
            OwnRestingOrders::from_orders((1..=n).map(|i| (Side::Buy, 100.0 - f64::from(i), 1.0)))
        };
        graph.set_own_resting_orders(&instrument, orders(15), None);
        assert!(graph.is_valid(&second));
        assert_eq!(graph.signal_value(&second), Some(SignalValue::Number(84.0)));
        graph.set_own_resting_orders(&instrument, orders(16), None);
        assert!(!graph.is_valid(&second));
        graph.set_own_resting_orders(&instrument, OwnRestingOrders::default(), None);
        assert!(graph.is_valid(&second));
        assert_eq!(graph.signal_value(&second), Some(SignalValue::Number(99.0)));
    }

    #[test]
    fn exclude_own_orders_is_refused_for_curve_prices() {
        for field in ["near_price", "far_price"] {
            let error = SignalGraph::from_configs(
                &[excluding("BookField:curve", field, 0)],
                &SignalRegistry::with_builtins(),
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("applies to price and quantity only"),
                "{error}"
            );
        }
    }
}
