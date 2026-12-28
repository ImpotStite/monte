//! `Midpoint` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `exclude_own_orders` (default `false`): price the book without this
//!   strategy's own resting orders, as `Microprice` does.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - On each subscribed book update, reads the feed best bid and best ask.
//! - Emits `(best_bid_price + best_ask_price) / 2` when both prices are positive
//!   and the bid is not greater than the ask.
//! - With `exclude_own_orders`, the best prices are the best ones holding
//!   someone else's quantity, so our own quote at the top of a side does not
//!   move the midpoint. Also recomputes when only our orders change.
//! - Becomes invalid when either side of the book is missing or crossed.

use super::book_signal::{self, BookReader};
use crate::own_orders::AdjustedBook;
use crate::{BuildError, Signal, optional_bool_param};
use monte_config::SignalConfig;
use monte_feed::Feed;

struct Midpoint;

impl BookReader for Midpoint {
    fn read(&self, feed: &Feed) -> Option<f64> {
        midpoint(
            feed.best_bid().map(|level| level.price),
            feed.best_ask().map(|level| level.price),
        )
    }

    fn read_adjusted(&self, book: &AdjustedBook) -> Option<f64> {
        let (bid, ask) = book.best();
        midpoint(bid.map(|x| x.price), ask.map(|x| x.price))
    }
}

fn midpoint(bid: Option<f64>, ask: Option<f64>) -> Option<f64> {
    let (bid, ask) = (bid?, ask?);
    (bid > 0.0 && ask > 0.0 && bid <= ask).then_some((bid + ask) / 2.0)
}

pub(crate) fn build_midpoint_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    book_signal::build(
        config,
        Midpoint,
        optional_bool_param(config, "exclude_own_orders", false)?,
    )
}

#[cfg(test)]
mod tests {
    use crate::test_support::{apply_book_from_levels, assert_notification, signal_config};
    use crate::{OwnRestingOrders, SignalGraph, SignalId, SignalRegistry, SignalValue};
    use monte_core::{InstrumentId, Side};
    use serde_json::json;

    const ID: &str = "Midpoint:test";
    const EXCLUDING: &str = "Midpoint:excluding";

    fn graph() -> SignalGraph {
        let instrument = ("instrument", json!("EX.A"));
        SignalGraph::from_configs(
            &[
                signal_config(ID, "Midpoint", vec![instrument.clone()]),
                signal_config(
                    EXCLUDING,
                    "Midpoint",
                    vec![instrument, ("exclude_own_orders", json!(true))],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph builds")
    }

    fn value(graph: &SignalGraph, id: &str) -> Option<f64> {
        let id = SignalId::from(id);
        graph.is_valid(&id).then(|| match graph.signal_value(&id) {
            Some(SignalValue::Number(value)) => value,
            other => panic!("expected a number, got {other:?}"),
        })
    }

    #[test]
    fn our_own_quote_moves_only_the_midpoint_that_keeps_it() {
        let mut graph = graph();
        let instrument = InstrumentId::from("EX.A");
        let asks = vec![(102.0, 2.0), (103.0, 5.0)];
        apply_book_from_levels(&mut graph, "EX.A", vec![(99.0, 6.0)], asks.clone());
        assert_eq!(value(&graph, ID), Some(100.5));
        assert_eq!(value(&graph, EXCLUDING), Some(100.5));

        // We join above the best bid, alone.
        let ours = || OwnRestingOrders::from_orders([(Side::Buy, 100.0, 4.0)]);
        graph.set_own_resting_orders(&instrument, ours(), None);
        apply_book_from_levels(
            &mut graph,
            "EX.A",
            vec![(100.0, 4.0), (99.0, 6.0)],
            asks.clone(),
        );
        assert_eq!(value(&graph, ID), Some(101.0));
        assert_eq!(value(&graph, EXCLUDING), Some(100.5));

        // Someone else joins our level, so it is a real best bid.
        apply_book_from_levels(&mut graph, "EX.A", vec![(100.0, 5.0), (99.0, 6.0)], asks);
        assert_eq!(value(&graph, EXCLUDING), Some(101.0));
    }

    #[test]
    fn recomputes_when_only_our_orders_change() {
        let mut graph = graph();
        let instrument = InstrumentId::from("EX.A");
        apply_book_from_levels(
            &mut graph,
            "EX.A",
            vec![(100.0, 4.0), (99.0, 6.0)],
            vec![(102.0, 2.0)],
        );
        let notifications = graph.set_own_resting_orders(
            &instrument,
            OwnRestingOrders::from_orders([(Side::Buy, 100.0, 4.0)]),
            None,
        );
        assert_notification(&notifications, EXCLUDING, true, false);
        assert_eq!(value(&graph, EXCLUDING), Some(100.5));
        assert_eq!(value(&graph, ID), Some(101.0));

        // A side holding only our orders is empty.
        graph.set_own_resting_orders(
            &instrument,
            OwnRestingOrders::from_orders([(Side::Sell, 102.0, 2.0)]),
            None,
        );
        assert_eq!(value(&graph, EXCLUDING), None);
    }
}
