//! `Microprice` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `exclude_own_orders` (default `false`): price the book without this
//!   strategy's own resting orders.
//!
//! Behavior:
//! - Emits the best-level quantity-weighted midpoint,
//!   `(best_bid * ask_quantity + best_ask * bid_quantity) / (bid_quantity +
//!   ask_quantity)`: the midpoint moved toward the side with less resting
//!   quantity, the side more likely to be traded through.
//! - With `exclude_own_orders`, our resting quantity at each price is taken
//!   off that level first, and a level left empty is skipped, so the best
//!   level is the best one holding someone else's quantity. Only this
//!   strategy's orders are excluded: other strategies, even on the same
//!   account, are the rest of the market to it.
//! - Our orders are known only to a live strategy, which hands the graph the
//!   ones the venue has on its book before each market data packet and clock
//!   tick (`SignalGraph::set_own_resting_orders`, or
//!   `SignalGraph::set_own_resting_orders_without_notify` before a packet that
//!   updates `instrument`'s book so `Microprice` recomputes once against the
//!   updated book). Signal sampling and simulation replay recorded books,
//!   which never show this strategy's orders, so there the two settings give
//!   the same value.
//! - Invalid when either side is empty, a best price or quantity is not
//!   positive, or the book is crossed. A locked book (bid == ask) gives the
//!   shared price.

use super::book_signal::{self, BookReader};
use crate::own_orders::{AdjustedBook, KeptLevel};
use crate::{BuildError, Signal, optional_bool_param};
use monte_config::SignalConfig;
use monte_feed::Feed;

struct Microprice;

impl BookReader for Microprice {
    fn read(&self, feed: &Feed) -> Option<f64> {
        let bid = feed.buy_book().best().map(KeptLevel::from);
        let ask = feed.sell_book().best().map(KeptLevel::from);
        microprice(bid, ask)
    }

    fn read_adjusted(&self, book: &AdjustedBook) -> Option<f64> {
        let (bid, ask) = book.best();
        microprice(bid, ask)
    }
}

fn microprice(bid: Option<KeptLevel>, ask: Option<KeptLevel>) -> Option<f64> {
    let (bid, ask) = (bid?, ask?);
    let usable = bid.price > 0.0
        && ask.price > 0.0
        && bid.quantity > 0.0
        && ask.quantity > 0.0
        && bid.price <= ask.price;
    usable.then(|| {
        (bid.price * ask.quantity + ask.price * bid.quantity) / (bid.quantity + ask.quantity)
    })
}

pub(crate) fn build_microprice_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    book_signal::build(
        config,
        Microprice,
        optional_bool_param(config, "exclude_own_orders", false)?,
    )
}

#[cfg(test)]
mod tests {
    use crate::test_support::{apply_book_from_levels, assert_notification, signal_config};
    use crate::{OwnRestingOrders, SignalGraph, SignalId, SignalRegistry, SignalValue};
    use monte_core::{InstrumentId, Side};
    use serde_json::json;

    const ID: &str = "Microprice:test";
    const EXCLUDING: &str = "Microprice:excluding";

    fn graph() -> SignalGraph {
        SignalGraph::from_configs(
            &[
                signal_config(ID, "Microprice", vec![("instrument", json!("EX.A"))]),
                signal_config(
                    EXCLUDING,
                    "Microprice",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("exclude_own_orders", json!(true)),
                    ],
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

    fn assert_close(actual: Option<f64>, expected: f64) {
        let actual = actual.expect("valid");
        assert!(
            (actual - expected).abs() < 1e-12,
            "expected {expected}, got {actual}"
        );
    }

    fn own(orders: &[(Side, f64, f64)]) -> OwnRestingOrders {
        OwnRestingOrders::from_orders(orders.iter().copied())
    }

    #[test]
    fn weights_the_midpoint_toward_the_thinner_side() {
        let mut graph = graph();
        // A thin bid: the price is about to tick down through it.
        apply_book_from_levels(&mut graph, "EX.A", vec![(100.0, 1.0)], vec![(102.0, 3.0)]);
        // (100 * 3 + 102 * 1) / 4
        assert_close(value(&graph, ID), 100.5);
        assert_close(value(&graph, EXCLUDING), 100.5);

        apply_book_from_levels(&mut graph, "EX.A", vec![(100.0, 2.0)], vec![(102.0, 2.0)]);
        assert_close(value(&graph, ID), 101.0);
    }

    #[test]
    fn a_locked_book_gives_the_shared_price() {
        let mut graph = graph();
        apply_book_from_levels(&mut graph, "EX.A", vec![(101.0, 1.0)], vec![(101.0, 5.0)]);
        assert_close(value(&graph, ID), 101.0);
    }

    #[test]
    fn is_invalid_without_both_sides_or_when_crossed() {
        let mut graph = graph();
        apply_book_from_levels(&mut graph, "EX.A", vec![(100.0, 1.0)], vec![]);
        assert_eq!(value(&graph, ID), None);
        apply_book_from_levels(&mut graph, "EX.A", vec![], vec![(101.0, 1.0)]);
        assert_eq!(value(&graph, ID), None);
        apply_book_from_levels(&mut graph, "EX.A", vec![(102.0, 1.0)], vec![(101.0, 1.0)]);
        assert_eq!(value(&graph, ID), None);
        assert_eq!(value(&graph, EXCLUDING), None);
    }

    #[test]
    fn excludes_our_quantity_and_skips_a_level_we_are_alone_on() {
        let mut graph = graph();
        let instrument = InstrumentId::from("EX.A");
        graph.set_own_resting_orders(&instrument, own(&[(Side::Buy, 100.0, 4.0)]), None);
        // We are the whole best bid; the market's best bid is a level below.
        apply_book_from_levels(
            &mut graph,
            "EX.A",
            vec![(100.0, 4.0), (99.0, 6.0)],
            vec![(102.0, 2.0)],
        );
        // With us: (100 * 2 + 102 * 4) / 6.
        assert_close(value(&graph, ID), 608.0 / 6.0);
        // Without us: (99 * 2 + 102 * 6) / 8.
        assert_close(value(&graph, EXCLUDING), 810.0 / 8.0);

        // Sharing the level, only our part comes off.
        apply_book_from_levels(
            &mut graph,
            "EX.A",
            vec![(100.0, 5.0), (99.0, 6.0)],
            vec![(102.0, 2.0)],
        );
        // (100 * 2 + 102 * 1) / 3
        assert_close(value(&graph, EXCLUDING), 302.0 / 3.0);
    }

    #[test]
    fn recomputes_when_only_our_orders_change() {
        let mut graph = graph();
        let instrument = InstrumentId::from("EX.A");
        apply_book_from_levels(
            &mut graph,
            "EX.A",
            vec![(100.0, 4.0), (99.0, 6.0)],
            vec![(102.0, 2.0), (103.0, 5.0)],
        );
        assert_close(value(&graph, EXCLUDING), 608.0 / 6.0);

        let notifications = graph.set_own_resting_orders(
            &instrument,
            own(&[(Side::Buy, 100.0, 4.0), (Side::Sell, 102.0, 2.0)]),
            None,
        );
        assert_notification(&notifications, EXCLUDING, true, false);
        assert!(
            notifications
                .iter()
                .all(|notification| notification.id != SignalId::from(ID)),
            "the signal that keeps our orders is not called: {notifications:?}"
        );
        // Bid 99 x 6, ask 103 x 5: (99 * 5 + 103 * 6) / 11.
        assert_close(value(&graph, EXCLUDING), 1113.0 / 11.0);

        // The same orders again change nothing.
        let notifications = graph.set_own_resting_orders(
            &instrument,
            own(&[(Side::Buy, 100.0, 4.0), (Side::Sell, 102.0, 2.0)]),
            None,
        );
        assert!(notifications.is_empty(), "{notifications:?}");

        // Once they are gone, the book is priced whole again.
        let notifications = graph.set_own_resting_orders(&instrument, own(&[]), None);
        assert_notification(&notifications, EXCLUDING, true, false);
        assert_close(value(&graph, EXCLUDING), 608.0 / 6.0);
    }

    #[test]
    fn our_orders_on_another_instrument_are_ignored() {
        let mut graph = graph();
        apply_book_from_levels(
            &mut graph,
            "EX.A",
            vec![(100.0, 4.0), (99.0, 6.0)],
            vec![(102.0, 2.0)],
        );
        let notifications = graph.set_own_resting_orders(
            &InstrumentId::from("EX.B"),
            own(&[(Side::Buy, 100.0, 4.0)]),
            None,
        );
        assert!(notifications.is_empty(), "{notifications:?}");
        assert_close(value(&graph, EXCLUDING), 608.0 / 6.0);
    }

    #[test]
    fn a_side_holding_only_our_orders_is_empty() {
        let mut graph = graph();
        let instrument = InstrumentId::from("EX.A");
        graph.set_own_resting_orders(&instrument, own(&[(Side::Buy, 100.0, 4.0)]), None);
        apply_book_from_levels(&mut graph, "EX.A", vec![(100.0, 4.0)], vec![(102.0, 2.0)]);
        assert_eq!(value(&graph, EXCLUDING), None);
        assert_close(value(&graph, ID), 608.0 / 6.0);
    }

    #[test]
    fn lists_the_instruments_it_reads_our_orders_on() {
        assert_eq!(
            graph().own_resting_order_instruments(),
            vec![InstrumentId::from("EX.A")]
        );
    }
}
