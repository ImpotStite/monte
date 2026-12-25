//! Property tests for multi-hop `SignalGraph` DAGs under extreme/degenerate
//! market updates (tiny/huge prices, zero/equal spreads causing division by
//! zero in `Expression`, crossed books, and clock ticks):
//! - No valid `SignalSnapshot` in the graph may ever hold a non-finite `f64`.

use monte_config::SignalConfig;
use monte_core::{Side, SignalId};
use monte_feed::{BookUpdate, Feed, FeedBookLevel, FeedBookUpdate};
use monte_signals::{SignalGraph, SignalRegistry, SignalValue};
use proptest::prelude::*;
use serde_json::{Map, Value, json};

fn cfg(id: &str, signal_type: &str, params: Value) -> SignalConfig {
    let map: Map<String, Value> = serde_json::from_value(params).unwrap();
    SignalConfig {
        id: Some(SignalId::from(id)),
        signal_type: Some(signal_type.to_owned()),
        params: map,
    }
}

fn price_strategy() -> impl Strategy<Value = f64> {
    prop_oneof![
        6 => 1.0f64..1_000.0,
        1 => Just(1e-120),
        1 => Just(1e120),
        1 => Just(100.0),
    ]
}

fn qty_strategy() -> impl Strategy<Value = f64> {
    prop_oneof![
        5 => 0.1f64..500.0,
        2 => Just(0.0),
        1 => Just(1e-120),
        1 => Just(1e120),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn valid_signal_snapshots_are_always_finite_under_extreme_inputs(
        updates in prop::collection::vec((any::<bool>(), price_strategy(), qty_strategy(), 1u64..5_000_000_000), 1..=40),
    ) {
        let instr = "TEST.BTCUSD";
        let configs = vec![
            cfg("Clock", "TimeClock", json!({ "interval_seconds": 1.0 })),
            cfg("Len", "Constant", json!({ "value": 5.0 })),
            cfg("NumStd", "Constant", json!({ "value": 2.0 })),
            cfg("Mid", "Midpoint", json!({ "instrument": instr })),
            cfg("Micro", "Microprice", json!({ "instrument": instr, "exclude_own_orders": true })),
            cfg("Bid", "BookField", json!({ "instrument": instr, "side": "bid", "field": "price", "level": 0 })),
            cfg("Ask", "BookField", json!({ "instrument": instr, "side": "ask", "field": "price", "level": 0 })),
            cfg("EmaMid", "EMA", json!({ "input": "Mid", "clock": "Clock", "length": "Len" })),
            // Can divide by zero whenever Bid == Ask!
            cfg("SpreadRatio", "Expression", json!({ "expression": "s0 / (s2 - s1)", "signals": ["Mid", "Bid", "Ask"] })),
            cfg("SafeCond", "Cond", json!({ "condition": "SpreadRatio", "signal_if_true": "EmaMid", "signal_if_false": "Micro" })),
            cfg("LinComb", "LinearCombination", json!({ "weights": [0.5, 0.5], "signals": ["Micro", "EmaMid"] })),
            cfg("BB", "BollingerBand", json!({ "input": "Mid", "clock": "Clock", "length": "Len", "num_std": "NumStd", "output": "percent_b" })),
        ];

        let registry = SignalRegistry::with_builtins();
        let mut graph = SignalGraph::from_configs(&configs, &registry).unwrap();
        let mut feed = Feed::from_levels(
            instr,
            vec![FeedBookLevel::aggregate(100.0, 10.0)],
            vec![FeedBookLevel::aggregate(101.0, 10.0)],
        );
        let mut ts: u64 = 1_000_000_000;

        for (is_bid, price, qty, dt_ns) in updates {
            ts = ts.saturating_add(dt_ns);
            let side = if is_bid { Side::Buy } else { Side::Sell };
            let book_update = BookUpdate::new(ts, side, price, 0.0, qty);
            feed.apply_book_update(&book_update);
            graph.set_now_ns(ts);
            let event = FeedBookUpdate {
                feed: &feed,
                timestamp: ts,
                update: Some(book_update),
                is_trade_order: false,
                is_synthetic: false,
                changed_other_levels: false,
                order_move: None,
            };
            graph.on_book_update(&event);
            graph.on_before_end_of_packet();
            graph.on_after_packet();
            graph.on_time_clock(ts, &[1_000_000_000]);
            graph.on_time_clock_cleanup();

            // Universal invariant: every valid numeric snapshot must be finite.
            for config in &configs {
                let id = config.id.as_ref().unwrap();
                if let Some(snap) = graph.signal_snapshot(id) {
                    if snap.is_valid {
                        if let SignalValue::Number(v) = snap.value {
                            prop_assert!(
                                v.is_finite(),
                                "signal {:?} produced valid non-finite value {v}",
                                id
                            );
                        }
                    }
                }
            }
        }
    }
}
