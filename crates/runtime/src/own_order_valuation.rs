//! Names valuation and edge inputs that would move with the strategy's own quotes.
//!
//! A live venue's book shows our resting orders. An Actor valued with a Signal
//! that reads a book the strategy quotes sees our quote there, so a quote at
//! the top of the book moves the valuation, which moves the quote again. A
//! simulation replays books without our orders and never shows this.

use monte_config::{ActorConfig, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
use serde_json::Value;
use std::collections::BTreeSet;

/// One line for each Actor valued, directly or through other Signals, with the
/// book of an instrument the strategy quotes, our orders included. Names only
/// the Signals that can leave them out with `exclude_own_orders`.
pub fn warnings(strategy: &StrategyConfig) -> Vec<String> {
    let quoted: BTreeSet<&InstrumentId> = strategy
        .actors
        .iter()
        .filter(|actor| actor.as_quoter().is_some())
        .map(ActorConfig::instrument)
        .collect();
    strategy
        .actors
        .iter()
        .filter_map(|actor| {
            let signals: Vec<String> = valuation_signals(strategy, actor)
                .into_iter()
                .filter(|signal| counts_own_orders(signal, &quoted))
                .filter_map(|signal| signal.id.as_ref().map(ToString::to_string))
                .collect();
            (!signals.is_empty()).then(|| {
                let (usage, target) = if actor.fields().baseline_edge_bps.signal().is_some() {
                    ("uses", "valuation or edge")
                } else {
                    ("is valued with", "valuation")
                };
                format!(
                    "{} {usage} {}, which counts this strategy's own orders on a book it \
                     quotes: live, its quotes can move their own {target}. Set \
                     exclude_own_orders to leave them out",
                    actor.id(),
                    signals.join(", ")
                )
            })
        })
        .collect()
}

/// Every Signal behind the Actor's valuations and edge.
fn valuation_signals<'a>(
    strategy: &'a StrategyConfig,
    actor: &ActorConfig,
) -> Vec<&'a SignalConfig> {
    let fields = actor.fields();
    let mut wanted: BTreeSet<SignalId> = [
        Some(fields.valuation),
        fields.bid_valuation,
        fields.ask_valuation,
        fields.baseline_edge_bps.signal(),
    ]
    .into_iter()
    .flatten()
    .cloned()
    .collect();
    let mut pending: Vec<SignalId> = wanted.iter().cloned().collect();
    while let Some(id) = pending.pop() {
        let signal = strategy
            .signals
            .iter()
            .find(|signal| signal.id.as_ref() == Some(&id));
        for dependency in signal.into_iter().flat_map(SignalConfig::dependencies) {
            if wanted.insert(dependency.clone()) {
                pending.push(dependency);
            }
        }
    }
    strategy
        .signals
        .iter()
        .filter(|signal| signal.id.as_ref().is_some_and(|id| wanted.contains(id)))
        .collect()
}

fn counts_own_orders(signal: &SignalConfig, quoted: &BTreeSet<&InstrumentId>) -> bool {
    let param = |name| signal.params.get(name).and_then(Value::as_str);
    let can_exclude = match signal.signal_type.as_deref() {
        Some(
            "Midpoint"
            | "Microprice"
            | "PriceForSize"
            | "PriceForNotional"
            | "PriceForRestingQuantity",
        ) => true,
        Some("BookField") => matches!(param("field"), Some("price" | "quantity")),
        _ => false,
    };
    can_exclude
        && signal.params.get("exclude_own_orders") != Some(&Value::Bool(true))
        && param("instrument").is_some_and(|name| quoted.contains(&InstrumentId::from(name)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_config::EdgeConfig;

    /// A Quoter on KURU2.MONUSDC valued with `valuation`.
    fn strategy(valuation: &str, signals: &str) -> StrategyConfig {
        StrategyConfig::from_json(&format!(
            r#"{{
              "actors": [{{
                "id": "Quoter:q", "type": "Quoter", "valuation": "{valuation}",
                "instrument": "KURU2.MONUSDC", "quantity": 1000,
                "iterations_widen": 4, "iterations_max": 8, "baseline_edge_bps": 2,
                "prop_skew_entry": 0.3, "prop_skew_exit": 0.15, "prop_maintain": 0.1
              }}],
              "signals": [{signals}],
              "feeds": [{{"instrument": "KURU2.MONUSDC"}}, {{"instrument": "OKX.MONUSDT"}}],
              "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1000}}
            }}"#
        ))
        .unwrap()
    }

    const OWN: &str =
        r#"{"id": "Midpoint:own", "type": "Midpoint", "instrument": "KURU2.MONUSDC"}"#;
    const OTHER: &str =
        r#"{"id": "Midpoint:other", "type": "Midpoint", "instrument": "OKX.MONUSDT"}"#;

    #[test]
    fn warns_when_only_the_edge_signal_reads_our_orders() {
        let mut config = strategy("Midpoint:other", &[OTHER, OWN].join(","));
        let ActorConfig::Quoter(actor) = &mut config.actors[0] else {
            unreachable!()
        };
        actor.baseline_edge_bps = EdgeConfig::Signal("Midpoint:own".into());
        let messages = warnings(&config);
        assert_eq!(messages.len(), 1);
        assert!(messages[0].contains("Midpoint:own"));
        assert!(messages[0].contains("valuation or edge"));
    }

    #[test]
    fn names_a_book_signal_that_counts_our_quotes() {
        let warnings = warnings(&strategy("Midpoint:own", OWN));
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].starts_with("Quoter:q is valued with Midpoint:own, which"),
            "{warnings:?}"
        );
    }

    #[test]
    fn names_the_depth_prices_that_count_our_quotes() {
        for (kind, params) in [
            ("PriceForSize", r#""target_qty": 1000"#),
            ("PriceForNotional", r#""target_notional": 1000"#),
            ("PriceForRestingQuantity", r#""max_depth_bps": 25"#),
        ] {
            let signal = |exclude: &str| {
                format!(
                    r#"{{"id": "{kind}:own", "type": "{kind}",
                    "instrument": "KURU2.MONUSDC", {params}{exclude}}}"#
                )
            };
            let id = format!("{kind}:own");
            let counted = warnings(&strategy(&id, &signal("")));
            assert_eq!(counted.len(), 1, "{counted:?}");
            assert!(counted[0].contains(&id), "{counted:?}");
            let excluding = signal(r#", "exclude_own_orders": true"#);
            assert!(warnings(&strategy(&id, &excluding)).is_empty());
        }
    }

    #[test]
    fn finds_it_behind_other_signals_and_names_only_those_we_quote() {
        let fair = r#"{"id": "LinearCombination:fair", "type": "LinearCombination",
            "signals": ["Midpoint:own", "Midpoint:other"], "weights": [0.5, 0.5]}"#;
        let warnings = warnings(&strategy(
            "LinearCombination:fair",
            &[OWN, OTHER, fair].join(","),
        ));
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("valued with Midpoint:own, which"));
    }

    #[test]
    fn says_nothing_when_our_orders_are_left_out_or_the_book_is_not_quoted() {
        let excluding = r#"{"id": "Midpoint:own", "type": "Midpoint",
            "instrument": "KURU2.MONUSDC", "exclude_own_orders": true}"#;
        assert!(warnings(&strategy("Midpoint:own", excluding)).is_empty());
        assert!(warnings(&strategy("Midpoint:other", &[OTHER, OWN].join(","))).is_empty());
    }
}
