//! Groups a batch's cases by the events each takes when run alone: the packets
//! of its own feeds and the ticks of its own `TimeClock`s.
//!
//! Groups share one signal graph. Most signals change only with their inputs,
//! which are the same whoever else reads them. A signal that sees every event,
//! such as `TimeLag`, and any signal computed from one, instead gets a copy per
//! group, and `SignalGraph::set_event_scopes` keeps other groups' events from
//! reaching it. A copy has its own ID inside the run, so outputs translate it
//! back.

use anyhow::{Context, Result};
use monte_config::StrategyConfig;
use monte_core::{InstrumentId, SignalId};
use monte_engine::{EventLoopClockConfig, MarketDataEngine};
use monte_signals::SignalRegistry;
use std::collections::{BTreeMap, BTreeSet};

/// The events one or more cases take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct GroupEvents {
    pub(super) feeds: BTreeSet<InstrumentId>,
    pub(super) clock_intervals_ns: Vec<u64>,
}

/// A run's signal IDs that differ from the strategy's, with the strategy's.
pub(super) type OriginalIds = BTreeMap<SignalId, SignalId>;

pub(super) struct EventGroups {
    pub(super) events: Vec<GroupEvents>,
    /// Each case's group, in case order.
    pub(super) of_case: Vec<usize>,
    /// Each group's copied signals.
    pub(super) copies: Vec<OriginalIds>,
}

/// Separates a copied signal's ID from its group. No configured ID can contain
/// it, and it sorts before every character one can, so copies keep the order
/// of the IDs they stand for.
const COPY_SEPARATOR: char = '#';

struct CaseEvents {
    events: GroupEvents,
    /// The signals that events outside `events` would change, with the inputs
    /// of each.
    unshareable: BTreeMap<SignalId, Vec<SignalId>>,
}

impl CaseEvents {
    fn new(
        strategy: &StrategyConfig,
        instruments: &[InstrumentId],
        registry: &SignalRegistry,
    ) -> Result<Self> {
        let engine = MarketDataEngine::from_signal_configs_and_feeds(
            &strategy.signals,
            &strategy.feeds,
            registry,
        )?;
        let mut unshareable = BTreeMap::new();
        // Evaluation order: every input comes before the signals that read it.
        for signal in engine.signal_graph.signals() {
            if signal.sees_every_event()
                || signal
                    .dependencies()
                    .iter()
                    .any(|id| unshareable.contains_key(id))
            {
                unshareable.insert(signal.id().clone(), signal.dependencies().to_vec());
            }
        }
        Ok(Self {
            events: GroupEvents {
                feeds: (instruments.iter())
                    .filter(|instrument| engine.feeds.contains_key(instrument))
                    .cloned()
                    .collect(),
                clock_intervals_ns: EventLoopClockConfig::from_signal_configs(&strategy.signals)?
                    .time_clock_intervals()
                    .to_vec(),
            },
            unshareable,
        })
    }
}

impl EventGroups {
    /// Group the cases, and give each strategy its group's copies of the
    /// signals that groups cannot share. With one group nothing is renamed.
    pub(super) fn split(
        names: impl Iterator<Item = String>,
        strategies: &mut [StrategyConfig],
        instruments: &[InstrumentId],
        registry: &SignalRegistry,
    ) -> Result<Self> {
        let mut cases: Vec<CaseEvents> = Vec::new();
        // A sweep's cases mostly share every signal, so each graph is built
        // once per run of cases that do.
        let mut case_events = Vec::with_capacity(strategies.len());
        for (index, name) in names.enumerate() {
            let strategy = &strategies[index];
            let same = index > 0
                && strategies[index - 1].signals == strategy.signals
                && strategies[index - 1].feeds == strategy.feeds;
            if !same {
                let events = CaseEvents::new(strategy, instruments, registry)
                    .with_context(|| format!("failed to build strategy case {name}"))?;
                cases.push(events);
            }
            case_events.push(cases.len() - 1);
        }

        let mut groups = Self {
            events: Vec::new(),
            of_case: Vec::with_capacity(strategies.len()),
            copies: Vec::new(),
        };
        for &case in &case_events {
            let events = &cases[case].events;
            let group = groups.events.iter().position(|other| other == events);
            groups.of_case.push(group.unwrap_or_else(|| {
                groups.events.push(events.clone());
                groups.copies.push(OriginalIds::new());
                groups.events.len() - 1
            }));
        }
        if groups.events.len() == 1 {
            return Ok(groups);
        }
        for ((strategy, &group), &case) in
            strategies.iter_mut().zip(&groups.of_case).zip(&case_events)
        {
            let unshareable = &cases[case].unshareable;
            let copies: BTreeMap<_, _> = unshareable
                .keys()
                .map(|id| {
                    (
                        id.clone(),
                        SignalId::from(format!("{id}{COPY_SEPARATOR}{group}")),
                    )
                })
                .collect();
            // A signal with a copied input is itself copied, so its inputs are here.
            strategy.rename_signals(&copies, |signal, input| {
                (unshareable.get(signal)).is_some_and(|inputs| inputs.contains(input))
            });
            groups.copies[group].extend(copies.into_iter().map(|(id, copy)| (copy, id)));
        }
        Ok(groups)
    }

    /// The instruments some case reads, in `instruments`' order, which breaks
    /// ties between packets.
    pub(super) fn feeds(&self, instruments: &[InstrumentId]) -> Vec<InstrumentId> {
        instruments
            .iter()
            .filter(|instrument| {
                self.events
                    .iter()
                    .any(|group| group.feeds.contains(*instrument))
            })
            .cloned()
            .collect()
    }

    /// Keep each group's events from the other groups' copies.
    pub(super) fn scope_signals(&self, market_data: &mut MarketDataEngine) {
        if self.events.len() == 1 {
            return;
        }
        market_data
            .signal_graph
            .set_event_scopes(self.events.len(), |id| {
                self.copies
                    .iter()
                    .position(|copies| copies.contains_key(id))
            });
    }
}

/// The ID the strategy gave a signal.
pub(super) fn original_id(originals: &OriginalIds, id: &mut SignalId) {
    if let Some(original) = originals.get(id) {
        *id = original.clone();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TRADED: &str = "KURU2.MONUSDC";
    const REFERENCE: &str = "COINBASE.MONUSD";

    fn strategy(signals: serde_json::Value) -> StrategyConfig {
        serde_json::from_value(json!({
            "signals": signals,
            "feeds": [
                {"id": "Feed:t", "type": "Feed", "instrument": TRADED},
                {"id": "Feed:r", "type": "Feed", "instrument": REFERENCE},
            ],
            "pnl_mark_signal": "Sum:s",
            "pnl_monitor_params": {"drawdown_reduce": 1.0, "drawdown_shutdown": 2.0},
        }))
        .unwrap()
    }

    fn lagged(clock_s: Option<f64>) -> StrategyConfig {
        let mut signals = vec![
            json!({"id": "Midpoint:m", "type": "Midpoint", "instrument": REFERENCE}),
            json!({"id": "TimeLag:l", "type": "TimeLag", "input": "Midpoint:m", "lag_seconds": 1.0}),
            json!({
                "id": "Sum:s", "type": "LinearCombination",
                "weights": [0.5, 0.5], "signals": ["Midpoint:m", "TimeLag:l"],
            }),
        ];
        if let Some(interval) = clock_s {
            signals.push(
                json!({"id": "TimeClock:c", "type": "TimeClock", "interval_seconds": interval}),
            );
        }
        strategy(signals.into())
    }

    fn split(strategies: &mut [StrategyConfig]) -> EventGroups {
        let names = (0..strategies.len()).map(|i| i.to_string());
        let instruments = [TRADED.into(), REFERENCE.into(), "BYBIT.MONUSDT".into()];
        EventGroups::split(
            names,
            strategies,
            &instruments,
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    #[test]
    fn cases_taking_the_same_events_share_every_signal() {
        let mut strategies = [lagged(None), lagged(None)];
        let groups = split(&mut strategies);
        assert_eq!(groups.of_case, [0, 0]);
        assert_eq!(strategies, [lagged(None), lagged(None)]);
        assert_eq!(
            groups.feeds(&["BYBIT.MONUSDT".into(), REFERENCE.into()]),
            [REFERENCE.into()]
        );
    }

    #[test]
    fn groups_copy_only_signals_that_see_every_event() {
        let mut strategies = [lagged(None), lagged(Some(1.0)), lagged(None)];
        let groups = split(&mut strategies);
        assert_eq!(groups.of_case, [0, 1, 0]);
        let ids = |strategy: &StrategyConfig| -> Vec<String> {
            let ids = strategy
                .signals
                .iter()
                .filter_map(|signal| signal.id.as_ref());
            ids.map(ToString::to_string).collect()
        };
        assert_eq!(
            ids(&strategies[0]),
            ["Midpoint:m", "TimeLag:l#0", "Sum:s#0"]
        );
        assert_eq!(ids(&strategies[2]), ids(&strategies[0]));
        assert_eq!(
            ids(&strategies[1]),
            ["Midpoint:m", "TimeLag:l#1", "Sum:s#1", "TimeClock:c"]
        );
        let mut id = "Sum:s#1".into();
        original_id(&groups.copies[1], &mut id);
        assert_eq!(id, "Sum:s".into());
    }
}
