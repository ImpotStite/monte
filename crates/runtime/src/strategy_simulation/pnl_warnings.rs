//! Warnings that a run's `pnl` leaves something out or rests on an old price.
//! They change no result.
use super::summary::{SimulationRunSummary, SimulationSummary};
use monte_core::{InstrumentId, SignalId};
use monte_engine::MarketDataEngine;
use monte_market_data::pendle::yields::token_and_maturity;
use monte_signals::SignalSnapshot;
use monte_strategy::StrategyEngine;
use monte_venues::pendle::definition::PendleTokenKind;
use std::collections::{BTreeMap, BTreeSet};

/// How many strategy cases a warning names before it only counts them.
const MAX_NAMED_CASES: usize = 3;

/// The open positions whose PnL mark is invalid while a book it reads has
/// orders on one side only, each with those books.
pub(super) type OneSidedMarks = BTreeMap<InstrumentId, BTreeSet<InstrumentId>>;

/// `market_data` holds the feeds `engine` reads, and `marks` the final
/// snapshots of its PnL mark signals.
pub(super) fn one_sided_marks(
    engine: &StrategyEngine,
    market_data: &MarketDataEngine,
    marks: &BTreeMap<SignalId, SignalSnapshot>,
) -> OneSidedMarks {
    let open = (engine.strategy.positions_by_instrument().iter())
        .filter(|&(id, &position)| position != 0.0 && !engine.redemption_prices.contains_key(id))
        .filter_map(|(id, _)| Some((id, engine.pnl_mark_signals.get(id)?)));
    open.filter(|(_, signal)| marks.get(signal).is_none_or(|mark| !mark.is_valid))
        .map(|(id, signal)| (id.clone(), one_sided_books(market_data, signal)))
        .filter(|(_, books)| !books.is_empty())
        .collect()
}

/// The books `signal` reads, directly or through other signals, that have
/// orders on one side only.
fn one_sided_books(market_data: &MarketDataEngine, signal: &SignalId) -> BTreeSet<InstrumentId> {
    let mut books = market_data.signal_graph.required_instruments_for(signal);
    books.retain(|id| {
        market_data.feed_is_valid(id)
            && (market_data.feeds.get(id))
                .is_some_and(|feed| feed.best_bid().is_some() != feed.best_ask().is_some())
    });
    books
}

/// Print what [`pnl_warnings`] finds. The Python runners raise each
/// `MONTE_SIM_WARNING` line as a `UserWarning`.
pub(super) fn warn(include_yield: bool, summary: &SimulationRunSummary) {
    for warning in pnl_warnings(include_yield, summary) {
        eprintln!("MONTE_SIM_WARNING: {warning}");
    }
}

fn pnl_warnings(include_yield: bool, summary: &SimulationRunSummary) -> Vec<String> {
    let cases: Vec<(Option<&str>, &SimulationSummary)> = match summary {
        SimulationRunSummary::Single(summary) => vec![(None, summary)],
        SimulationRunSummary::Multi { strategies } => (strategies.iter())
            .map(|(name, summary)| (Some(name.as_str()), summary))
            .collect(),
    };
    // One warning per instrument, however many cases it concerns.
    let mut without_interest: BTreeMap<&InstrumentId, Vec<&str>> = BTreeMap::new();
    let mut one_sided: BTreeMap<(&InstrumentId, &BTreeSet<InstrumentId>), Vec<&str>> =
        BTreeMap::new();
    for &(name, summary) in &cases {
        if !include_yield {
            for id in yt_held(summary) {
                without_interest.entry(id).or_default().extend(name);
            }
        }
        for mark in &summary.one_sided_marks {
            one_sided.entry(mark).or_default().extend(name);
        }
    }
    let interest = without_interest.into_iter().map(|(id, cases)| {
        format!(
            "pnl leaves out the interest on {id}{}, so holding it looks worse than it was \
             and shorting it better (set include_yield=True to count it)",
            in_cases(&cases)
        )
    });
    let marks = one_sided.into_iter().map(|((id, books), cases)| {
        let books: Vec<_> = books.iter().map(InstrumentId::as_str).collect();
        format!(
            "{id}'s PnL mark was invalid at the end of the run{}, with orders on only one side \
             of the {} book, so pnl values the open position at an older price (set \
             pnl_mark_signal to a price that does not need both sides of that book)",
            in_cases(&cases),
            books.join(" and ")
        )
    });
    interest.chain(marks).collect()
}

/// The `YT` this case held or shorted at any time.
fn yt_held(summary: &SimulationSummary) -> impl Iterator<Item = &InstrumentId> {
    (summary.instr_stats.iter())
        .filter(|(_, stats)| stats.min_position != 0.0 || stats.max_position != 0.0)
        .map(|(id, _)| id)
        .filter(|id| matches!(token_and_maturity(id), Some((PendleTokenKind::Yt, _))))
}

fn in_cases(names: &[&str]) -> String {
    match names {
        [] => String::new(),
        [name] => format!(" in strategy case {name}"),
        _ if names.len() <= MAX_NAMED_CASES => format!(" in strategy cases {}", names.join(", ")),
        _ => format!(
            " in {} strategy cases, such as {}",
            names.len(),
            names[..MAX_NAMED_CASES].join(", ")
        ),
    }
}
