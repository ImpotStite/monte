//! The mark a strategy's positions and markouts are valued at when its config
//! sets no `pnl_mark_signal`: each traded instrument's microprice without
//! this strategy's own resting orders.
//!
//! Not a midpoint, which a one-sided book drags toward the thin side, so a
//! fill on the thin side looks like a loss before the market moves. And with
//! our orders left in, the mark would lean toward whichever side we were just
//! filled on, scoring our own quotes rather than the market's move.
//!
//! A configured `Microprice` on the instrument with `exclude_own_orders` is
//! that mark; without one, `Microprice:pnl_mark_<instrument>` (`.` as `_`) is
//! added. So a strategy that already prices with it does not compute it twice.

use monte_config::{PnlMarkSignalConfig, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fmt,
};

const SIGNAL_TYPE: &str = "Microprice";

/// The config already uses the id of the mark to add for `instrument`, for a
/// signal that is not that mark.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkSignalIdTaken {
    pub id: SignalId,
    pub instrument: InstrumentId,
}

impl fmt::Display for MarkSignalIdTaken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { id, instrument } = self;
        write!(
            f,
            "{id} is the default PnL mark the strategy process adds for {instrument}; \
             configure it as a Microprice on {instrument} with \
             exclude_own_orders true, or rename it"
        )
    }
}

impl Error for MarkSignalIdTaken {}

/// Why a strategy without a `pnl_mark_signal` cannot take the default one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DefaultPnlMarkError {
    SignalIdTaken(MarkSignalIdTaken),
    /// The default reads the instrument's own book. The strategy has no feed
    /// for it, or says it may be empty (`requires_book: false`), and an
    /// invalid mark would pause it.
    NeedsBook(InstrumentId),
}

impl fmt::Display for DefaultPnlMarkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SignalIdTaken(error) => error.fmt(f),
            Self::NeedsBook(instrument) => write!(
                f,
                "without pnl_mark_signal, {instrument} is marked to its own Microprice, \
                 but its book is not in feeds or has requires_book false: \
                 set pnl_mark_signal, or require the book"
            ),
        }
    }
}

impl Error for DefaultPnlMarkError {}

impl From<MarkSignalIdTaken> for DefaultPnlMarkError {
    fn from(error: MarkSignalIdTaken) -> Self {
        Self::SignalIdTaken(error)
    }
}

/// `strategy` with its PnL marks spelled out. One that sets `pnl_mark_signal`
/// is unchanged. Otherwise each instrument its Actors trade, and each of
/// `starting_positions`, is marked to its own microprice, added if the
/// config has none. Not to an Actor's valuation: a position marked to the
/// model that opened it hides that model's losses.
pub fn with_default_pnl_mark_signals<'a>(
    strategy: &'a StrategyConfig,
    starting_positions: impl IntoIterator<Item = &'a InstrumentId>,
) -> Result<StrategyConfig, DefaultPnlMarkError> {
    let mut with_marks = strategy.clone();
    if strategy.pnl_mark_signal.is_some() {
        return Ok(with_marks);
    }
    let instruments = actor_instruments(strategy).chain(starting_positions);
    let marks = resolve(strategy, instruments)?;
    if let Some(instrument) = marks
        .keys()
        .find(|&instrument| !has_required_book(strategy, instrument))
    {
        return Err(DefaultPnlMarkError::NeedsBook(instrument.clone()));
    }
    with_marks.pnl_mark_signal = Some(PnlMarkSignalConfig::ByInstrument(
        marks
            .iter()
            .map(|(instrument, mark)| (instrument.clone(), mark.id().clone()))
            .collect(),
    ));
    add_missing(&mut with_marks, marks);
    Ok(with_marks)
}

fn actor_instruments(strategy: &StrategyConfig) -> impl Iterator<Item = &InstrumentId> {
    strategy.actors.iter().map(|actor| actor.instrument())
}

fn has_required_book(strategy: &StrategyConfig, instrument: &InstrumentId) -> bool {
    strategy.feed_requires_book(instrument)
        && (strategy.feeds.iter()).any(|feed| names_instrument(&feed.params, instrument))
}

/// Whether `params` name `instrument`, by its current venue name or an old one.
fn names_instrument(params: &Map<String, Value>, instrument: &InstrumentId) -> bool {
    params
        .get("instrument")
        .and_then(Value::as_str)
        .is_some_and(|configured| &InstrumentId::from(configured) == instrument)
}

fn add_missing(strategy: &mut StrategyConfig, marks: BTreeMap<InstrumentId, Mark>) {
    strategy
        .signals
        .extend(marks.into_values().filter_map(|mark| match mark {
            Mark::Added(config) => Some(config),
            Mark::Configured(_) => None,
        }));
}

enum Mark {
    Configured(SignalId),
    Added(SignalConfig),
}

impl Mark {
    fn id(&self) -> &SignalId {
        match self {
            Self::Configured(id) => id,
            Self::Added(config) => config.id.as_ref().expect("added signals have ids"),
        }
    }
}

fn resolve<'a>(
    strategy: &StrategyConfig,
    instruments: impl Iterator<Item = &'a InstrumentId>,
) -> Result<BTreeMap<InstrumentId, Mark>, MarkSignalIdTaken> {
    let instruments: BTreeSet<&InstrumentId> = instruments.collect();
    instruments
        .into_iter()
        .map(|instrument| {
            if let Some(id) = strategy
                .signals
                .iter()
                .find(|signal| is_default_mark(signal, instrument))
                .and_then(|signal| signal.id.clone())
            {
                return Ok((instrument.clone(), Mark::Configured(id)));
            }
            let added = added_signal_config(instrument);
            if strategy.signals.iter().any(|signal| signal.id == added.id) {
                return Err(MarkSignalIdTaken {
                    id: added.id.expect("added signals have ids"),
                    instrument: instrument.clone(),
                });
            }
            Ok((instrument.clone(), Mark::Added(added)))
        })
        .collect()
}

fn is_default_mark(signal: &SignalConfig, instrument: &InstrumentId) -> bool {
    signal.id.is_some()
        && signal.signal_type.as_deref() == Some(SIGNAL_TYPE)
        && names_instrument(&signal.params, instrument)
        && signal.params.get("exclude_own_orders") == Some(&Value::Bool(true))
}

/// `Microprice:pnl_mark_<instrument>`, with each character a signal id
/// cannot hold, such as the instrument's `.`, as `_`.
fn added_signal_config(instrument: &InstrumentId) -> SignalConfig {
    let identifier: String = instrument
        .as_str()
        .chars()
        .map(|character| match character {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '-' => character,
            _ => '_',
        })
        .collect();
    SignalConfig {
        id: Some(SignalId::from(format!(
            "{SIGNAL_TYPE}:pnl_mark_{identifier}"
        ))),
        signal_type: Some(SIGNAL_TYPE.to_owned()),
        params: Map::from_iter([
            ("instrument".to_owned(), Value::from(instrument.as_str())),
            ("exclude_own_orders".to_owned(), Value::Bool(true)),
        ]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_config::RuntimeConfig;

    /// A Quoter on KURU2.XAUT0USDC, with `signals` beside the `Midpoint:fair`
    /// it values with.
    fn strategy(signals: &str) -> StrategyConfig {
        let json = format!(
            r#"{{
              "strategy_id": "Strategy:test",
              "venue": {{
                "type": "Kuru2",
                "instrument": "KURU2.XAUT0USDC",
                "tick_size": 0.000001,
                "market_address": "0xmarket",
                "order_entry": "direct"
              }},
              "strategy": {{
                "actors": [{{
                  "id": "Quoter:q",
                  "type": "Quoter",
                  "valuation": "Midpoint:fair",
                  "instrument": "KURU2.XAUT0USDC",
                  "quantity": 0.05,
                  "iterations_widen": 4,
                  "iterations_max": 8,
                  "baseline_edge_bps": 2,
                  "prop_skew_entry": 0.3,
                  "prop_skew_exit": 0.15,
                  "prop_maintain": 0.1
                }}],
                "signals": [
                  {{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "KURU2.XAUT0USDC"}}
                  {signals}
                ],
                "feeds": [{{"instrument": "KURU2.XAUT0USDC"}}],
                "pnl_mark_signal": "Midpoint:fair",
                "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1000}}
              }}
            }}"#
        );
        RuntimeConfig::from_json(&json).unwrap().strategy
    }

    /// [`strategy`] without its `pnl_mark_signal`.
    fn unmarked(signals: &str) -> StrategyConfig {
        let mut strategy = strategy(signals);
        strategy.pnl_mark_signal = None;
        strategy
    }

    fn ids(signals: &[SignalConfig]) -> Vec<&str> {
        signals
            .iter()
            .map(|signal| signal.id.as_ref().unwrap().as_str())
            .collect()
    }

    /// A configured microprice without our orders is the mark, under its own
    /// id, and nothing is added to compute it a second time.
    #[test]
    fn a_configured_one_is_used_rather_than_duplicated() {
        let strategy = unmarked(
            r#", {"id": "Microprice:fair", "type": "Microprice",
                  "instrument": "KURU2.XAUT0USDC", "exclude_own_orders": true}"#,
        );
        let with = with_default_pnl_mark_signals(&strategy, []).unwrap();
        assert_eq!(ids(&with.signals), ["Midpoint:fair", "Microprice:fair"]);
        assert_eq!(
            with.pnl_mark_signal,
            Some(PnlMarkSignalConfig::ByInstrument(BTreeMap::from([(
                InstrumentId::from("KURU2.XAUT0USDC"),
                SignalId::from("Microprice:fair"),
            )])))
        );
    }

    /// A microprice with our orders in, or on another instrument, is not the
    /// mark, so one is still added.
    #[test]
    fn a_microprice_that_is_not_the_mark_does_not_stand_in_for_it() {
        for other in [
            r#", {"id": "Microprice:fair", "type": "Microprice", "instrument": "KURU2.XAUT0USDC"}"#,
            r#", {"id": "Microprice:fair", "type": "Microprice",
                  "instrument": "KURU2.XAUT0USDC", "exclude_own_orders": false}"#,
            r#", {"id": "Microprice:fair", "type": "Microprice",
                  "instrument": "OKX.XAUUSDTP", "exclude_own_orders": true}"#,
        ] {
            let with = with_default_pnl_mark_signals(&unmarked(other), []).unwrap();
            assert_eq!(
                ids(&with.signals),
                [
                    "Midpoint:fair",
                    "Microprice:fair",
                    "Microprice:pnl_mark_KURU2_XAUT0USDC"
                ],
                "{other}"
            );
        }
    }

    /// The added id configured as the mark is just a configured mark; as
    /// anything else it would clash, so startup refuses it by name.
    #[test]
    fn the_added_id_configured_as_something_else_is_refused() {
        let as_the_mark = unmarked(
            r#", {"id": "Microprice:pnl_mark_KURU2_XAUT0USDC", "type": "Microprice",
                  "instrument": "KURU2.XAUT0USDC", "exclude_own_orders": true}"#,
        );
        assert_eq!(
            ids(&with_default_pnl_mark_signals(&as_the_mark, [])
                .unwrap()
                .signals),
            ["Midpoint:fair", "Microprice:pnl_mark_KURU2_XAUT0USDC"]
        );

        let as_something_else = unmarked(
            r#", {"id": "Microprice:pnl_mark_KURU2_XAUT0USDC", "type": "Microprice",
                  "instrument": "KURU2.XAUT0USDC"}"#,
        );
        let error = with_default_pnl_mark_signals(&as_something_else, [])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Microprice:pnl_mark_KURU2_XAUT0USDC is the default PnL mark"),
            "{error}"
        );
    }

    /// Without a `pnl_mark_signal`, the mark is the traded instrument's own
    /// microprice and never the Actor's valuation.
    #[test]
    fn an_unset_pnl_mark_is_each_instruments_own_microprice() {
        let mut strategy = strategy("");
        assert_eq!(
            with_default_pnl_mark_signals(&strategy, []).unwrap(),
            strategy,
            "a configured PnL mark is left alone"
        );

        strategy.pnl_mark_signal = None;
        let held = InstrumentId::from("OKX.XAUUSDTP");
        assert_eq!(
            with_default_pnl_mark_signals(&strategy, [&held]),
            Err(DefaultPnlMarkError::NeedsBook(held)),
            "a held instrument needs a book too"
        );
        let held = InstrumentId::from("OKX.XAUUSDTP");
        let mut feed = strategy.feeds[0].clone();
        feed.params
            .insert("instrument".to_owned(), Value::from(held.as_str()));
        strategy.feeds.push(feed);
        let with = with_default_pnl_mark_signals(&strategy, [&held]).unwrap();
        let kuru = SignalId::from("Microprice:pnl_mark_KURU2_XAUT0USDC");
        let okx = SignalId::from("Microprice:pnl_mark_OKX_XAUUSDTP");
        assert_eq!(
            with.pnl_mark_signal,
            Some(PnlMarkSignalConfig::ByInstrument(BTreeMap::from([
                (InstrumentId::from("KURU2.XAUT0USDC"), kuru.clone()),
                (held, okx.clone()),
            ])))
        );
        assert_eq!(
            ids(&with.signals),
            ["Midpoint:fair", kuru.as_str(), okx.as_str()]
        );
        // The simulator resolves the marks before the engine does it again.
        assert_eq!(with_default_pnl_mark_signals(&with, []).unwrap(), with);
    }
}
