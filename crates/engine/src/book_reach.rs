//! Refuses a signal that reads a book deeper than its feed keeps, which would
//! otherwise change the signal's value or validity without a word.

use crate::market_data_engine::MarketDataEngine;
use monte_core::{InstrumentId, SignalId};
use monte_feed::MIN_RETAINED_LEVELS;
use monte_signals::BookReach;
use std::fmt;

/// One signal that reads past what its feed keeps.
#[derive(Clone, Debug, PartialEq)]
pub struct BookReachProblem {
    pub signal: SignalId,
    pub instrument: InstrumentId,
    pub reach: BookReach,
    pub kept_bps: f64,
}

/// Every signal that reads past what its feed keeps.
#[derive(Clone, Debug, PartialEq)]
pub struct BookReachError(pub Vec<BookReachProblem>);

impl fmt::Display for BookReachError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, problem) in self.0.iter().enumerate() {
            if index > 0 {
                writeln!(f)?;
            }
            let BookReachProblem {
                signal,
                instrument,
                reach,
                kept_bps,
            } = problem;
            write!(f, "signal {signal} reads the {instrument} book ")?;
            if reach.bps.is_infinite() {
                write!(
                    f,
                    "with no depth limit, but the feed keeps only {kept_bps} bps from the \
                     midpoint: set the signal's max_depth_bps to at most {kept_bps}, or set"
                )?;
            } else if reach.bps > *kept_bps {
                write!(
                    f,
                    "{} bps deep, but the feed keeps only {kept_bps} bps from the midpoint: \
                     lower the signal's depth, or raise",
                    reach.bps
                )?;
            } else {
                write!(f, "{} levels deep", reach.levels)?;
                if reach.own_levels > 0 {
                    write!(
                        f,
                        " (up to {} of them in place of levels that hold only our own orders)",
                        reach.own_levels
                    )?;
                }
                write!(
                    f,
                    ", but the feed keeps only {kept_bps} bps from the midpoint, \
                     which can be as few as {MIN_RETAINED_LEVELS} levels: read fewer levels, or set"
                )?;
            }
            write!(
                f,
                " feed_settings.{instrument}.max_book_depth_bps (0 keeps every level)"
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for BookReachError {}

impl MarketDataEngine {
    /// Check that every signal reads only what its feeds keep. Call it once
    /// the feed settings and policy overrides are in place.
    pub fn check_book_reach(&self) -> Result<(), BookReachError> {
        let mut problems = Vec::new();
        for signal in self.signal_graph.signals() {
            let reach = signal.book_reach();
            for instrument in signal.book_update_subscriptions() {
                let Some(kept_bps) = self.max_book_depth_bps_for(instrument) else {
                    continue;
                };
                if reach.bps > kept_bps || reach.levels > MIN_RETAINED_LEVELS {
                    problems.push(BookReachProblem {
                        signal: signal.id().clone(),
                        instrument: instrument.clone(),
                        reach,
                        kept_bps,
                    });
                }
            }
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(BookReachError(problems))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_config::{FeedSettings, SignalConfig};
    use monte_signals::SignalRegistry;
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    fn check(signal: Value, settings: Value) -> Result<(), String> {
        let mut signal = signal;
        signal["id"] = json!("Signal:x");
        let instrument = InstrumentId::from(signal["instrument"].as_str().unwrap());
        let signal: SignalConfig = serde_json::from_value(signal).unwrap();
        let settings: FeedSettings = serde_json::from_value(settings).unwrap();
        let mut engine = MarketDataEngine::from_signal_configs(
            &[signal],
            [instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        engine.apply_feed_settings(&BTreeMap::from([(instrument, settings)]));
        engine.check_book_reach().map_err(|error| error.to_string())
    }

    fn notional(instrument: &str, max_depth_bps: Option<f64>) -> Value {
        let mut signal = json!({
            "type": "PriceForNotional", "instrument": instrument, "target_notional": 1000,
        });
        if let Some(bps) = max_depth_bps {
            signal["max_depth_bps"] = json!(bps);
        }
        signal
    }

    #[test]
    fn a_walk_may_go_as_deep_as_the_feed_keeps_and_no_deeper() {
        let btc = "COINBASE.BTCUSD";
        // The default keeps 200 bps.
        assert_eq!(check(notional(btc, Some(200.0)), json!({})), Ok(()));
        assert_eq!(
            check(notional(btc, Some(300.0)), json!({})).unwrap_err(),
            "signal Signal:x reads the COINBASE.BTCUSD book 300 bps deep, but the feed keeps only \
             200 bps from the midpoint: lower the signal's depth, or raise \
             feed_settings.COINBASE.BTCUSD.max_book_depth_bps (0 keeps every level)"
        );
        assert_eq!(
            check(
                notional(btc, Some(300.0)),
                json!({"max_book_depth_bps": 300})
            ),
            Ok(())
        );
        assert!(check(notional(btc, Some(25.0)), json!({"max_book_depth_bps": 5})).is_err());
    }

    #[test]
    fn a_walk_with_no_limit_needs_every_level() {
        let btc = "COINBASE.BTCUSD";
        assert_eq!(
            check(notional(btc, None), json!({})).unwrap_err(),
            "signal Signal:x reads the COINBASE.BTCUSD book with no depth limit, but the feed \
             keeps only 200 bps from the midpoint: set the signal's max_depth_bps to at most 200, \
             or set feed_settings.COINBASE.BTCUSD.max_book_depth_bps (0 keeps every level)"
        );
        assert!(check(notional(btc, None), json!({"max_book_depth_bps": 5000})).is_err());
        assert_eq!(
            check(notional(btc, None), json!({"max_book_depth_bps": 0})),
            Ok(())
        );
        assert_eq!(
            check(notional(btc, None), json!({"caps_book_depth": false})),
            Ok(())
        );
        // These venues' feeds keep every level.
        for instrument in ["KURU2.MONUSDC", "HYPERLIQUID.BTCUSDCP"] {
            assert_eq!(check(notional(instrument, None), json!({})), Ok(()));
        }
    }

    #[test]
    fn a_count_of_levels_may_not_pass_what_a_feed_never_trims() {
        let field = |level: usize| {
            json!({
                "type": "BookField", "instrument": "COINBASE.BTCUSD",
                "side": "bid", "field": "price", "level": level,
            })
        };
        // `level` counts from zero.
        assert_eq!(check(field(19), json!({})), Ok(()));
        assert_eq!(
            check(field(20), json!({})).unwrap_err(),
            "signal Signal:x reads the COINBASE.BTCUSD book 21 levels deep, but the feed keeps \
             only 200 bps from the midpoint, which can be as few as 20 levels: read fewer levels, \
             or set feed_settings.COINBASE.BTCUSD.max_book_depth_bps (0 keeps every level)"
        );
        assert_eq!(check(field(20), json!({"max_book_depth_bps": 0})), Ok(()));
    }

    #[test]
    fn excluding_our_orders_counts_the_levels_they_may_fill() {
        let excluding = |mut signal: Value| {
            signal["instrument"] = json!("COINBASE.BTCUSD");
            signal["exclude_own_orders"] = json!(true);
            signal
        };
        let field = |level: usize| {
            excluding(json!({
                "type": "BookField", "side": "bid", "field": "price", "level": level,
            }))
        };
        for kind in ["Midpoint", "Microprice"] {
            assert_eq!(check(excluding(json!({"type": kind})), json!({})), Ok(()));
        }
        assert_eq!(check(field(4), json!({})), Ok(()));
        let resting = |levels: usize| {
            excluding(json!({
                "type": "PriceForRestingQuantity", "levels": levels, "max_depth_bps": 25,
            }))
        };
        assert_eq!(check(resting(5), json!({})), Ok(()));
        assert!(check(resting(6), json!({})).is_err());
        assert_eq!(
            check(field(5), json!({})).unwrap_err(),
            "signal Signal:x reads the COINBASE.BTCUSD book 21 levels deep (up to 15 of them in \
             place of levels that hold only our own orders), but the feed keeps only 200 bps from \
             the midpoint, which can be as few as 20 levels: read fewer levels, or set \
             feed_settings.COINBASE.BTCUSD.max_book_depth_bps (0 keeps every level)"
        );
        assert_eq!(check(field(5), json!({"max_book_depth_bps": 0})), Ok(()));
    }

    /// Leaving our orders out does not change how far a depth price may read.
    #[test]
    fn excluding_our_orders_keeps_the_depth_limit_of_a_depth_price() {
        for (kind, target) in [
            ("PriceForSize", "target_qty"),
            ("PriceForNotional", "target_notional"),
        ] {
            for bps in [Some(0.0), Some(25.0), Some(200.0), Some(300.0), None] {
                let signal = |exclude: bool| {
                    let mut signal = json!({
                        "type": kind, "instrument": "COINBASE.BTCUSD",
                        "exclude_own_orders": exclude,
                    });
                    signal[target] = json!(1000.0);
                    if let Some(bps) = bps {
                        signal["max_depth_bps"] = json!(bps);
                    }
                    signal
                };
                let excluding = check(signal(true), json!({}));
                assert_eq!(excluding, check(signal(false), json!({})));
                assert_eq!(excluding.is_ok(), bps.is_some_and(|bps| bps <= 200.0));
                let uncapped = json!({"max_book_depth_bps": 0});
                assert_eq!(check(signal(true), uncapped), Ok(()));
            }
        }
    }

    #[test]
    fn signals_with_their_own_window_report_it() {
        let ofi = |key: &str, value: f64| {
            let mut signal = json!({"type": "PassiveOFIImpulse", "instrument": "COINBASE.BTCUSD"});
            signal[key] = json!(value);
            check(signal, json!({}))
        };
        assert_eq!(ofi("band_bps", 15.0), Ok(()));
        assert!(ofi("band_bps", 300.0).is_err());
        assert_eq!(ofi("levels", 5.0), Ok(()));
        assert!(ofi("levels", 21.0).is_err());
        let resting = |levels: usize, bps: f64| {
            let signal = json!({
                "type": "PriceForRestingQuantity", "instrument": "COINBASE.BTCUSD",
                "levels": levels, "max_depth_bps": bps,
            });
            check(signal, json!({}))
        };
        assert_eq!(resting(1, 25.0), Ok(()));
        assert!(resting(21, 25.0).is_err());
        assert!(resting(1, 300.0).is_err());
    }
}
