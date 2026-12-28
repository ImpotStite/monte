//! `RealizedApy` signal.
//!
//! Parameters:
//! - `input`: signal id emitting a positive index of what one share is worth,
//!   such as Pendle's `pyIndex` read by `ExternalScalar`.
//! - `window_s`: how far back to measure the growth of the index, in seconds.
//! - `min_window_s`: optional shorter history that is enough to publish
//!   (default `window_s`).
//!
//! Behavior:
//! - Keeps the index as a step function of event time and compares its latest
//!   value with the one in force `window_s` ago:
//!   `(latest / past) ^ (365 days / elapsed) - 1`.
//! - While the history is shorter than `window_s`, measures from its first
//!   value once `min_window_s` have passed.
//! - Invalid until then, and while `input` is invalid or not positive.

use std::collections::VecDeque;

use monte_config::SignalConfig;
use monte_core::SignalId;

use super::time_to_expiry::NS_PER_YEAR;
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_f64_param, required_f64_param, required_id, required_signal_id_param,
};

/// What the output is computed from.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Growth {
    past: f64,
    latest: f64,
    elapsed_ns: u64,
}

impl Growth {
    fn annualized(self) -> f64 {
        let years = self.elapsed_ns as f64 / NS_PER_YEAR;
        libm::expm1(libm::log1p((self.latest - self.past) / self.past) / years)
    }
}

#[derive(Clone, Debug)]
struct RealizedApySignal {
    id: SignalId,
    input: Dependency,
    dependencies: Vec<SignalId>,
    window_ns: u64,
    min_window_ns: u64,
    /// When the index took each value, oldest first. The front is the value in
    /// force at the start of the window, or the first one seen.
    history: VecDeque<(u64, f64)>,
    published: Option<Growth>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for RealizedApySignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
    }

    fn now_subscribed(&self) -> bool {
        true
    }

    fn on_now_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl RealizedApySignal {
    fn recompute(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let growth = self.growth(ctx);
        // Once the window is full, most events change nothing.
        if growth == self.published {
            return SignalUpdate::none();
        }
        self.published = growth;
        self.set_number_and_validity(growth.map(Growth::annualized).filter(|v| v.is_finite()))
    }

    fn growth(&mut self, ctx: &SignalContext) -> Option<Growth> {
        let now = ctx.now_ns();
        let latest = ctx.valid_finite_number(&self.input).filter(|v| *v > 0.0)?;
        // Before the first event there is no time to record a value at.
        if now == 0 {
            return None;
        }
        self.record(now, latest);
        let window_start = now.saturating_sub(self.window_ns);
        while self.history.len() >= 2 && self.history[1].0 <= window_start {
            self.history.pop_front();
        }
        let &(since, past) = self.history.front()?;
        let elapsed_ns = now.saturating_sub(since.max(window_start));
        (elapsed_ns >= self.min_window_ns).then_some(Growth {
            past,
            latest,
            elapsed_ns,
        })
    }

    fn record(&mut self, now: u64, index: f64) {
        match self.history.back_mut() {
            Some((_, last)) if *last == index => {}
            // Several updates at one time: the last one wins.
            Some((at, last)) if *at >= now => *last = index,
            _ => self.history.push_back((now, index)),
        }
    }
}

impl MutableSignalState for RealizedApySignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_realized_apy_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let input = required_signal_id_param(config, "input")?;
    let window_s = required_f64_param(config, "window_s")?;
    let min_window_s = optional_f64_param(config, "min_window_s")?.unwrap_or(window_s);
    let window_ns = duration_ns(config, "window_s", window_s)?;
    let min_window_ns = duration_ns(config, "min_window_s", min_window_s)?;
    if min_window_ns > window_ns {
        return Err(invalid_field(
            config,
            "min_window_s",
            "must be at most window_s",
        ));
    }
    Ok(Box::new(RealizedApySignal {
        id: required_id(config)?,
        dependencies: vec![input.clone()],
        input: Dependency::new(input),
        window_ns,
        min_window_ns,
        history: VecDeque::new(),
        published: None,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn duration_ns(config: &SignalConfig, field: &str, seconds: f64) -> Result<u64, BuildError> {
    let ns = (seconds * 1_000_000_000.0).round();
    // Converting u64::MAX to f64 rounds up to 2^64, the exclusive upper bound.
    if !(1.0..u64::MAX as f64).contains(&ns) {
        return Err(invalid_field(
            config,
            field,
            "must be a positive number of seconds that fits u64 nanoseconds",
        ));
    }
    Ok(ns as u64)
}

fn invalid_field(config: &SignalConfig, field: &str, message: &str) -> BuildError {
    BuildError::InvalidField {
        signal: config.id.clone(),
        field: field.to_owned(),
        message: message.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_signal_number_close, signal_config},
    };
    use monte_feed::{Feed, FeedScalarUpdate, ScalarUpdate};
    use serde_json::Value;

    const DAY_NS: u64 = 86_400_000_000_000;
    const DAY_S: f64 = 86_400.0;
    const T0: u64 = 1_797_346_873_000_000_000;
    const PT: &str = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C";
    const APY: &str = "RealizedApy:test";

    fn apy(growth: f64, days: f64) -> f64 {
        libm::pow(growth, 365.0 / days) - 1.0
    }

    struct Harness {
        graph: SignalGraph,
        feed: Feed,
    }

    impl Harness {
        fn new(params: Vec<(&str, Value)>) -> Self {
            let mut all = vec![("input", Value::from("ExternalScalar:index"))];
            all.extend(params);
            let graph = SignalGraph::from_configs(
                &[
                    signal_config(
                        "ExternalScalar:index",
                        "ExternalScalar",
                        vec![
                            ("instrument", Value::from(PT)),
                            ("key", Value::from("py_index")),
                        ],
                    ),
                    signal_config(APY, "RealizedApy", all),
                ],
                &SignalRegistry::with_builtins(),
            )
            .unwrap();
            let mut feed = Feed::new(PT);
            graph.apply_feed_subscriptions(&mut feed);
            Self { graph, feed }
        }

        fn index(&mut self, at: u64, value: Option<f64>) -> bool {
            self.graph.set_now_ns(at);
            let update = ScalarUpdate::new(at, PT, "py_index", value);
            self.feed.apply_scalar_update(&update);
            self.graph
                .on_scalar_update(&FeedScalarUpdate::new(&self.feed, update))
                .iter()
                .any(|note| note.id.as_str() == APY)
        }

        fn is_valid(&self) -> bool {
            self.graph.is_valid(&SignalId::from(APY))
        }

        fn assert_apy(&self, expected: f64) {
            assert!(self.is_valid());
            assert_signal_number_close(&self.graph, APY, expected);
        }
    }

    #[test]
    fn compounds_the_growth_over_the_window() {
        // The worked example in docs/signals/realized-apy.md.
        let mut h = Harness::new(vec![("window_s", Value::from(7.0 * DAY_S))]);
        h.index(T0, Some(1.2));
        h.index(T0 + 3 * DAY_NS, Some(1.2006));
        assert!(!h.is_valid());
        h.index(T0 + 7 * DAY_NS, Some(1.2018));
        h.assert_apy(apy(1.0015, 7.0));

        // The start of the window passes the second reading on day 10.
        h.graph.set_now_ns(T0 + 9 * DAY_NS);
        h.assert_apy(apy(1.0015, 7.0));
        h.graph.set_now_ns(T0 + 10 * DAY_NS);
        h.assert_apy(apy(1.2018 / 1.2006, 7.0));

        // An index that stops growing ends at zero, without an update.
        h.graph.set_now_ns(T0 + 14 * DAY_NS);
        h.assert_apy(0.0);
    }

    #[test]
    fn a_shorter_minimum_publishes_from_the_first_reading() {
        let mut h = Harness::new(vec![
            ("window_s", Value::from(7.0 * DAY_S)),
            ("min_window_s", Value::from(DAY_S)),
        ]);
        h.index(T0, Some(1.0));
        h.index(T0 + DAY_NS - 1, Some(1.0001));
        assert!(!h.is_valid());
        h.graph.set_now_ns(T0 + DAY_NS);
        h.assert_apy(apy(1.0001, 1.0));
        h.graph.set_now_ns(T0 + 2 * DAY_NS);
        h.assert_apy(apy(1.0001, 2.0));
        // From the full window on, the elapsed time no longer grows.
        h.index(T0 + 7 * DAY_NS, Some(1.0007));
        h.assert_apy(apy(1.0007, 7.0));
    }

    #[test]
    fn a_loss_is_a_negative_rate() {
        let mut h = Harness::new(vec![("window_s", Value::from(DAY_S))]);
        h.index(T0, Some(1.0));
        h.index(T0 + DAY_NS, Some(0.999));
        h.assert_apy(apy(0.999, 1.0));
    }

    #[test]
    fn invalid_input_invalidates_and_keeps_the_history() {
        let mut h = Harness::new(vec![("window_s", Value::from(2.0 * DAY_S))]);
        h.index(T0, Some(1.0));
        h.index(T0 + DAY_NS, None);
        h.index(T0 + 2 * DAY_NS, Some(1.001));
        h.assert_apy(apy(1.001, 2.0));
        for bad in [None, Some(0.0), Some(-1.0)] {
            h.index(T0 + 2 * DAY_NS + 1, bad);
            assert!(!h.is_valid(), "{bad:?}");
        }
        h.index(T0 + 2 * DAY_NS + 2, Some(1.001));
        h.assert_apy(apy(1.001, 2.0));
    }

    #[test]
    fn the_last_reading_at_one_time_wins_and_repeats_are_quiet() {
        let mut h = Harness::new(vec![("window_s", Value::from(DAY_S))]);
        h.index(T0, Some(1.1));
        h.index(T0, Some(1.0));
        assert!(h.index(T0 + DAY_NS, Some(1.0001)));
        assert!(!h.index(T0 + DAY_NS, Some(1.0001)));
        h.assert_apy(apy(1.0001, 1.0));
    }

    #[test]
    fn overflowing_rates_are_invalid() {
        let mut h = Harness::new(vec![("window_s", Value::from(1.0))]);
        h.index(T0, Some(1.0));
        h.index(T0 + 1_000_000_000, Some(2.0));
        assert!(!h.is_valid());
    }

    #[test]
    fn rejects_invalid_parameters() {
        let input = || ("input", Value::from("ExternalScalar:index"));
        for params in [
            vec![input()],
            vec![("window_s", Value::from(1.0))],
            vec![input(), ("window_s", Value::from(0.0))],
            vec![input(), ("window_s", Value::from(1e12))],
            vec![
                input(),
                ("window_s", Value::from(10.0)),
                ("min_window_s", Value::from(0.0)),
            ],
            vec![
                input(),
                ("window_s", Value::from(10.0)),
                ("min_window_s", Value::from(11.0)),
            ],
        ] {
            let config = signal_config(APY, "RealizedApy", params);
            assert!(build_realized_apy_signal(&config).is_err());
        }
    }
}
