//! `Aggregate` signal.
//!
//! Parameters:
//! - `input_signal`: numeric signal to sample.
//! - `mode`: `sum`, `delta`, `min`, `max`, `mean`, `first`, `last`, or
//!   `count`.
//! - `sample_signal`: optional numeric signal. When present, the aggregate
//!   samples `input_signal` each time `sample_signal` turns valid and nonzero,
//!   as a `TimeClock` does on each tick. When omitted or `null`, it samples
//!   during every pre-reset end-of-packet phase, which a time-clock tick also
//!   runs.
//! - `start_ns`: optional integer nanosecond timestamp. Samples taken while the
//!   graph's `now_ns` is earlier are left out, so replay's book seeding and
//!   warmup before a window do not count. Omitted or `null` counts every
//!   sample.
//!
//! Behavior:
//! - Skips a sample whose input is invalid, non-numeric, or not finite.
//! - `sum` adds each sample; `count` counts samples. Both start valid at `0.0`.
//! - `delta` adds each sample's change since the input's previous sample,
//!   taking the input as `0.0` before its first. It suits a running count such
//!   as `MarketDataCounter`: summed over a window, it is the window's
//!   increase. Samples before `start_ns` move the baseline without adding to
//!   the total. Starts valid at `0.0`.
//! - `min`, `max`, `mean` (of the samples), `first`, and `last` start invalid
//!   and become valid with the first counted sample.
//! - Never resets; aggregate a new window with a new run.

use monte_config::SignalConfig;
use monte_core::SignalId;
use serde_json::Value;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_signal_id_param, required_id, required_signal_id_param, required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AggregateMode {
    Sum,
    Delta,
    Min,
    Max,
    Mean,
    First,
    Last,
    Count,
}

impl AggregateMode {
    fn parse(config: &SignalConfig) -> Result<Self, BuildError> {
        Ok(match required_string_param(config, "mode")?.as_str() {
            "sum" => Self::Sum,
            "delta" => Self::Delta,
            "min" => Self::Min,
            "max" => Self::Max,
            "mean" => Self::Mean,
            "first" => Self::First,
            "last" => Self::Last,
            "count" => Self::Count,
            other => {
                return Err(BuildError::InvalidField {
                    signal: config.id.clone(),
                    field: "mode".to_owned(),
                    message: format!(
                        "must be sum, delta, min, max, mean, first, last, or count, got {other}"
                    ),
                });
            }
        })
    }

    /// Whether the aggregate has a value before any sample is counted.
    fn starts_valid(self) -> bool {
        matches!(self, Self::Sum | Self::Delta | Self::Count)
    }
}

#[derive(Clone, Debug)]
struct AggregateSignal {
    id: SignalId,
    input_signal: Dependency,
    sample_signal: Option<Dependency>,
    start_ns: Option<u64>,
    mode: AggregateMode,
    dependencies: Vec<SignalId>,
    /// Whether `sample_signal` was valid and nonzero when last seen, so a
    /// sample is taken only when it turns so.
    sample_active: bool,
    /// The input at the previous sample, for `delta`.
    previous_input: Option<f64>,
    total: f64,
    count: u64,
    extreme: Option<f64>,
    first: Option<f64>,
    last: Option<f64>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for AggregateSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        self.sample_signal.is_none()
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input_signal.resolve(ctx);
        if let Some(sample_signal) = &mut self.sample_signal {
            sample_signal.resolve(ctx);
        }
    }

    fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.sample(ctx)
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.sample_on_edge(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.sample_on_edge(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        // Cleanup resets impulses; it rearms the edge but never samples.
        self.sample_active = self.sample_signal_active(ctx);
        SignalUpdate::none()
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl AggregateSignal {
    fn sample_signal_active(&self, ctx: &SignalContext) -> bool {
        self.sample_signal.as_ref().is_some_and(|signal| {
            ctx.valid_number(signal)
                .is_some_and(|value| value.is_finite() && value != 0.0)
        })
    }

    fn sample_on_edge(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if self.sample_signal.is_none() {
            return SignalUpdate::none();
        }
        let active = self.sample_signal_active(ctx);
        let rising = active && !self.sample_active;
        self.sample_active = active;
        if rising {
            self.sample(ctx)
        } else {
            SignalUpdate::none()
        }
    }

    fn sample(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let Some(input) = ctx
            .valid_number(&self.input_signal)
            .filter(|value| value.is_finite())
        else {
            return SignalUpdate::none();
        };
        let counted = self
            .start_ns
            .is_none_or(|start_ns| ctx.now_ns() >= start_ns);
        if self.mode == AggregateMode::Delta {
            if counted {
                self.total += input - self.previous_input.unwrap_or(0.0);
            }
            self.previous_input = Some(input);
        } else if counted {
            self.count += 1;
            self.total += input;
            self.first.get_or_insert(input);
            self.last = Some(input);
            self.extreme = Some(match (self.mode, self.extreme) {
                (AggregateMode::Min, Some(extreme)) => extreme.min(input),
                (AggregateMode::Max, Some(extreme)) => extreme.max(input),
                _ => input,
            });
        }
        let next = self.current();
        self.set_number_and_validity(next)
    }

    fn current(&self) -> Option<f64> {
        match self.mode {
            AggregateMode::Sum | AggregateMode::Delta => Some(self.total),
            AggregateMode::Count => Some(self.count as f64),
            AggregateMode::Min | AggregateMode::Max => self.extreme,
            AggregateMode::Mean => (self.count > 0).then(|| self.total / self.count as f64),
            AggregateMode::First => self.first,
            AggregateMode::Last => self.last,
        }
    }
}

impl MutableSignalState for AggregateSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_aggregate_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    let input_signal = required_signal_id_param(config, "input_signal")?;
    let sample_signal = optional_signal_id_param(config, "sample_signal")?;
    let mode = AggregateMode::parse(config)?;
    let start_ns = optional_u64_param(config, "start_ns")?;
    let mut dependencies = vec![input_signal.clone()];
    if let Some(sample_signal) = &sample_signal {
        dependencies.push(sample_signal.clone());
    }
    let starts_valid = mode.starts_valid();

    Ok(Box::new(AggregateSignal {
        id: required_id(config)?,
        input_signal: Dependency::new(input_signal),
        sample_signal: sample_signal.map(Dependency::new),
        start_ns,
        mode,
        dependencies,
        sample_active: false,
        previous_input: None,
        total: 0.0,
        count: 0,
        extreme: None,
        first: None,
        last: None,
        value: if starts_valid {
            SignalValue::Number(0.0)
        } else {
            SignalValue::default()
        },
        is_valid: starts_valid,
    }))
}

fn optional_u64_param(config: &SignalConfig, field: &str) -> Result<Option<u64>, BuildError> {
    match config.params.get(field) {
        Some(Value::Null) | None => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| BuildError::InvalidField {
                signal: config.id.clone(),
                field: field.to_owned(),
                message: "must be a non-negative integer or null".to_owned(),
            }),
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_signal_number_close, signal_config},
    };
    use monte_core::{Side, SignalId};
    use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    const PRICE: &str = "TradePacketAccumulatorImpulse:price";
    const COUNTER: &str = "MarketDataCounter:packets";
    const CLOCK: &str = "TimeClock:1s";
    const SECOND: u64 = 1_000_000_000;

    fn aggregate(
        id: &str,
        input: &str,
        mode: &str,
        extra: Vec<(&str, Value)>,
    ) -> monte_config::SignalConfig {
        let mut params = vec![
            ("input_signal", Value::String(input.to_owned())),
            ("mode", Value::String(mode.to_owned())),
        ];
        params.extend(extra);
        signal_config(id, "Aggregate", params)
    }

    fn graph(aggregates: Vec<monte_config::SignalConfig>) -> SignalGraph {
        let mut configs = vec![
            signal_config(
                PRICE,
                "TradePacketAccumulatorImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("min_price".to_owned())),
                ],
            ),
            signal_config(
                COUNTER,
                "MarketDataCounter",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("mode", Value::String("packets".to_owned())),
                ],
            ),
            signal_config(
                CLOCK,
                "TimeClock",
                vec![("interval_seconds", Value::from(1.0))],
            ),
        ];
        configs.extend(aggregates);
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }

    /// One packet at `now_ns` holding a trade at each of `prices`.
    fn packet(runtime: &mut SignalGraph, now_ns: u64, prices: &[f64]) {
        runtime.set_now_ns(now_ns);
        for &price in prices {
            let mut feed = Feed::new("EX.A");
            runtime.apply_feed_subscriptions(&mut feed);
            runtime.on_trade_update(&FeedTradeUpdate::new(
                &feed,
                TradeUpdate::new(1, Side::Buy, price, 1.0),
            ));
        }
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
    }

    /// A time-clock tick, run through the phases signal sampling runs.
    fn tick(runtime: &mut SignalGraph, now_ns: u64) {
        runtime.on_time_clock(now_ns, &[SECOND]);
        runtime.on_before_end_of_packet();
        runtime.on_time_clock_cleanup();
        runtime.on_after_packet();
    }

    fn assert_invalid(runtime: &SignalGraph, id: &str) {
        assert!(
            !runtime.is_valid(&SignalId::from(id)),
            "{id} should be invalid"
        );
    }

    #[test]
    fn packet_samples_skip_packets_without_a_trade() {
        let mut runtime = graph(vec![
            aggregate("Aggregate:min", PRICE, "min", vec![]),
            aggregate("Aggregate:max", PRICE, "max", vec![]),
            aggregate("Aggregate:count", PRICE, "count", vec![]),
            aggregate("Aggregate:first", PRICE, "first", vec![]),
            aggregate("Aggregate:last", PRICE, "last", vec![]),
        ]);
        assert_invalid(&runtime, "Aggregate:min");
        assert_signal_number_close(&runtime, "Aggregate:count", 0.0);

        packet(&mut runtime, SECOND / 2, &[10.0, 8.0]);
        packet(&mut runtime, SECOND / 2 + 1, &[]);
        // A time-clock tick runs an end-of-packet phase too; with no trade
        // in it, the packet minimum is invalid and nothing is counted.
        tick(&mut runtime, SECOND);
        packet(&mut runtime, SECOND + 1, &[12.0]);

        assert_signal_number_close(&runtime, "Aggregate:min", 8.0);
        assert_signal_number_close(&runtime, "Aggregate:max", 12.0);
        assert_signal_number_close(&runtime, "Aggregate:count", 2.0);
        assert_signal_number_close(&runtime, "Aggregate:first", 8.0);
        assert_signal_number_close(&runtime, "Aggregate:last", 12.0);
    }

    #[test]
    fn start_ns_leaves_out_earlier_samples() {
        let start = 5 * SECOND;
        let mut runtime = graph(vec![
            aggregate(
                "Aggregate:sum",
                PRICE,
                "sum",
                vec![("start_ns", Value::from(start))],
            ),
            aggregate(
                "Aggregate:mean",
                PRICE,
                "mean",
                vec![("start_ns", Value::from(start))],
            ),
        ]);

        packet(&mut runtime, start - 1, &[100.0]);
        assert_signal_number_close(&runtime, "Aggregate:sum", 0.0);
        assert_invalid(&runtime, "Aggregate:mean");

        packet(&mut runtime, start, &[3.0]);
        packet(&mut runtime, start + 1, &[5.0]);
        assert_signal_number_close(&runtime, "Aggregate:sum", 8.0);
        assert_signal_number_close(&runtime, "Aggregate:mean", 4.0);
    }

    #[test]
    fn delta_counts_a_running_total_from_the_window_start() {
        let start = 5 * SECOND;
        let mut runtime = graph(vec![
            aggregate("Aggregate:all", COUNTER, "delta", vec![]),
            aggregate(
                "Aggregate:window",
                COUNTER,
                "delta",
                vec![("start_ns", Value::from(start))],
            ),
        ]);

        // Two seeding packets before the window move only the baseline.
        packet(&mut runtime, start - 2, &[1.0]);
        packet(&mut runtime, start - 1, &[1.0]);
        assert_signal_number_close(&runtime, "Aggregate:all", 2.0);
        assert_signal_number_close(&runtime, "Aggregate:window", 0.0);

        packet(&mut runtime, start, &[1.0]);
        tick(&mut runtime, 6 * SECOND);
        packet(&mut runtime, 6 * SECOND + 1, &[1.0]);
        assert_signal_number_close(&runtime, "Aggregate:all", 4.0);
        assert_signal_number_close(&runtime, "Aggregate:window", 2.0);
    }

    #[test]
    fn sample_signal_samples_once_per_tick_and_never_on_packets() {
        let mut runtime = graph(vec![
            aggregate(
                "Aggregate:ticks",
                COUNTER,
                "count",
                vec![("sample_signal", Value::String(CLOCK.to_owned()))],
            ),
            aggregate(
                "Aggregate:mean",
                COUNTER,
                "mean",
                vec![("sample_signal", Value::String(CLOCK.to_owned()))],
            ),
            aggregate(
                "Aggregate:windowed",
                COUNTER,
                "first",
                vec![
                    ("sample_signal", Value::String(CLOCK.to_owned())),
                    ("start_ns", Value::from(2 * SECOND)),
                ],
            ),
        ]);

        packet(&mut runtime, SECOND / 2, &[1.0]);
        assert_signal_number_close(&runtime, "Aggregate:ticks", 0.0);
        assert_invalid(&runtime, "Aggregate:mean");

        tick(&mut runtime, SECOND); // counter 1
        packet(&mut runtime, SECOND + 1, &[1.0]);
        packet(&mut runtime, SECOND + 2, &[1.0]);
        tick(&mut runtime, 2 * SECOND); // counter 3
        tick(&mut runtime, 3 * SECOND); // counter 3

        assert_signal_number_close(&runtime, "Aggregate:ticks", 3.0);
        assert_signal_number_close(&runtime, "Aggregate:mean", 7.0 / 3.0);
        assert_signal_number_close(&runtime, "Aggregate:windowed", 3.0);
    }

    #[test]
    fn rejects_an_unknown_mode() {
        let configs = vec![
            signal_config(
                CLOCK,
                "TimeClock",
                vec![("interval_seconds", Value::from(1.0))],
            ),
            aggregate("Aggregate:x", CLOCK, "median", vec![]),
        ];
        let error = SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins())
            .expect_err("median is not a mode");
        assert!(error.to_string().contains("median"), "{error}");
    }
}
