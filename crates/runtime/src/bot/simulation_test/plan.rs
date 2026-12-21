//! A plan: everything a run will be. A plan comes from a seed alone, or from
//! a file (a hand-written scenario, or a seed's plan saved to rerun).

use super::rng::Rng;
use monte_core::InstrumentId;
use monte_core::venue_capabilities::venue_capabilities_for_instrument;
use serde::{Deserialize, Serialize};

/// Defaults for hand-written plans that omit instrument names.
pub(super) const DEFAULT_TRADED: &str = "HYPERLIQUID.MONUSDCP";
pub(super) const DEFAULT_REFERENCE: &str = "COINBASE.MONUSD";
pub(super) const TICK_SIZE: f64 = 0.000_001;

/// Representative tradable venues spanning all four live-stream kinds:
/// - full snapshot on every book update (`HYPERLIQUID`, `HELLOTRADE`);
/// - one subscribe snapshot then level deltas (`COINBASE`, `OKX`, `LIGHTER`);
/// - periodic minute snapshots plus level deltas (`BINANCE`, `KRAKEN`, `BYBIT`);
/// - order-by-order periodic recorder snapshots plus order updates (`KURU2`, `CRYSTAL`).
pub(super) const TRADED_INSTRUMENTS: &[&str] = &[
    "HYPERLIQUID.MONUSDCP",
    "HELLOTRADE.MONUSDCP",
    "COINBASE.MONUSD",
    "OKX.MONUSDT",
    "LIGHTER.MONUSDCP",
    "BINANCE.MONUSDTP",
    "KRAKEN.MONUSD",
    "BYBIT.MONUSDTP",
    "KURU2.MONUSDC",
    "CRYSTAL.MONUSDC",
];

/// Representative reference instruments a plan may pair with the traded venue,
/// including an off-chain order-by-order feed (`XNAS.DBMBO.MON`).
pub(super) const REFERENCE_INSTRUMENTS: &[&str] = &[
    "HYPERLIQUID.MONUSDCP",
    "HELLOTRADE.MONUSDCP",
    "COINBASE.MONUSD",
    "OKX.MONUSDT",
    "LIGHTER.MONUSDCP",
    "BINANCE.MONUSDTP",
    "KRAKEN.MONUSD",
    "BYBIT.MONUSDTP",
    "KURU2.MONUSDC",
    "CRYSTAL.MONUSDC",
    "XNAS.DBMBO.MON",
];

fn default_traded_instrument() -> String {
    DEFAULT_TRADED.to_owned()
}

fn default_reference_instrument() -> String {
    DEFAULT_REFERENCE.to_owned()
}

fn default_level_change_rate() -> f64 {
    0.2
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    /// What a hand-written scenario is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) description: Option<String>,
    pub(super) seed: u64,
    pub(super) run: RunPlan,
    pub(super) market: MarketPlan,
    #[serde(default)]
    pub(super) feed: FeedPlan,
    pub(super) venue: VenuePlan,
    pub(super) strategy: StrategyPlan,
    /// Commands an operator sends on the strategy's control subject, as
    /// JSON, in time order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) control: Vec<ControlCommand>,
    /// When the process is killed (after the run starts): no shutdown and no
    /// cancels, and requests it already sent still land.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) crashes_at_ms: Vec<u64>,
    #[serde(default)]
    pub(super) restart: RestartPlan,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunPlan {
    /// Simulated wall-clock time the run starts at, in Unix nanoseconds.
    pub(super) start_ns: u64,
    pub(super) duration_ms: u64,
    /// How long graceful shutdown waits for its cancels.
    pub(super) shutdown_grace_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MarketPlan {
    #[serde(default = "default_traded_instrument")]
    pub(super) traded_instrument: String,
    #[serde(default = "default_reference_instrument")]
    pub(super) reference_instrument: String,
    pub(super) start_price: f64,
    /// Volatility of the hidden true price, in bps per square-root second.
    pub(super) volatility_bps: f64,
    /// The gap between two market updates is drawn from this range.
    pub(super) update_interval_ms: (u64, u64),
    pub(super) traded: BookPlan,
    pub(super) reference: BookPlan,
    /// Sudden moves of the true price.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) jumps: Vec<Jump>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BookPlan {
    /// The instrument's midpoint is the true price shifted by this much.
    pub(super) basis_bps: f64,
    pub(super) spread_bps: f64,
    pub(super) levels: usize,
    pub(super) level_spacing_bps: f64,
    pub(super) level_quantity: (f64, f64),
    /// Chance a level the last book also had changes its quantity.
    #[serde(default = "default_level_change_rate")]
    pub(super) level_change_rate: f64,
    /// How often an update to this instrument also prints a trade.
    pub(super) trade_rate: f64,
    pub(super) trade_quantity: (f64, f64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Jump {
    pub(super) at_ms: u64,
    pub(super) bps: f64,
}

/// Faults on the live stream between the recorders and the strategy. The
/// default is a perfect stream.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct FeedPlan {
    /// Chance a message is lost, leaving a gap in its publisher sequence.
    pub(super) drop_rate: f64,
    /// Chance a message arrives unparseable.
    pub(super) garble_rate: f64,
    /// Chance a book arrives crossed, its bids and asks swapped.
    pub(super) cross_rate: f64,
    /// Extra delivery delay per message, uniform in `[min, max]` ms. An
    /// instrument's messages still arrive in order.
    pub(super) delay_ms: (u64, u64),
    /// Spans in which an instrument's messages arrive late, as from a
    /// recorder or NATS falling behind.
    pub(super) lags: Vec<Lag>,
    /// Times an instrument's recorder restarts: a new publisher session.
    pub(super) recorder_restarts: Vec<RecorderRestart>,
    /// When the NATS connection fails.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) disconnect_at_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Lag {
    pub(super) instrument: String,
    pub(super) at_ms: u64,
    pub(super) duration_ms: u64,
    pub(super) lag_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RecorderRestart {
    pub(super) instrument: String,
    pub(super) at_ms: u64,
}

/// How the simulated venue answers. Requests naming the same order land in
/// the order they were sent.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VenuePlan {
    /// From a request leaving the strategy to the venue applying it,
    /// uniform in `[min, max]` ms.
    pub(super) latency_ms: (u64, u64),
    /// From the venue applying a request or filling an order to the
    /// strategy hearing of it, uniform in `[min, max]` ms.
    #[serde(default)]
    pub(super) report_ms: (u64, u64),
    /// Chance the venue rejects a submit.
    #[serde(default)]
    pub(super) reject_rate: f64,
    /// Chance the venue refuses an order's first cancel, leaving it resting.
    #[serde(default)]
    pub(super) cancel_reject_rate: f64,
    /// Chance a request is slow, landing `slow_ms` later than its latency.
    /// It holds up later requests naming the same order.
    #[serde(default)]
    pub(super) slow_rate: f64,
    #[serde(default)]
    pub(super) slow_ms: (u64, u64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StrategyPlan {
    /// The instrument the Quoter's `Midpoint` valuation reads.
    pub(super) valuation_instrument: String,
    pub(super) quantity: f64,
    pub(super) baseline_edge_bps: f64,
    pub(super) iterations_widen: u64,
    pub(super) iterations_max: u64,
    pub(super) prop_skew_entry: f64,
    pub(super) prop_skew_exit: f64,
    pub(super) prop_maintain: f64,
    pub(super) price_change_mode: String,
    #[serde(default)]
    pub(super) post_only: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ControlCommand {
    pub(super) at_ms: u64,
    /// The command as NATS carries it, so a plan can also send one the
    /// strategy cannot read.
    pub(super) command: serde_json::Value,
}

/// What follows a crash, as a service manager restarts the process. A
/// restarted process loads `Stopped`, production's default.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct RestartPlan {
    /// Require each restarted process to submit after a traded book snapshot.
    pub(super) require_submit_after_snapshot: bool,
    /// From the process dying to the next one starting up.
    pub(super) delay_ms: u64,
    /// An operator sets `Normal` this long after a restart.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) resume_after_ms: Option<u64>,
}

impl Default for RestartPlan {
    fn default() -> Self {
        Self {
            require_submit_after_snapshot: false,
            delay_ms: 6_000,
            resume_after_ms: None,
        }
    }
}

impl Plan {
    pub(super) fn from_seed(seed: u64) -> Self {
        // Each field draws from its own stream, so a new draw shifts no
        // other field.
        let at = |path: &str| Rng::new(seed, &format!("plan:{path}"));
        let book = |name: &str| {
            let field = |field: &str| at(&format!("market.{name}.{field}"));
            BookPlan {
                basis_bps: field("basis_bps").pick(&[0.0, 0.0, 5.0, -5.0, 25.0, -25.0]),
                spread_bps: field("spread_bps").pick(&[2.0, 5.0, 10.0, 30.0]),
                levels: field("levels").int(1, 5) as usize,
                level_spacing_bps: field("level_spacing_bps").pick(&[1.0, 2.0, 5.0]),
                level_quantity: field("level_quantity")
                    .pick(&[(100.0, 1_000.0), (1_000.0, 50_000.0)]),
                level_change_rate: field("level_change_rate").pick(&[0.05, 0.2, 1.0]),
                trade_rate: field("trade_rate").pick(&[0.0, 0.1, 0.3, 0.7]),
                trade_quantity: field("trade_quantity").pick(&[(10.0, 500.0), (500.0, 20_000.0)]),
            }
        };
        let traded_instrument = at("market.traded_instrument").pick(TRADED_INSTRUMENTS);
        let reference_candidates: Vec<&str> = REFERENCE_INSTRUMENTS
            .iter()
            .copied()
            .filter(|instrument| *instrument != traded_instrument)
            .collect();
        let reference_instrument = at("market.reference_instrument").pick(&reference_candidates);
        let capabilities =
            venue_capabilities_for_instrument(&InstrumentId::from(traded_instrument));
        let post_only = capabilities.requires_post_only || at("strategy.post_only").bool(0.5);
        let modes: &[&str] = if capabilities.allows_modify(post_only) {
            &[
                "cancel_then_submit",
                "cancel_and_submit",
                "submit_then_cancel",
                "modify",
            ]
        } else {
            &[
                "cancel_then_submit",
                "cancel_and_submit",
                "submit_then_cancel",
            ]
        };
        let duration_ms = at("run.duration_ms").pick(&[5_000, 30_000, 120_000]);
        // Offset within the UTC minute so shorter runs also cross a minute
        // boundary where periodic-snapshot and order-by-order venues snapshot.
        let start_offset_s = at("run.start_offset_s").pick(&[0u64, 15, 30, 45]);
        let price_change_mode = at("strategy.price_change_mode").pick(modes);
        // Up to `count` times in the run, about a third of the time.
        let times = |path: &str, count: u64| -> Vec<u64> {
            let mut rng = at(path);
            if !rng.bool(0.35) {
                return Vec::new();
            }
            let mut times: Vec<u64> = (0..rng.int(1, count))
                .map(|_| rng.int(0, duration_ms))
                .collect();
            times.sort_unstable();
            times
        };
        let instrument = |path: &str| {
            at(path)
                .pick(&[traded_instrument, reference_instrument])
                .to_owned()
        };
        let control = times("control", 6)
            .into_iter()
            .enumerate()
            .map(|(index, at_ms)| ControlCommand {
                at_ms,
                command: control_command(&mut at(&format!("control.{index}"))),
            })
            .collect();
        let venue = VenuePlan {
            latency_ms: at("venue.latency_ms").pick(&[
                (1, 1),
                (20, 20),
                (400, 400),
                (1, 50),
                (20, 2_000),
            ]),
            report_ms: at("venue.report_ms").pick(&[(0, 0), (0, 0), (0, 20), (0, 500)]),
            reject_rate: at("venue.reject_rate").pick(&[0.0, 0.0, 0.01, 0.2]),
            cancel_reject_rate: at("venue.cancel_reject_rate").pick(&[0.0, 0.0, 0.05, 0.2]),
            slow_rate: at("venue.slow_rate").pick(&[0.0, 0.0, 0.002, 0.02]),
            slow_ms: at("venue.slow_ms").pick(&[(500, 3_000), (2_000, 9_500)]),
        };
        let slow_max_ms = if venue.slow_rate > 0.0 {
            venue.slow_ms.1
        } else {
            0
        };
        // Cover an in-flight submit landing and being acknowledged plus the
        // shutdown cancel round trip, and its retry if the venue refuses it
        // (any of which may hit `slow_ms`).
        let round_trips = if venue.cancel_reject_rate > 0.0 { 3 } else { 2 };
        let shutdown_grace_ms =
            5_000.max(round_trips * (venue.latency_ms.1 + venue.report_ms.1 + slow_max_ms) + 1_000);
        Self {
            description: None,
            seed,
            run: RunPlan {
                start_ns: 1_800_000_000_000_000_000 + start_offset_s * 1_000_000_000,
                duration_ms,
                shutdown_grace_ms,
            },
            market: MarketPlan {
                traded_instrument: traded_instrument.to_owned(),
                reference_instrument: reference_instrument.to_owned(),
                start_price: at("market.start_price").pick(&[0.025, 0.031_25, 1.0]),
                volatility_bps: at("market.volatility_bps").pick(&[1.0, 10.0, 50.0]),
                update_interval_ms: at("market.update_interval_ms").pick(&[
                    (1, 10),
                    (10, 200),
                    (100, 1_000),
                ]),
                traded: book("traded"),
                reference: book("reference"),
                jumps: times("market.jumps", 3)
                    .into_iter()
                    .map(|at_ms| Jump {
                        at_ms,
                        bps: at(&format!("market.jumps.{at_ms}"))
                            .pick(&[20.0, -20.0, 100.0, -100.0, 500.0, -500.0]),
                    })
                    .collect(),
            },
            feed: FeedPlan {
                drop_rate: at("feed.drop_rate").pick(&[0.0, 0.0, 0.001, 0.01]),
                garble_rate: at("feed.garble_rate").pick(&[0.0, 0.0, 0.0, 0.001]),
                cross_rate: at("feed.cross_rate").pick(&[0.0, 0.0, 0.001, 0.02]),
                delay_ms: at("feed.delay_ms").pick(&[(0, 0), (0, 0), (0, 5), (0, 200)]),
                lags: times("feed.lags", 1)
                    .into_iter()
                    .map(|at_ms| Lag {
                        instrument: instrument("feed.lags.instrument"),
                        at_ms,
                        duration_ms: at("feed.lags.duration_ms").pick(&[1_000, 10_000, 60_000]),
                        lag_ms: at("feed.lags.lag_ms").pick(&[500, 5_000, 40_000]),
                    })
                    .collect(),
                recorder_restarts: times("feed.recorder_restarts", 1)
                    .into_iter()
                    .map(|at_ms| RecorderRestart {
                        instrument: instrument("feed.recorder_restarts.instrument"),
                        at_ms,
                    })
                    .collect(),
                disconnect_at_ms: at("feed.disconnect")
                    .bool(0.1)
                    .then(|| at("feed.disconnect_at_ms").int(0, duration_ms)),
            },
            venue,
            strategy: StrategyPlan {
                valuation_instrument: instrument("strategy.valuation_instrument"),
                quantity: at("strategy.quantity").pick(&[10.0, 250.0, 5_000.0]),
                baseline_edge_bps: at("strategy.baseline_edge_bps").pick(&[0.0, 2.0, 10.0, 50.0]),
                iterations_widen: at("strategy.iterations_widen").int(1, 4),
                iterations_max: at("strategy.iterations_max").int(4, 10),
                prop_skew_entry: at("strategy.prop_skew_entry").pick(&[0.0, 0.3, 1.0]),
                prop_skew_exit: at("strategy.prop_skew_exit").pick(&[0.0, 0.15, 0.5]),
                prop_maintain: at("strategy.prop_maintain").pick(&[0.0, 0.1, 0.5]),
                price_change_mode: price_change_mode.to_owned(),
                post_only,
            },
            control,
            crashes_at_ms: times("crashes", 2),
            restart: RestartPlan {
                require_submit_after_snapshot: false,
                delay_ms: at("restart.delay_ms").pick(&[5_500, 6_000, 8_000, 20_000]),
                resume_after_ms: at("restart.resume_after_ms").pick(&[
                    None,
                    Some(0),
                    Some(2_000),
                    Some(15_000),
                ]),
            },
        }
    }
}

/// A command an operator might send, some of which the strategy must
/// refuse.
fn control_command(rng: &mut Rng) -> serde_json::Value {
    use serde_json::json;
    let threshold = |rng: &mut Rng| rng.pick(&[0.0, 0.01, 1.0, 100.0, -1.0]);
    match rng.int(0, 9) {
        0 | 1 => json!({"command": "set_mode", "mode": "Stopped"}),
        2 | 3 => json!({"command": "set_mode", "mode": "ReducePosition"}),
        4 | 5 => json!({"command": "set_mode", "mode": "Normal"}),
        6 => json!({"command": "set_mode", "mode": "NormalPaused"}),
        7 => json!({
            "command": "set_drawdown_params",
            "drawdown_reduce": threshold(rng),
            "drawdown_shutdown": threshold(rng),
        }),
        8 => json!({"command": "reset_high_water_mark"}),
        _ => json!({"command": "pause"}),
    }
}
