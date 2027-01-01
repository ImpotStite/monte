use monte_core::fees::{MAX_FEE_BPS, valid_fee_bps};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::SourceExchange;
use monte_execution::FeeBps;
use std::{error::Error, fmt};

const NS_PER_MS: Timestamp = 1_000_000;

/// The default `cancel_ahead_exponent` of [`LevelQueueModel::Power`]: a cancel
/// from the front tenth of a level is a hundredth of the cancels, from the
/// front half a quarter.
pub const DEFAULT_CANCEL_AHEAD_EXPONENT: f64 = 2.0;

/// What a level (L2) venue, which shows only each level's total, is assumed to
/// hold ahead of a simulated resting order: where the order joins, and how an
/// unexplained cancellation splits between ahead of it and behind.
///
/// See `docs/concepts/simulator-fill-model/level-venues.md`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum LevelQueueModel {
    /// Share ahead is `(ahead / level) ^ cancel_ahead_exponent`. Above 1,
    /// cancels come more from the back of the queue; 1 spreads them evenly.
    Power { cancel_ahead_exponent: f64 },
    /// Conservative allocation: cancels come strictly from behind first,
    /// advancing `ahead` only when the remaining displayed quantity drops
    /// below it.
    RiskAverse,
    /// PENDLELOB only: the order joins ahead of the quantity its level shows,
    /// so no cancel can be ahead of it. The other models join behind. Pendle
    /// publishes no rule for makers at one rate.
    PendleFront,
}

impl LevelQueueModel {
    /// Whether the model can be used for `instrument`. Other venues fill one
    /// price in time order, so an order cannot join in front there.
    pub fn supports(self, instrument: &InstrumentId) -> bool {
        self != Self::PendleFront
            || SourceExchange::from_instrument(instrument) == SourceExchange::PendleLob
    }
}

impl Default for LevelQueueModel {
    fn default() -> Self {
        Self::Power {
            cancel_ahead_exponent: DEFAULT_CANCEL_AHEAD_EXPONENT,
        }
    }
}

/// The highest annual taker fee rate Pendle sets on a limit order market, in
/// bps: 5% a year (`LIMIT_MAX_LN_FEE_RATE_ROOT` in `PendleFeeSetter.sol`).
pub const MAX_PENDLE_TAKER_FEE_PER_YEAR_BPS: f64 = 500.0;

/// The clock a simulator matches on. See "Venue Time" in
/// `docs/concepts/execution-and-simulator-semantics.md`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SimulatorClock {
    /// The recorder's receive time, the clock the strategy runs on. Request
    /// latencies run to the market data that shows the request's effect.
    #[default]
    Receive,
    /// The venue's own time where supplied by replay. Request latencies run
    /// from the send to the venue stamping the request. Each response reaches the strategy
    /// a response latency after the venue stamped it. See [`crate::supports_venue_time`].
    Venue,
}

/// The market data a simulator is handed, and how far ahead of the
/// strategy: the key replay groups simulators by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SimulatorTimeline {
    /// Packets on receive time, through `lookahead_ns` past the strategy's
    /// time (`-fill_delta_vs_md_ms`, or 0).
    Receive { lookahead_ns: Timestamp },
    /// Updates on venue time, through the strategy's time: whatever the venue
    /// had done by then, received yet or not.
    Venue,
}

/// A Lighter account tier. Its speed bumps are not added automatically: include
/// them in the [`LatencyModel`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LighterAccountType {
    #[default]
    Premium,
    Standard,
    Plus,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct KrakenFuturesRules {
    pub tick_size: f64,
    pub price_precision: u32,
    pub maker_protection_millis: u64,
}

/// How long each kind of request takes, including any venue speed bump. A
/// modify takes the longer of its submit and a cancel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestLatency {
    /// A post-only submit.
    pub alo_submit_ms: u64,
    /// Any other submit, including an IOC.
    pub non_alo_submit_ms: u64,
    pub cancel_ms: u64,
}

/// How long messages between the strategy and the venue take, and so which
/// clock the simulator matches on. On venue time, a
/// [`LatencyTrace`](crate::LatencyTrace) can replace the constants of any leg.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LatencyModel {
    /// Match on [`SimulatorClock::Receive`]. Each request takes a fixed time to
    /// reach the market data that shows its effect.
    ConstantReceive {
        request: RequestLatency,
        /// From the market data that causes a fill to the strategy receiving
        /// the fill. Negative when fills are reported before market data, which
        /// each request latency must then at least match.
        fill_delta_vs_md_ms: i64,
    },
    /// Match on [`SimulatorClock::Venue`]. Each request takes a fixed time to be
    /// stamped by the venue, and each response `response_ms` to come back.
    ConstantVenue {
        request: RequestLatency,
        response_ms: u64,
    },
}

impl LatencyModel {
    pub fn clock(self) -> SimulatorClock {
        match self {
            Self::ConstantReceive { .. } => SimulatorClock::Receive,
            Self::ConstantVenue { .. } => SimulatorClock::Venue,
        }
    }

    fn request(self) -> RequestLatency {
        match self {
            Self::ConstantReceive { request, .. } | Self::ConstantVenue { request, .. } => request,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OrderBookExchangeSimulatorConfig {
    pub kraken_futures: Option<KrakenFuturesRules>,
    pub latency_model: LatencyModel,
    /// What a level venue is assumed to hold ahead of a simulated resting
    /// order. A model that does not support the instrument is rejected.
    pub level_queue_model: LevelQueueModel,
    /// On a plain level venue, whether a book message showing the other side at
    /// or through a resting order of ours fills it before any trade reaches it.
    /// True by default. False leaves the order waiting for a trade. CLMM pool orders
    /// always fill from the pool's curve when a swap crosses them.
    pub fill_on_book_cross: bool,
    /// The fees each fill pays.
    pub fees: FeeBps,
    /// On `PENDLELOB`, the market's annual taker fee rate. It replaces the
    /// taker side of `fees` with the contract's fee, which falls with the time
    /// left. Setting this on any other venue is rejected.
    pub taker_fee_per_year_bps: Option<f64>,
    /// On `PENDLELOB`, `pt_decimals` from the recorded `market_definition`
    /// segment header (e.g. `6` or `18`). When `None`, the simulator falls back
    /// to inferring 6 vs. 18 decimals from observed quantities. Setting this on
    /// any other venue is rejected.
    pub pendle_lob_pt_decimals: Option<u8>,
    /// On `PENDLELOB`, `precision_decimal` from the recorded
    /// `market_definition`: a displayed level covers `10^-precision_decimal`
    /// percent of implied APY. When `None`, the simulator uses Pendle's finest,
    /// `3`. Setting this on any other venue is rejected.
    pub pendle_lob_precision_decimal: Option<u8>,
    /// Lighter tier. Defaults to Premium.
    /// Setting this on any other venue is rejected.
    pub lighter_account_type: Option<LighterAccountType>,
    /// Independent transaction ordering for Premium maker-only and unrestricted keys.
    pub split_maker_taker: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderBookExchangeSimulatorConfigError {
    kind: ConfigErrorKind,
}

#[derive(Clone, Debug, PartialEq)]
enum ConfigErrorKind {
    NotPremium,
    LatencyBelowLookahead {
        field: &'static str,
        latency_ms: u64,
        required_ms: u64,
        fill_delta_vs_md_ms: i64,
    },
    CancelAheadExponent(f64),
    TakerFeePerYear(f64),
    Fee {
        field: &'static str,
        bps: f64,
    },
}

impl fmt::Display for OrderBookExchangeSimulatorConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ConfigErrorKind::NotPremium => write!(f, "split_maker_taker requires Lighter Premium"),
            ConfigErrorKind::LatencyBelowLookahead {
                field,
                latency_ms,
                required_ms,
                fill_delta_vs_md_ms,
            } => write!(
                f,
                "{field} must be at least {required_ms} when fill_delta_vs_md_ms is \
                 {fill_delta_vs_md_ms}; got {latency_ms}"
            ),
            ConfigErrorKind::CancelAheadExponent(exponent) => write!(
                f,
                "level_queue_model.cancel_ahead_exponent must be positive and finite; got \
                 {exponent}"
            ),
            ConfigErrorKind::TakerFeePerYear(bps) => write!(
                f,
                "taker fee per year must be from 0 to {MAX_PENDLE_TAKER_FEE_PER_YEAR_BPS} bps; \
                 got {bps}"
            ),
            ConfigErrorKind::Fee { field, bps } => write!(
                f,
                "{field} must be finite bps below {MAX_FEE_BPS} in magnitude; got {bps}"
            ),
        }
    }
}

impl Error for OrderBookExchangeSimulatorConfigError {}

impl OrderBookExchangeSimulatorConfig {
    /// Match on receive time, with every submit taking `submit_ms`.
    pub fn new(submit_ms: u64, cancel_ms: u64) -> Self {
        Self::with_latency_model(LatencyModel::ConstantReceive {
            request: RequestLatency {
                alo_submit_ms: submit_ms,
                non_alo_submit_ms: submit_ms,
                cancel_ms,
            },
            fill_delta_vs_md_ms: 0,
        })
    }

    pub fn with_latency_model(latency_model: LatencyModel) -> Self {
        Self {
            latency_model,
            level_queue_model: LevelQueueModel::default(),
            fill_on_book_cross: true,
            fees: FeeBps::ZERO,
            taker_fee_per_year_bps: None,
            pendle_lob_pt_decimals: None,
            pendle_lob_precision_decimal: None,
            split_maker_taker: false,
            lighter_account_type: None,
            kraken_futures: None,
        }
    }

    /// Match on venue time with the same request latencies, and responses
    /// reaching the strategy `response_ms` after the venue stamps them.
    pub fn on_venue_time(mut self, response_ms: u64) -> Self {
        self.latency_model = LatencyModel::ConstantVenue {
            request: self.latency_model.request(),
            response_ms,
        };
        self
    }

    pub fn with_fees(mut self, fees: FeeBps) -> Self {
        self.fees = fees;
        self
    }

    pub fn with_level_queue_model(mut self, model: LevelQueueModel) -> Self {
        self.level_queue_model = model;
        self
    }

    pub fn with_fill_on_book_cross(mut self, fill: bool) -> Self {
        self.fill_on_book_cross = fill;
        self
    }

    /// Set the fill delta of a [`LatencyModel::ConstantReceive`]. Panics on
    /// venue time, which has none.
    pub fn with_fill_delta_vs_md_ms(mut self, delta_ms: i64) -> Self {
        match &mut self.latency_model {
            LatencyModel::ConstantReceive {
                fill_delta_vs_md_ms,
                ..
            } => *fill_delta_vs_md_ms = delta_ms,
            LatencyModel::ConstantVenue { .. } => panic!("venue time has no fill delta"),
        }
        self
    }

    pub fn with_lighter_account_type(mut self, account_type: LighterAccountType) -> Self {
        self.lighter_account_type = Some(account_type);
        self
    }

    pub fn with_pendle_lob_pt_decimals(mut self, pt_decimals: u8) -> Self {
        self.pendle_lob_pt_decimals = Some(pt_decimals);
        self
    }

    pub fn with_pendle_lob_precision_decimal(mut self, precision_decimal: u8) -> Self {
        self.pendle_lob_precision_decimal = Some(precision_decimal);
        self
    }

    pub fn validate(self) -> Result<(), OrderBookExchangeSimulatorConfigError> {
        if self.split_maker_taker
            && !matches!(
                self.lighter_account_type,
                None | Some(LighterAccountType::Premium)
            )
        {
            return Err(OrderBookExchangeSimulatorConfigError {
                kind: ConfigErrorKind::NotPremium,
            });
        }
        if let LevelQueueModel::Power {
            cancel_ahead_exponent: exponent,
        } = self.level_queue_model
            && !(exponent.is_finite() && exponent > 0.0)
        {
            return Err(OrderBookExchangeSimulatorConfigError {
                kind: ConfigErrorKind::CancelAheadExponent(exponent),
            });
        }
        for (field, bps) in [
            ("maker fee", self.fees.maker_bps()),
            ("taker fee", self.fees.taker_bps()),
        ] {
            if !valid_fee_bps(bps) {
                return Err(OrderBookExchangeSimulatorConfigError {
                    kind: ConfigErrorKind::Fee { field, bps },
                });
            }
        }
        if let Some(bps) = self.taker_fee_per_year_bps
            && !(0.0..=MAX_PENDLE_TAKER_FEE_PER_YEAR_BPS).contains(&bps)
        {
            return Err(OrderBookExchangeSimulatorConfigError {
                kind: ConfigErrorKind::TakerFeePerYear(bps),
            });
        }
        let Some(required_ms) = self.negative_fill_delta_ms() else {
            return Ok(());
        };
        let request = self.latency_model.request();
        self.validate_latency("alo_submit_ms", request.alo_submit_ms, required_ms)?;
        self.validate_latency("non_alo_submit_ms", request.non_alo_submit_ms, required_ms)?;
        self.validate_latency("cancel_ms", request.cancel_ms, required_ms)
    }

    pub(crate) fn assert_valid(self) {
        self.validate()
            .expect("invalid order book exchange simulator config");
    }

    pub fn clock(self) -> SimulatorClock {
        self.latency_model.clock()
    }

    pub fn timeline(self) -> SimulatorTimeline {
        match self.clock() {
            SimulatorClock::Receive => SimulatorTimeline::Receive {
                lookahead_ns: self.fill_lookahead_ns(),
            },
            SimulatorClock::Venue => SimulatorTimeline::Venue,
        }
    }

    pub(crate) fn response_latency_ns(self) -> Timestamp {
        match self.latency_model {
            LatencyModel::ConstantReceive { .. } => 0,
            LatencyModel::ConstantVenue { response_ms, .. } => {
                response_ms.saturating_mul(NS_PER_MS)
            }
        }
    }

    pub(crate) fn fill_lookahead_ns(self) -> Timestamp {
        self.negative_fill_delta_ms()
            .unwrap_or(0)
            .saturating_mul(NS_PER_MS)
    }

    pub(crate) fn submit_latency_ns(self, post_only: bool) -> Timestamp {
        let request = self.latency_model.request();
        let ms = if post_only {
            request.alo_submit_ms
        } else {
            request.non_alo_submit_ms
        };
        ms.saturating_mul(NS_PER_MS)
    }

    pub(crate) fn cancel_latency_ns(self) -> Timestamp {
        self.latency_model
            .request()
            .cancel_ms
            .saturating_mul(NS_PER_MS)
    }

    fn fill_delta_vs_md_ms(self) -> i64 {
        match self.latency_model {
            LatencyModel::ConstantReceive {
                fill_delta_vs_md_ms,
                ..
            } => fill_delta_vs_md_ms,
            LatencyModel::ConstantVenue { .. } => 0,
        }
    }

    pub(crate) fn fill_visible_timestamp(self, timestamp: Timestamp) -> Timestamp {
        let delta_ns = self.fill_delta_vs_md_ms().saturating_mul(NS_PER_MS as i64);
        if delta_ns >= 0 {
            timestamp.saturating_add(delta_ns as u64)
        } else {
            timestamp.saturating_sub(delta_ns.unsigned_abs())
        }
    }

    fn validate_latency(
        self,
        field: &'static str,
        latency_ms: u64,
        required_ms: u64,
    ) -> Result<(), OrderBookExchangeSimulatorConfigError> {
        if latency_ms >= required_ms {
            return Ok(());
        }
        Err(OrderBookExchangeSimulatorConfigError {
            kind: ConfigErrorKind::LatencyBelowLookahead {
                field,
                latency_ms,
                required_ms,
                fill_delta_vs_md_ms: self.fill_delta_vs_md_ms(),
            },
        })
    }

    fn negative_fill_delta_ms(self) -> Option<u64> {
        let delta_ms = self.fill_delta_vs_md_ms();
        (delta_ms < 0).then(|| delta_ms.unsigned_abs())
    }
}
