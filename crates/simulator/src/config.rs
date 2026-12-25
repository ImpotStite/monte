use monte_core::Timestamp;
use monte_core::fees::{MAX_FEE_BPS, valid_fee_bps};
use monte_execution::FeeBps;
use std::{error::Error, fmt};

const NS_PER_MS: Timestamp = 1_000_000;

/// The default `level_cancel_ahead_exponent`: a cancel from the front tenth
/// of a level is a hundredth of the cancels, from the front half a quarter.
pub const DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT: f64 = 2.0;

/// How a level (L2) venue splits an unexplained cancellation between real
/// quantity ahead of and behind a simulated resting order.
///
/// See `docs/concepts/simulator-fill-model/level-venues.md`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LevelQueueModel {
    /// Share ahead is `(ahead / level) ^ level_cancel_ahead_exponent`.
    /// Default exponent `2` puts cancels disproportionately toward the back of
    /// the queue; `1` spreads them evenly.
    #[default]
    Power,
    /// Conservative allocation: cancels come strictly from behind first,
    /// advancing `ahead` only when the remaining displayed quantity drops
    /// below it. Does not use `level_cancel_ahead_exponent`.
    RiskAverse,
}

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
    /// `response_latency_ms` after the venue stamped it. See [`crate::supports_venue_time`].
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

/// A Lighter account tier, which sets Lighter's matching-engine speed bumps
/// (added automatically only for shared submit latency).
///
/// - `Premium` (default): `0 ms` post-only and cancel; `+140 ms` non-post-only
///   or IOC.
/// - `Standard` and `Plus`: `0 ms` post-only; `+300 ms` cancel and
///   non-post-only or IOC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LighterAccountType {
    #[default]
    Premium,
    Standard,
    Plus,
}

impl LighterAccountType {
    pub const fn taker_speed_bump_ms(self) -> u64 {
        match self {
            Self::Premium => 140,
            Self::Standard | Self::Plus => 300,
        }
    }

    pub const fn cancel_speed_bump_ms(self) -> u64 {
        match self {
            Self::Premium => 0,
            Self::Standard | Self::Plus => 300,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct KrakenFuturesRules {
    pub tick_size: f64,
    pub price_precision: u32,
    pub maker_protection_millis: u64,
}

/// Request timing is either a shared base or a complete pair of totals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubmitLatency {
    Shared(u64),
    Explicit { alo_ms: u64, non_alo_ms: u64 },
}

impl SubmitLatency {
    pub fn from_fields(
        shared: Option<u64>,
        alo: Option<u64>,
        non_alo: Option<u64>,
    ) -> Result<Self, &'static str> {
        match (shared, alo, non_alo) {
            (Some(ms), None, None) => Ok(Self::Shared(ms)),
            (None, Some(alo_ms), Some(non_alo_ms)) => Ok(Self::Explicit { alo_ms, non_alo_ms }),
            _ => Err(
                "set either submit_latency_ms alone or both alo_submit_latency_ms and non_alo_submit_latency_ms, without mixing the two forms",
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OrderBookExchangeSimulatorConfig {
    pub kraken_futures: Option<KrakenFuturesRules>,
    pub submit_latency: SubmitLatency,
    pub cancel_latency_ms: u64,
    pub fill_delta_vs_md_ms: i64,
    /// How a level venue splits unexplained cancellations between ahead and
    /// behind a simulated resting order. Defaults to [`LevelQueueModel::Power`].
    pub level_queue_model: LevelQueueModel,
    /// On a level venue, the exponent `k` used by [`LevelQueueModel::Power`]
    /// (`(ahead / level) ^ k`). 1 spreads cancels evenly through the queue;
    /// above 1 puts them toward the back.
    /// See `docs/concepts/simulator-fill-model/level-venues.md`.
    pub level_cancel_ahead_exponent: f64,
    /// The fees each fill pays.
    pub fees: FeeBps,
    pub clock: SimulatorClock,
    /// On venue time, from the venue stamping a response to the strategy
    /// receiving it. Must be 0 on receive time.
    pub response_latency_ms: u64,
    /// Lighter tier for fees and automatic speed bumps. Defaults to Premium.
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
    LevelCancelAheadExponent(f64),
    ExponentOnRiskAverseModel(f64),
    FillDeltaOnVenueClock(i64),
    ResponseLatencyOnReceiveClock(u64),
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
            ConfigErrorKind::LevelCancelAheadExponent(exponent) => write!(
                f,
                "level_cancel_ahead_exponent must be positive and finite; got {exponent}"
            ),
            ConfigErrorKind::ExponentOnRiskAverseModel(exponent) => write!(
                f,
                "level_cancel_ahead_exponent cannot be customized when level_queue_model is \
                 RiskAverse; got {exponent}"
            ),
            ConfigErrorKind::FillDeltaOnVenueClock(delta) => write!(
                f,
                "fill_delta_vs_md_ms must be 0 on venue time, where response_latency_ms \
                 times every response; got {delta}"
            ),
            ConfigErrorKind::ResponseLatencyOnReceiveClock(latency) => write!(
                f,
                "response_latency_ms is only for venue time; got {latency} on receive time"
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
    pub fn new(submit_latency_ms: u64, cancel_latency_ms: u64) -> Self {
        Self::with_latencies(SubmitLatency::Shared(submit_latency_ms), cancel_latency_ms)
    }

    pub fn with_latencies(submit_latency: SubmitLatency, cancel_latency_ms: u64) -> Self {
        Self {
            submit_latency,
            cancel_latency_ms,
            fill_delta_vs_md_ms: 0,
            level_queue_model: LevelQueueModel::Power,
            level_cancel_ahead_exponent: DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT,
            fees: FeeBps::ZERO,
            clock: SimulatorClock::Receive,
            response_latency_ms: 0,
            split_maker_taker: false,
            lighter_account_type: None,
            kraken_futures: None,
        }
    }

    /// Match on venue time, with responses reaching the strategy
    /// `response_latency_ms` after the venue stamps them.
    pub fn on_venue_time(mut self, response_latency_ms: u64) -> Self {
        self.clock = SimulatorClock::Venue;
        self.response_latency_ms = response_latency_ms;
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

    pub fn with_level_cancel_ahead_exponent(mut self, exponent: f64) -> Self {
        self.level_cancel_ahead_exponent = exponent;
        self
    }

    pub fn with_fill_delta_vs_md_ms(mut self, fill_delta_vs_md_ms: i64) -> Self {
        self.fill_delta_vs_md_ms = fill_delta_vs_md_ms;
        self
    }

    pub fn with_lighter_account_type(mut self, account_type: LighterAccountType) -> Self {
        self.lighter_account_type = Some(account_type);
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
        let exponent = self.level_cancel_ahead_exponent;
        if !(exponent.is_finite() && exponent > 0.0) {
            return Err(OrderBookExchangeSimulatorConfigError {
                kind: ConfigErrorKind::LevelCancelAheadExponent(exponent),
            });
        }
        if self.level_queue_model == LevelQueueModel::RiskAverse
            && exponent != DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT
        {
            return Err(OrderBookExchangeSimulatorConfigError {
                kind: ConfigErrorKind::ExponentOnRiskAverseModel(exponent),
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
        match self.clock {
            SimulatorClock::Venue if self.fill_delta_vs_md_ms != 0 => {
                return Err(OrderBookExchangeSimulatorConfigError {
                    kind: ConfigErrorKind::FillDeltaOnVenueClock(self.fill_delta_vs_md_ms),
                });
            }
            SimulatorClock::Receive if self.response_latency_ms != 0 => {
                return Err(OrderBookExchangeSimulatorConfigError {
                    kind: ConfigErrorKind::ResponseLatencyOnReceiveClock(self.response_latency_ms),
                });
            }
            _ => {}
        }
        let Some(required_ms) = self.negative_fill_delta_ms() else {
            return Ok(());
        };
        match self.submit_latency {
            SubmitLatency::Shared(ms) => {
                self.validate_latency("submit_latency_ms", ms, required_ms)?
            }
            SubmitLatency::Explicit { alo_ms, non_alo_ms } => {
                self.validate_latency("alo_submit_latency_ms", alo_ms, required_ms)?;
                self.validate_latency("non_alo_submit_latency_ms", non_alo_ms, required_ms)?;
            }
        }
        self.validate_latency("cancel_latency_ms", self.cancel_latency_ms, required_ms)?;
        Ok(())
    }

    pub(crate) fn assert_valid(self) {
        self.validate()
            .expect("invalid order book exchange simulator config");
    }

    pub fn timeline(self) -> SimulatorTimeline {
        match self.clock {
            SimulatorClock::Receive => SimulatorTimeline::Receive {
                lookahead_ns: self.fill_lookahead_ns(),
            },
            SimulatorClock::Venue => SimulatorTimeline::Venue,
        }
    }

    pub(crate) fn response_latency_ns(self) -> Timestamp {
        self.response_latency_ms.saturating_mul(NS_PER_MS)
    }

    pub(crate) fn fill_lookahead_ns(self) -> Timestamp {
        self.negative_fill_delta_ms()
            .unwrap_or(0)
            .saturating_mul(NS_PER_MS)
    }

    pub(crate) fn submit_latency_ns(
        self,
        post_only: bool,
        tier: Option<LighterAccountType>,
    ) -> Timestamp {
        let ms = match self.submit_latency {
            SubmitLatency::Shared(ms) if post_only => ms,
            SubmitLatency::Shared(ms) => {
                ms.saturating_add(tier.map_or(0, LighterAccountType::taker_speed_bump_ms))
            }
            SubmitLatency::Explicit { alo_ms, non_alo_ms } => {
                if post_only {
                    alo_ms
                } else {
                    non_alo_ms
                }
            }
        };
        ms.saturating_mul(NS_PER_MS)
    }

    pub(crate) fn cancel_latency_ns(self, tier: Option<LighterAccountType>) -> Timestamp {
        let bump = tier
            .filter(|_| matches!(self.submit_latency, SubmitLatency::Shared(_)))
            .map_or(0, LighterAccountType::cancel_speed_bump_ms);
        self.cancel_latency_ms
            .saturating_add(bump)
            .saturating_mul(NS_PER_MS)
    }

    pub(crate) fn modify_latency_ns(
        self,
        post_only: bool,
        tier: Option<LighterAccountType>,
    ) -> Timestamp {
        self.submit_latency_ns(post_only, tier)
            .max(self.cancel_latency_ns(tier))
    }

    pub(crate) fn fill_visible_timestamp(self, timestamp: Timestamp) -> Timestamp {
        let delta_ns = self.fill_delta_vs_md_ms.saturating_mul(NS_PER_MS as i64);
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
                fill_delta_vs_md_ms: self.fill_delta_vs_md_ms,
            },
        })
    }

    fn negative_fill_delta_ms(self) -> Option<u64> {
        (self.fill_delta_vs_md_ms < 0).then(|| self.fill_delta_vs_md_ms.unsigned_abs())
    }
}
