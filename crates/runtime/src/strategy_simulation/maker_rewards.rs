//! What Pendle would pay the simulated `PENDLELOB` orders for resting near the
//! market rate.
//!
//! Each side of a market splits an amount per day between its makers, by the
//! `PT` value of their orders in range. Our orders count in that total, so
//! adding size lowers what each unit earns. A maker gets at most [`MAX_APR`] of
//! the capital its orders commit on that side. These are the terms of Pendle's
//! own accrual, see the `PENDLELOB` venue docs.
//!
//! The spec gives the amounts. The ranges follow the market's implied APY, from
//! the archived `PENDLE` pool, and the other makers' orders are the recorded
//! book.

use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_market_data::pendle::rates::implied_apys;
use monte_market_data::pendle::yields::token_and_maturity;
use monte_simulator::{
    MultiInstrumentOrderBookExchangeSimulator, QualifyingOrders, RewardRanges, RewardSample,
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::Arc;

/// Most a side pays a maker in a year, as a share of the capital committed.
const MAX_APR: f64 = 1.0;
const DAY_SECONDS: f64 = 86_400.0;
/// Pendle's ranges are never narrower than this, in APY either way.
const MIN_RANGE: f64 = 0.002;
/// How often our orders are checked.
const SAMPLE_NS: Timestamp = 60_000_000_000;

/// A spec's `maker_rewards` entry for one market.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MakerRewardsSpec {
    /// What Pendle pays all makers who sell `PT` or buy `YT` in a day, in quote.
    #[serde(default)]
    long_per_day: f64,
    /// The same for makers who buy `PT` or sell `YT`.
    #[serde(default)]
    short_per_day: f64,
    /// How far from the market's implied APY an order qualifies, as a fraction
    /// of that APY.
    #[serde(default = "default_long_range")]
    long_range: f64,
    #[serde(default = "default_short_range")]
    short_range: f64,
}

fn default_long_range() -> f64 {
    0.035
}

fn default_short_range() -> f64 {
    0.07
}

impl MakerRewardsSpec {
    fn validate(&self) -> Result<()> {
        for (name, amount) in [
            ("long_per_day", self.long_per_day),
            ("short_per_day", self.short_per_day),
        ] {
            ensure!(
                amount.is_finite() && amount >= 0.0,
                "{name} must be a finite amount of at least 0, not {amount}"
            );
        }
        for (name, range) in [
            ("long_range", self.long_range),
            ("short_range", self.short_range),
        ] {
            ensure!(
                range > 0.0 && range < 1.0,
                "{name} must be between 0 and 1, not {range}"
            );
        }
        Ok(())
    }
}

/// The rewards of every market the spec lists.
#[derive(Clone, Debug)]
pub(crate) struct MakerRewards(Vec<Market>);

#[derive(Clone, Debug)]
struct Market {
    spec: MakerRewardsSpec,
    /// The simulated instruments: `PT`, `YT` or both. Pendle pays them together.
    instruments: Vec<InstrumentId>,
    /// When our orders are checked, and what qualifies then.
    ranges: Arc<[RewardRanges]>,
    end: Timestamp,
}

impl MakerRewards {
    pub(super) fn load(
        root: &Path,
        specs: &BTreeMap<InstrumentId, MakerRewardsSpec>,
        simulated: &BTreeSet<&InstrumentId>,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Self> {
        let mut markets: BTreeMap<String, Market> = BTreeMap::new();
        for (id, spec) in specs {
            let context = || format!("maker_rewards for {id}");
            spec.validate().with_context(context)?;
            let maturity = token_and_maturity(id)
                .filter(|_| id.as_str().starts_with("PENDLELOB.") && simulated.contains(&id))
                .with_context(|| {
                    format!(
                        "maker_rewards names {id}, which is not a simulated PENDLELOB instrument"
                    )
                })?
                .1;
            let end = end.min(maturity);
            let apys = implied_apys(root, id, start, end).with_context(context)?;
            let market = Market {
                spec: *spec,
                instruments: simulated
                    .iter()
                    .filter(|other| market_of(other) == market_of(id))
                    .map(|&other| other.clone())
                    .collect(),
                ranges: sample_ranges(spec, &apys, start, end),
                end,
            };
            if markets.insert(market_of(id), market).is_some() {
                bail!(
                    "maker_rewards lists the PT and the YT of {id}'s market. Pendle pays them together: keep one"
                );
            }
        }
        Ok(Self(markets.into_values().collect()))
    }

    /// Have `simulator` sample the orders in range.
    pub(super) fn meter(
        &self,
        mut simulator: MultiInstrumentOrderBookExchangeSimulator,
    ) -> Result<MultiInstrumentOrderBookExchangeSimulator> {
        for market in &self.0 {
            for id in &market.instruments {
                simulator = simulator
                    .with_reward_ranges(id, Arc::clone(&market.ranges))
                    .map_err(|error| anyhow!("{error:?}"))?;
            }
        }
        Ok(simulator)
    }

    /// The rewards the orders of `simulator` earned, in quote.
    pub(super) fn quote(&self, simulator: &MultiInstrumentOrderBookExchangeSimulator) -> f64 {
        let samples = |id| simulator.reward_samples(id);
        self.0
            .iter()
            .map(|market| {
                let samples: Vec<_> = market.instruments.iter().map(samples).collect();
                market.quote(&samples)
            })
            .sum()
    }
}

/// The same for the `PT` and the `YT` of one market.
fn market_of(id: &InstrumentId) -> String {
    id.as_str().replacen(".YT_", ".PT_", 1)
}

/// The ranges at each check in `[start, end)`, around the last of `apys`
/// (oldest first, the first one at or before `start`).
fn sample_ranges(
    spec: &MakerRewardsSpec,
    apys: &[(Timestamp, f64)],
    start: Timestamp,
    end: Timestamp,
) -> Arc<[RewardRanges]> {
    let around = |apy: f64, range: f64| -> RangeInclusive<f64> {
        let width = (apy * range).max(MIN_RANGE);
        apy - width..=apy + width
    };
    let mut last = 0;
    (start..end)
        .step_by(SAMPLE_NS as usize)
        .map(|at| {
            while apys.get(last + 1).is_some_and(|next| next.0 <= at) {
                last += 1;
            }
            let apy = apys[last].1;
            RewardRanges {
                at,
                long: around(apy, spec.long_range),
                short: around(apy, spec.short_range),
            }
        })
        .collect()
}

impl Market {
    /// What the samples of each of `instruments` earned. Each holds until the
    /// next one.
    fn quote(&self, samples: &[&[RewardSample]]) -> f64 {
        let next = self.ranges.iter().skip(1).map(|range| range.at);
        let mut total = 0.0;
        for (i, (range, next)) in self.ranges.iter().zip(next.chain([self.end])).enumerate() {
            let samples = samples.iter().filter_map(|samples| samples.get(i));
            let long = combine(samples.clone().map(|sample| sample.long));
            let short = combine(samples.map(|sample| sample.short));
            let days = (next - range.at) as f64 / 1e9 / DAY_SECONDS;
            total += days
                * (paid_per_day(self.spec.long_per_day, long)
                    + paid_per_day(self.spec.short_per_day, short));
        }
        total
    }
}

/// One side of a market, from its `PT` and `YT` simulators. Our orders are in
/// one or the other, while both show the same book.
fn combine(sides: impl Iterator<Item = QualifyingOrders>) -> QualifyingOrders {
    sides.fold(QualifyingOrders::default(), |sum, side| QualifyingOrders {
        notional: sum.notional + side.notional,
        capital: sum.capital + side.capital,
        others: sum.others.max(side.others),
    })
}

/// What one side that pays `per_day` to all its makers pays us.
fn paid_per_day(per_day: f64, side: QualifyingOrders) -> f64 {
    if side.notional <= 0.0 {
        return 0.0;
    }
    let share = side.notional / (side.notional + side.others);
    (per_day * share).min(side.capital * MAX_APR / 365.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPEC: MakerRewardsSpec = MakerRewardsSpec {
        long_per_day: 10.0,
        short_per_day: 5.0,
        long_range: 0.035,
        short_range: 0.07,
    };

    fn side(notional: f64, capital: f64, others: f64) -> QualifyingOrders {
        QualifyingOrders {
            notional,
            capital,
            others,
        }
    }

    #[test]
    fn our_own_size_lowers_the_rate_as_in_pendles_estimate() {
        // Pendle's answers, in PENDLE an hour, for buying YT on a live market on
        // 2026-12-27. It worked from a rate a few minutes newer than ours.
        let per_day = 8.229481377098888e-5 * DAY_SECONDS;
        let others = 3_399_755.312783;
        for (size, pendle) in [
            (1_000.0, 8.660094e-5),
            (100_000.0, 0.008415912),
            (3_000_000.0, 0.138270540),
        ] {
            let ours = paid_per_day(per_day, side(size * 0.9966913814572179, 1e9, others)) / 24.0;
            assert!((ours / pendle - 1.0).abs() < 0.005, "{ours}, not {pendle}");
        }
    }

    #[test]
    fn a_side_pays_at_most_its_whole_amount_and_the_capital_in_a_year() {
        assert_eq!(paid_per_day(7.0, side(10.0, 1e9, 0.0)), 7.0);
        assert_eq!(paid_per_day(7.0, side(0.0, 0.0, 0.0)), 0.0);
        let yearly = paid_per_day(7.0, side(10.0, 0.5, 0.0)) * 365.0;
        assert!((yearly - 0.5).abs() < 1e-12, "{yearly}");
    }

    #[test]
    fn ranges_follow_the_rate_and_never_get_too_narrow() {
        let minute = SAMPLE_NS;
        let apys = [(5, 0.10), (minute + 5, 0.03)];
        let ranges = sample_ranges(&SPEC, &apys, 10, 3 * minute);
        assert_eq!(ranges.len(), 3);
        let widths: Vec<_> = ranges
            .iter()
            .map(|r| {
                (
                    r.at,
                    r.long.end() - r.long.start(),
                    r.short.end() - r.short.start(),
                )
            })
            .collect();
        for ((at, long, short), expected) in widths.into_iter().zip([
            (10, 0.007, 0.014),
            (minute + 10, 0.004, 0.0042),
            (2 * minute + 10, 0.004, 0.0042),
        ]) {
            assert_eq!(at, expected.0);
            assert!((long - expected.1).abs() < 1e-12, "{long}");
            assert!((short - expected.2).abs() < 1e-12, "{short}");
        }
    }

    #[test]
    fn pt_and_yt_orders_of_a_market_are_paid_together() {
        let ranges = sample_ranges(&SPEC, &[(0, 0.05)], 0, 90_000_000_000);
        let market = Market {
            spec: SPEC,
            instruments: Vec::new(),
            ranges,
            end: 90_000_000_000,
        };
        let sample = |long| RewardSample {
            long,
            short: QualifyingOrders::default(),
        };
        // 200 of ours beside 600 of others earn a quarter, for 90 seconds. The
        // others are in both books and count once.
        let pt = [sample(side(100.0, 1e6, 600.0)); 2];
        let yt = [sample(side(100.0, 1.0, 600.0)); 2];
        let paid = market.quote(&[&pt, &yt]);
        assert!(
            (paid - 10.0 / 4.0 * 90.0 / DAY_SECONDS).abs() < 1e-12,
            "{paid}"
        );
        // A strategy that stopped early earns nothing after.
        let stopped = market.quote(&[&pt[..1], &yt[..1]]);
        assert!(
            (stopped - 10.0 / 4.0 * 60.0 / DAY_SECONDS).abs() < 1e-12,
            "{stopped}"
        );
    }

    #[test]
    fn bad_entries_are_refused() {
        let pt: InstrumentId = "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C".into();
        let amm: InstrumentId = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C".into();
        let error = |id: &InstrumentId, spec, simulated: &InstrumentId| {
            let specs = BTreeMap::from([(id.clone(), spec)]);
            let loaded = MakerRewards::load(
                Path::new("none"),
                &specs,
                &BTreeSet::from([simulated]),
                0,
                1,
            );
            format!("{:#}", loaded.unwrap_err())
        };
        assert!(error(&pt, SPEC, &amm).contains("not a simulated PENDLELOB"));
        assert!(error(&amm, SPEC, &amm).contains("not a simulated PENDLELOB"));
        assert!(error(&pt, SPEC, &pt).contains("no complete implied APY history"));
        for (spec, name) in [
            (
                MakerRewardsSpec {
                    long_per_day: -1.0,
                    ..SPEC
                },
                "long_per_day",
            ),
            (
                MakerRewardsSpec {
                    short_per_day: f64::NAN,
                    ..SPEC
                },
                "short_per_day",
            ),
            (
                MakerRewardsSpec {
                    long_range: 0.0,
                    ..SPEC
                },
                "long_range",
            ),
            (
                MakerRewardsSpec {
                    short_range: 1.0,
                    ..SPEC
                },
                "short_range",
            ),
        ] {
            assert!(error(&pt, spec, &pt).contains(name), "{name}");
        }
    }
}
