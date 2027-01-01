//! Rewards paid for holding a Pendle token on top of its yield, such as a
//! campaign that hands MON to `YT` holders. The spec gives the rates, since no
//! recording has them, and the summary reports the total apart from `pnl`.
use super::spec::{SimulationSpec, SimulationStrategyCaseSpec};
use anyhow::{Context, Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_market_data::pendle::yields::token_and_maturity;
use monte_post_trade::FillRecord;
use serde::Deserialize;
use std::collections::BTreeMap;

const YEAR_NS: f64 = 365.0 * 86_400.0 * 1e9;

/// A reward rate and when it applies. Without `start_ns` or `end_ns`, it runs
/// from the start or to the end of the simulation.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RewardSpec {
    /// Quote paid per token held for a year, as a fraction: 0.04 is 4%.
    apr: f64,
    #[serde(default)]
    start_ns: Option<Timestamp>,
    #[serde(default)]
    end_ns: Option<Timestamp>,
}

pub(crate) type HolderRewardSpecs = BTreeMap<InstrumentId, Vec<RewardSpec>>;

#[derive(Clone, Copy, Debug, PartialEq)]
struct Reward {
    apr: f64,
    start: Timestamp,
    end: Timestamp,
}

impl Reward {
    /// Quote one token earns when held over `[from, to)`.
    fn per_token(&self, from: Timestamp, to: Timestamp) -> f64 {
        let held = to.min(self.end).saturating_sub(from.max(self.start));
        self.apr * held as f64 / YEAR_NS
    }
}

/// One instrument's rewards, and what the position has earned up to `since`.
#[derive(Clone, Debug, PartialEq)]
struct Holding {
    rewards: Vec<Reward>,
    /// Tokens held when flat, whose own rewards are not counted.
    target: f64,
    position: f64,
    since: Timestamp,
    earned: f64,
}

impl Holding {
    fn accrue(&mut self, to: Timestamp) {
        // A short holds no token, so it earns nothing. Selling out of the
        // target quantity gives up what those tokens would have earned.
        let extra = (self.target + self.position).max(0.0) - self.target;
        if extra != 0.0 {
            let per_token: f64 = (self.rewards.iter())
                .map(|reward| reward.per_token(self.since, to))
                .sum();
            self.earned += extra * per_token;
        }
        self.since = self.since.max(to);
    }
}

/// What one case earns on the instruments the spec lists rewards for.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct HolderRewards {
    holdings: BTreeMap<InstrumentId, Holding>,
    end: Timestamp,
}

impl HolderRewards {
    /// `None` when the spec lists no rewards.
    pub(crate) fn new(
        spec: &SimulationSpec,
        case: &SimulationStrategyCaseSpec,
    ) -> Result<Option<Self>> {
        Self::build(
            &spec.holder_rewards,
            &case.target_base_quantities,
            &case.starting_positions,
            spec.start_ns,
            spec.end_ns,
        )
    }

    fn build(
        specs: &HolderRewardSpecs,
        target_base_quantities: &BTreeMap<InstrumentId, f64>,
        starting_positions: &BTreeMap<InstrumentId, f64>,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Option<Self>> {
        let holdings = specs
            .iter()
            .map(|(id, rewards)| {
                let holding = Holding {
                    rewards: resolve(id, rewards, start, end)?,
                    target: target_base_quantities.get(id).copied().unwrap_or(0.0),
                    position: starting_positions.get(id).copied().unwrap_or(0.0),
                    since: start,
                    earned: 0.0,
                };
                Ok((id.clone(), holding))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        Ok((!holdings.is_empty()).then_some(Self { holdings, end }))
    }

    pub(crate) fn record_fill(&mut self, fill: &FillRecord) {
        self.set_position(
            &fill.instrument,
            fill.timestamp,
            fill.position_instr_after_fill,
        );
    }

    fn set_position(&mut self, id: &InstrumentId, at: Timestamp, position: f64) {
        if let Some(holding) = self.holdings.get_mut(id) {
            holding.accrue(at);
            holding.position = position;
        }
    }

    /// The total in quote, holding the last positions to the end of the run.
    pub(crate) fn total_quote(&self) -> f64 {
        (self.holdings.values().cloned())
            .map(|mut holding| {
                holding.accrue(self.end);
                holding.earned
            })
            .sum()
    }
}

/// `rewards` limited to `[start, end)` and to before the token matures.
fn resolve(
    id: &InstrumentId,
    rewards: &[RewardSpec],
    start: Timestamp,
    end: Timestamp,
) -> Result<Vec<Reward>> {
    let (_, maturity) = token_and_maturity(id)
        .with_context(|| format!("holder_rewards.{id} is not a Pendle PT or YT"))?;
    rewards
        .iter()
        .map(
            |&RewardSpec {
                 apr,
                 start_ns,
                 end_ns,
             }| {
                ensure!(
                    (0.0..=1.0).contains(&apr),
                    "holder_rewards.{id}: apr must be a fraction of the token's face value, \
                 from 0 to 1 (0.04 is 4%), not {apr}"
                );
                if let (Some(from), Some(to)) = (start_ns, end_ns) {
                    ensure!(
                        from < to,
                        "holder_rewards.{id}: start_ns must be less than end_ns"
                    );
                }
                Ok(Reward {
                    apr,
                    start: start_ns.unwrap_or(start).max(start),
                    end: end_ns.unwrap_or(end).min(end).min(maturity),
                })
            },
        )
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const YT: &str = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    const DAY: Timestamp = 86_400_000_000_000;
    const MATURITY: Timestamp = 1_799_884_800_000_000_000;
    const START: Timestamp = MATURITY - 30 * DAY;

    fn build(
        id: &str,
        rewards: serde_json::Value,
        position: f64,
        end: Timestamp,
    ) -> Result<HolderRewards> {
        build_above(0.0, id, rewards, position, end)
    }

    /// [`build`], with `target` tokens held when flat.
    fn build_above(
        target: f64,
        id: &str,
        rewards: serde_json::Value,
        position: f64,
        end: Timestamp,
    ) -> Result<HolderRewards> {
        let specs = serde_json::from_value(json!({ id: rewards }))?;
        let targets = BTreeMap::from([(id.into(), target)]);
        let positions = BTreeMap::from([(id.into(), position)]);
        Ok(HolderRewards::build(&specs, &targets, &positions, START, end)?.unwrap())
    }

    fn assert_close(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-9, "{actual} != {expected}");
    }

    #[test]
    fn each_position_earns_for_as_long_as_it_is_held() {
        let mut rewards = build(YT, json!([{"apr": 0.0365}]), 1000.0, START + 10 * DAY).unwrap();
        let yt = YT.into();
        // 1,000 tokens at 3.65% a year earn 0.1 a day.
        rewards.set_position(&yt, START + 2 * DAY, 3000.0);
        rewards.set_position(&yt, START + 3 * DAY, -500.0);
        rewards.set_position(&yt, START + 6 * DAY, 2000.0);
        rewards.set_position(&"KURU2.MONUSDC".into(), START + 7 * DAY, 9e9);
        assert_close(rewards.total_quote(), 0.2 + 0.3 + 0.0 + 0.8);
    }

    #[test]
    fn rewards_count_from_the_target_quantity() {
        let yt = YT.into();
        let rate = json!([{"apr": 0.0365}]);
        let mut rewards = build_above(1000.0, YT, rate, 0.0, START + 10 * DAY).unwrap();
        // 1,000 tokens earn 0.1 a day: flat changes nothing, a short gives up
        // what it sold, and past the target there is nothing left to give up.
        rewards.set_position(&yt, START + 2 * DAY, -400.0);
        rewards.set_position(&yt, START + 3 * DAY, -1500.0);
        rewards.set_position(&yt, START + 5 * DAY, 500.0);
        assert_close(rewards.total_quote(), 0.0 - 0.04 - 0.2 + 0.25);
    }

    #[test]
    fn campaigns_add_up_and_stop_at_their_dates_and_at_maturity() {
        let campaigns = json!([
            {"apr": 0.0365},
            {"apr": 0.073, "start_ns": START - 5 * DAY, "end_ns": START + 4 * DAY},
            {"apr": 0.0365, "start_ns": START + 28 * DAY},
            {"apr": 1.0, "start_ns": START - 9 * DAY, "end_ns": START - 5 * DAY},
        ]);
        let after_maturity = build(YT, campaigns, 1000.0, MATURITY + 5 * DAY).unwrap();
        assert_close(after_maturity.total_quote(), 3.0 + 0.8 + 0.2);
    }

    #[test]
    fn bad_rewards_are_refused() {
        let error = |id, rewards| build(id, rewards, 0.0, MATURITY).unwrap_err().to_string();
        for apr in [-0.01, 4.0] {
            assert!(error(YT, json!([{ "apr": apr }])).contains("from 0 to 1"));
        }
        let backwards = json!([{"apr": 0.1, "start_ns": START + DAY, "end_ns": START}]);
        assert!(error(YT, backwards).contains("start_ns must be less"));
        assert!(error("KURU2.MONUSDC", json!([{"apr": 0.1}])).contains("not a Pendle"));
        assert!(error(YT, json!([{"apr": 0.1, "end": 3}])).contains("unknown field"));
    }

    #[test]
    fn no_rewards_means_no_total() {
        let flat = BTreeMap::new();
        let none = HolderRewards::build(&BTreeMap::new(), &flat, &flat, START, MATURITY);
        assert!(none.unwrap().is_none());
    }
}
