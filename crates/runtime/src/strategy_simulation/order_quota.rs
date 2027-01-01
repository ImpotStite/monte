//! What a venue charges for orders beyond the quota that trading earns, as
//! Lighter Premium and Hyperliquid do. The spec gives each venue's rates, and
//! the summary reports the cost apart from `pnl`. It never refuses an order.
use super::spec::{AccountTypeSpec, SimulatorSpec};
use anyhow::{Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_simulator::{
    MultiInstrumentOrderBookExchangeSimulator, VenueActivity, VenueActivityKind,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// One venue's rates. All of its instruments share one quota.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrderQuotaSpec {
    /// Quota earned per unit of quote traded, maker or taker.
    earned_per_quote: f64,
    /// Replaces `earned_per_quote` for the instruments it lists.
    #[serde(default)]
    earned_per_quote_by_instrument: BTreeMap<InstrumentId, f64>,
    /// What one more unit of quota costs, in quote.
    price_quote: f64,
    /// The quota held at the start of the run.
    #[serde(default)]
    starting: f64,
    /// One order in every this many seconds needs no quota.
    #[serde(default)]
    free_every_s: Option<f64>,
    /// Whether a cancel uses quota as a new order or a modify does.
    #[serde(default)]
    count_cancels: bool,
}

impl OrderQuotaSpec {
    fn earned_per_quote(&self, instrument: &InstrumentId) -> f64 {
        (self.earned_per_quote_by_instrument.get(instrument))
            .map_or(self.earned_per_quote, |&rate| rate)
    }
}

pub(crate) type OrderQuotaSpecs = BTreeMap<String, OrderQuotaSpec>;

/// Check every entry's rates, and that its venue and instruments are simulated.
pub(crate) fn check_order_quota(
    specs: &OrderQuotaSpecs,
    simulated: &BTreeSet<&InstrumentId>,
) -> Result<()> {
    for (venue, spec) in specs {
        ensure!(
            simulated.iter().any(|id| venue_of(id) == venue),
            "order_quota.{venue}: no instrument of this venue is simulated"
        );
        for (name, value) in [
            ("earned_per_quote", spec.earned_per_quote),
            ("price_quote", spec.price_quote),
            ("starting", spec.starting),
        ] {
            ensure!(
                value.is_finite() && value >= 0.0,
                "order_quota.{venue}.{name} must be finite and not negative, not {value}"
            );
        }
        for (instrument, rate) in &spec.earned_per_quote_by_instrument {
            let field = format!("order_quota.{venue}.earned_per_quote_by_instrument.{instrument}");
            ensure!(
                venue_of(instrument) == venue && simulated.contains(instrument),
                "{field} is not a simulated instrument of {venue}"
            );
            ensure!(
                rate.is_finite() && *rate >= 0.0,
                "{field} must be finite and not negative, not {rate}"
            );
        }
        if let Some(seconds) = spec.free_every_s {
            ensure!(
                seconds.is_finite() && seconds > 0.0,
                "order_quota.{venue}.free_every_s must be positive and finite, not {seconds}"
            );
        }
    }
    Ok(())
}

fn venue_of(instrument: &InstrumentId) -> &str {
    let id = instrument.as_str();
    id.split_once('.').map_or(id, |(venue, _)| venue)
}

/// One venue's quota in a summary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct OrderQuotaSummary {
    /// Requests that used quota.
    pub(crate) used: u64,
    /// Requests that needed none, one every `free_every_s`.
    pub(crate) free: u64,
    /// Quota earned by trading.
    pub(crate) earned: f64,
    /// Quota bought because none was left when a request needed it.
    pub(crate) bought: f64,
    pub(crate) cost_quote: f64,
}

struct VenueQuota<'a> {
    spec: &'a OrderQuotaSpec,
    left: f64,
    last_free: Option<Timestamp>,
    totals: OrderQuotaSummary,
}

impl VenueQuota<'_> {
    fn request(&mut self, at: Timestamp) {
        if let Some(seconds) = self.spec.free_every_s {
            let wait = (seconds * 1e9) as Timestamp;
            if (self.last_free).is_none_or(|last| at.saturating_sub(last) >= wait) {
                self.last_free = Some(at);
                self.totals.free += 1;
                return;
            }
        }
        self.totals.used += 1;
        // Quota earned later cannot pay for a request that arrives now.
        let short = (1.0 - self.left).max(0.0);
        self.totals.bought += short;
        self.left = (self.left - 1.0).max(0.0);
    }

    fn trade(&mut self, instrument: &InstrumentId, quote: f64) {
        let earned = quote * self.spec.earned_per_quote(instrument);
        self.totals.earned += earned;
        self.left += earned;
    }
}

/// The quota a case used at each venue the spec lists. Lighter's Standard
/// accounts have no quota, so their orders cost nothing.
pub(crate) fn case_order_quota(
    specs: &OrderQuotaSpecs,
    simulators: &[SimulatorSpec],
    venue: &MultiInstrumentOrderBookExchangeSimulator,
) -> BTreeMap<String, OrderQuotaSummary> {
    let standard: BTreeSet<&InstrumentId> = (simulators.iter())
        .filter(|simulator| simulator.account_type == Some(AccountTypeSpec::Standard))
        .map(|simulator| &simulator.instrument)
        .collect();
    let activity = (venue.activity()).filter(|(instrument, _)| !standard.contains(instrument));
    order_quota_summaries(specs, activity)
}

/// The quota used at each venue the spec lists, from what its requests
/// and fills were there. The venue's own times decide what a fill can pay for,
/// so it counts before the strategy hears of it.
fn order_quota_summaries<'a>(
    specs: &OrderQuotaSpecs,
    activity: impl Iterator<Item = (&'a InstrumentId, &'a [VenueActivity])>,
) -> BTreeMap<String, OrderQuotaSummary> {
    let mut by_venue: BTreeMap<&str, Vec<(&InstrumentId, VenueActivity)>> = BTreeMap::new();
    for (instrument, activity) in activity {
        let venue = by_venue.entry(venue_of(instrument)).or_default();
        venue.extend(activity.iter().map(|&activity| (instrument, activity)));
    }
    (specs.iter())
        .map(|(venue, spec)| {
            let mut activity = by_venue.remove(venue.as_str()).unwrap_or_default();
            // At one time, a fill can only pay for what was sent after it.
            activity.sort_by_key(|(_, activity)| (activity.at, activity.sequence));
            (venue.clone(), order_quota_summary(spec, &activity))
        })
        .collect()
}

fn order_quota_summary(
    spec: &OrderQuotaSpec,
    activity: &[(&InstrumentId, VenueActivity)],
) -> OrderQuotaSummary {
    let mut quota = VenueQuota {
        spec,
        left: spec.starting,
        last_free: None,
        totals: OrderQuotaSummary::default(),
    };
    for (instrument, activity) in activity {
        match activity.kind {
            VenueActivityKind::Order => quota.request(activity.at),
            VenueActivityKind::Cancel if spec.count_cancels => quota.request(activity.at),
            VenueActivityKind::Cancel => {}
            VenueActivityKind::Fill { quote } => quota.trade(instrument, quote),
        }
    }
    quota.totals.cost_quote = quota.totals.bought * spec.price_quote;
    quota.totals
}

/// `None` when the spec lists no venue.
pub(crate) fn total_quota_cost(by_venue: &BTreeMap<String, OrderQuotaSummary>) -> Option<f64> {
    (!by_venue.is_empty()).then(|| by_venue.values().map(|quota| quota.cost_quote).sum())
}

#[cfg(test)]
mod tests {
    use super::VenueActivityKind::{Cancel, Fill, Order};
    use super::*;
    use serde_json::json;

    const SECOND: Timestamp = 1_000_000_000;

    /// Lighter's summary under `spec`, for each instrument's activity as
    /// `(seconds, kind)`. At one time, they are in the order given.
    fn summary(
        spec: serde_json::Value,
        activity: &[(&str, &[(Timestamp, VenueActivityKind)])],
    ) -> OrderQuotaSummary {
        let specs = serde_json::from_value(json!({ "LIGHTER": spec })).unwrap();
        let mut sequences = 0..;
        // By instrument, as the simulator gives them.
        let activity: BTreeMap<InstrumentId, Vec<VenueActivity>> = (activity.iter())
            .map(|(id, activity)| {
                let at = |&(at, kind)| VenueActivity {
                    at: at * SECOND,
                    sequence: sequences.next().unwrap(),
                    kind,
                };
                ((*id).into(), activity.iter().map(at).collect())
            })
            .collect();
        let activity = activity
            .iter()
            .map(|(id, activity)| (id, activity.as_slice()));
        let summaries = order_quota_summaries(&specs, activity);
        assert_eq!(summaries.len(), 1);
        assert_eq!(
            total_quota_cost(&summaries),
            Some(summaries["LIGHTER"].cost_quote)
        );
        summaries["LIGHTER"]
    }

    const DOGE: &str = "LIGHTER.DOGEUSDCP";

    #[test]
    fn orders_use_what_trading_earned_and_the_rest_is_bought() {
        let spec = json!({"earned_per_quote": 0.5, "price_quote": 0.01, "starting": 1});
        let doge = [
            // The first order uses the starting quota, the second is bought.
            (0, Order),
            (0, Order),
            // Two orders paid by the trade below, and half of a third.
            (2, Order),
            (2, Order),
            (2, Order),
            // Too late to pay for the orders before it.
            (3, Fill { quote: 100.0 }),
        ];
        // $5 earns 2.5, shared by the venue's instruments.
        let btc = [(1, Fill { quote: 5.0 })];
        // Another venue is not metered.
        let bybit = [(1, Fill { quote: 1e6 }), (2, Order)];
        let activity: [(&str, &[_]); 3] = [
            (DOGE, &doge),
            ("LIGHTER.BTCUSDCP", &btc),
            ("BYBIT.DOGEUSDTP", &bybit),
        ];
        let expected = OrderQuotaSummary {
            used: 5,
            free: 0,
            earned: 52.5,
            bought: 1.5,
            cost_quote: 0.015,
        };
        assert_eq!(summary(spec, &activity), expected);
    }

    #[test]
    fn instruments_earn_at_their_own_rates_into_one_quota() {
        let spec = json!({
            "earned_per_quote": 0.5,
            "earned_per_quote_by_instrument": {DOGE: 1},
            "price_quote": 1
        });
        let doge = [(1, Fill { quote: 2.0 }), (2, Order), (2, Order)];
        // The two orders above leave none of DOGE's quota, so these use BTC's.
        let btc = [(1, Fill { quote: 2.0 }), (3, Order), (3, Order)];
        let totals = summary(spec, &[(DOGE, &doge), ("LIGHTER.BTCUSDCP", &btc)]);
        assert_eq!((totals.earned, totals.used, totals.bought), (3.0, 4, 1.0));
    }

    /// The strategy sends an order after a fill at the venue, but before it
    /// hears of the fill.
    #[test]
    fn a_fill_pays_for_an_order_sent_before_its_response_arrives() {
        let spec = json!({"earned_per_quote": 1, "price_quote": 1});
        let activity = [(2, Order), (1, Fill { quote: 1.0 })];
        assert_eq!(summary(spec, &[(DOGE, &activity)]).bought, 0.0);
    }

    /// With no delays, a fill and an order on another instrument can share a
    /// time.
    #[test]
    fn a_fill_pays_only_for_what_follows_it_at_its_time() {
        let spec = json!({"earned_per_quote": 1, "price_quote": 1});
        let fill: (&str, &[_]) = (DOGE, &[(1, Fill { quote: 1.0 })]);
        let order: (&str, &[_]) = ("LIGHTER.BTCUSDCP", &[(1, Order)]);
        assert_eq!(summary(spec.clone(), &[fill, order]).bought, 0.0);
        assert_eq!(summary(spec, &[order, fill]).bought, 1.0);
    }

    #[test]
    fn one_order_in_each_interval_is_free() {
        let spec = json!({"earned_per_quote": 0, "price_quote": 1, "free_every_s": 15});
        let orders = [0, 1, 14, 15, 29, 40].map(|at| (at, Order));
        let totals = summary(spec, &[(DOGE, &orders)]);
        assert_eq!((totals.free, totals.used, totals.bought), (3, 3, 3.0));
    }

    #[test]
    fn a_cancel_uses_quota_only_where_the_venue_counts_it() {
        for (count_cancels, expected) in [(false, 2), (true, 3)] {
            let spec = json!({
                "earned_per_quote": 1, "price_quote": 1, "count_cancels": count_cancels
            });
            let activity = [(0, Order), (0, Cancel), (0, Order)];
            assert_eq!(summary(spec, &[(DOGE, &activity)]).used, expected);
        }
    }

    #[test]
    fn bad_specs_are_refused() {
        let error = |venue: &str, spec: serde_json::Value| {
            let specs = serde_json::from_value(json!({ venue: spec })).unwrap();
            check_order_quota(&specs, &BTreeSet::from([&DOGE.into()]))
                .unwrap_err()
                .to_string()
        };
        let good = json!({"earned_per_quote": 1, "price_quote": 0.0005});
        assert!(error("HYPERLIQUID", good).contains("no instrument of this venue"));
        for (field, value) in [
            ("earned_per_quote", -1.0),
            ("price_quote", -1.0),
            ("starting", -1.0),
            ("free_every_s", 0.0),
        ] {
            let mut spec = json!({"earned_per_quote": 1, "price_quote": 0.0005});
            spec[field] = json!(value);
            assert!(error("LIGHTER", spec).contains(&format!("order_quota.LIGHTER.{field}")));
        }
        for (instrument, rate, expected) in [
            (DOGE, -1.0, "must be finite and not negative"),
            (
                "LIGHTER.BTCUSDCP",
                1.0,
                "is not a simulated instrument of LIGHTER",
            ),
            (
                "BYBIT.DOGEUSDTP",
                1.0,
                "is not a simulated instrument of LIGHTER",
            ),
        ] {
            let spec = json!({
                "earned_per_quote": 1,
                "earned_per_quote_by_instrument": {instrument: rate},
                "price_quote": 0.0005
            });
            let error = error("LIGHTER", spec);
            assert!(
                error.contains(instrument) && error.contains(expected),
                "{error}"
            );
        }
        let none = order_quota_summaries(&BTreeMap::new(), std::iter::empty());
        assert_eq!(total_quota_cost(&none), None);
    }
}
