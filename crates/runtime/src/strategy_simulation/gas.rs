//! The gas a simulated strategy's transactions pay, for KURU2 with `direct`
//! order entry (through Relay, Kuru pays). Monad charges a transaction's gas
//! limit, not the gas it uses, so the cost of each call follows from the venue
//! config's limits and the gas price alone: the simulator splits each cycle's
//! requests into calls as the live venue does (`monte_venues::kuru::plan_calls`)
//! and charges each call's limit. Gas is paid in MON and valued at the ending
//! PnL mark of `mark_instrument`, as the PnL values an open position.

use super::summary::SimulationSummary;
use anyhow::{Context, Result, bail};
use monte_core::InstrumentId;
use monte_simulator::{GasLimits, SimulatedGas};
use monte_venues::kuru::{plan_calls, v2::Kuru2Gas};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Monad's minimum base fee, where both mainnet and testnet sit when not
/// congested.
const DEFAULT_BASE_FEE_GWEI: f64 = 100.0;
const WEI_PER_GWEI: f64 = 1e9;
const WEI_PER_MON: f64 = 1e18;

/// A spec's `gas` entry for one instrument. Limits it leaves out are the live
/// venue's defaults; set them as the venue config's `gas` sets them.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GasSpec {
    #[serde(default)]
    base_fee_gwei: Option<f64>,
    /// The tip: the venue config's `max_priority_fee_per_gas_gwei`.
    #[serde(default)]
    priority_fee_gwei: Option<f64>,
    #[serde(default)]
    packed_base: Option<u64>,
    #[serde(default)]
    packed_per_op: Option<u64>,
    #[serde(default)]
    ioc: Option<u64>,
    /// The instrument whose ending PnL mark prices MON in quote. Defaults to
    /// the instrument itself when its recorded base asset is MON.
    #[serde(default)]
    mark_instrument: Option<InstrumentId>,
    /// A fixed MON price in quote, in place of `mark_instrument`.
    #[serde(default)]
    mon_price: Option<f64>,
}

/// What prices a MON of gas in quote.
#[derive(Clone, Debug, PartialEq)]
enum MonPrice {
    Mark(InstrumentId),
    Fixed(f64),
}

/// How one simulated instrument's sends pay gas.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Gas {
    limits: Kuru2Gas,
    price_gwei: f64,
    mon_price: MonPrice,
}

impl Gas {
    /// The limits of the calls `KuruExecutionVenue::send_batch` would make.
    pub(crate) fn limits(&self) -> GasLimits {
        let limits = self.limits;
        Box::new(move |requests| {
            plan_calls(requests)
                .iter()
                .map(|call| limits.call_limit(call))
                .collect()
        })
    }

    fn mon(&self, gas: u64) -> f64 {
        gas as f64 * self.price_gwei * WEI_PER_GWEI / WEI_PER_MON
    }
}

/// Every `gas` entry, checked against the simulated instruments. `base_asset`
/// gives an instrument's recorded base asset, which must be MON for its own
/// mark to price MON.
pub(crate) fn resolve_gas(
    simulated: &BTreeSet<&InstrumentId>,
    specs: &BTreeMap<InstrumentId, GasSpec>,
    base_asset: impl Fn(&InstrumentId) -> Result<Option<String>>,
) -> Result<BTreeMap<InstrumentId, Gas>> {
    specs
        .iter()
        .map(|(instrument, spec)| {
            if !simulated.contains(instrument) {
                bail!("gas.{instrument} is not a simulated instrument");
            }
            if !instrument.as_str().starts_with("KURU2.") {
                bail!("gas.{instrument}: gas is simulated only for KURU2 direct order entry");
            }
            let base_fee = spec.base_fee_gwei.unwrap_or(DEFAULT_BASE_FEE_GWEI);
            let priority_fee = spec.priority_fee_gwei.unwrap_or(0.0);
            for (name, gwei) in [
                ("base_fee_gwei", base_fee),
                ("priority_fee_gwei", priority_fee),
            ] {
                if !(gwei.is_finite() && gwei >= 0.0) {
                    bail!("gas.{instrument}.{name} must be finite and not negative, not {gwei}");
                }
            }
            let defaults = Kuru2Gas::default();
            let mon_price = match (&spec.mark_instrument, spec.mon_price) {
                (Some(_), Some(_)) => {
                    bail!("gas.{instrument}: set mark_instrument or mon_price, not both")
                }
                (Some(mark), None) => MonPrice::Mark(mark.clone()),
                (None, Some(price)) if price.is_finite() && price > 0.0 => MonPrice::Fixed(price),
                (None, Some(price)) => {
                    bail!("gas.{instrument}.mon_price must be positive and finite, not {price}")
                }
                (None, None) => {
                    if base_asset(instrument)?.as_deref() != Some("MON") {
                        bail!(
                            "gas.{instrument}: its recording does not name MON as its base, \
                             so its mark cannot price gas; set mark_instrument or mon_price"
                        );
                    }
                    MonPrice::Mark(instrument.clone())
                }
            };
            Ok((
                instrument.clone(),
                Gas {
                    limits: Kuru2Gas {
                        packed_base: spec.packed_base.unwrap_or(defaults.packed_base),
                        packed_per_op: spec.packed_per_op.unwrap_or(defaults.packed_per_op),
                        ioc: spec.ioc.unwrap_or(defaults.ioc),
                    },
                    price_gwei: base_fee + priority_fee,
                    mon_price,
                },
            ))
        })
        .collect()
}

/// Fail before replay when an instrument's gas is priced by the mark of an
/// instrument the strategy does not mark, which the summary would need.
pub(crate) fn check_gas_marks<'a>(
    gas: &BTreeMap<InstrumentId, Gas>,
    marked: impl IntoIterator<Item = &'a InstrumentId>,
) -> Result<()> {
    let marked: BTreeSet<&InstrumentId> = marked.into_iter().collect();
    for (instrument, gas) in gas {
        if let MonPrice::Mark(mark) = &gas.mon_price
            && !marked.contains(mark)
        {
            bail!(
                "gas.{instrument}: the strategy has no PnL mark for {mark} to price MON; \
                 set mark_instrument to a marked instrument, or mon_price"
            );
        }
    }
    Ok(())
}

/// One instrument's gas in a summary.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct InstrumentGas {
    pub(crate) calls: u64,
    pub(crate) gas: u64,
    pub(crate) gas_mon: f64,
    pub(crate) gas_quote: f64,
}

/// Put each metered instrument's gas into `summary`, with the PnL net of it.
pub(crate) fn add_gas_to_summary(
    summary: &mut SimulationSummary,
    gas: &BTreeMap<InstrumentId, Gas>,
    spent: &BTreeMap<InstrumentId, SimulatedGas>,
    ending_mark_prices: &BTreeMap<InstrumentId, f64>,
) -> Result<()> {
    if gas.is_empty() {
        return Ok(());
    }
    let mut total_quote = 0.0;
    for (instrument, gas) in gas {
        let spent = spent.get(instrument).copied().unwrap_or_default();
        let mark = match &gas.mon_price {
            MonPrice::Fixed(price) => *price,
            MonPrice::Mark(mark) => ending_mark_prices
                .get(mark)
                .copied()
                .with_context(|| format!("gas.{instrument}: no ending PnL mark for {mark}"))?,
        };
        let gas_mon = gas.mon(spent.gas);
        let gas_quote = gas_mon * mark;
        total_quote += gas_quote;
        if let Some(stats) = summary.instr_stats.get_mut(instrument) {
            stats.gas = Some(InstrumentGas {
                calls: spent.calls,
                gas: spent.gas,
                gas_mon,
                gas_quote,
            });
        }
    }
    summary.gas_quote = Some(total_quote);
    summary.pnl_after_gas = Some(summary.pnl - total_quote);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mon_base(_: &InstrumentId) -> Result<Option<String>> {
        Ok(Some("MON".to_owned()))
    }

    fn eth_base(_: &InstrumentId) -> Result<Option<String>> {
        Ok(Some("ETH".to_owned()))
    }

    fn resolve_one(
        instrument: &str,
        spec: GasSpec,
        base_asset: fn(&InstrumentId) -> Result<Option<String>>,
    ) -> Result<Gas> {
        let instrument = InstrumentId::from(instrument);
        let simulated = BTreeSet::from([&instrument]);
        let mut gas = resolve_gas(
            &simulated,
            &BTreeMap::from([(instrument.clone(), spec)]),
            base_asset,
        )?;
        Ok(gas.remove(&instrument).unwrap())
    }

    #[test]
    fn a_call_costs_its_limit_at_the_gas_price() {
        let spec = GasSpec {
            priority_fee_gwei: Some(2.0),
            ..GasSpec::default()
        };
        let gas = resolve_one("KURU2.MONUSDC", spec, mon_base).unwrap();
        // A one-order packed call at 102 gwei: what testnet and mainnet
        // charged every direct call in November 2026.
        assert!((gas.mon(520_000) - 0.05304).abs() < 1e-12);
        assert_eq!(
            gas.mon_price,
            MonPrice::Mark(InstrumentId::from("KURU2.MONUSDC"))
        );
    }

    #[test]
    fn a_market_not_based_on_mon_must_say_what_prices_mon() {
        let error = resolve_one("KURU2.WETHUSDC", GasSpec::default(), eth_base).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("set mark_instrument or mon_price")
        );
        // A recording that names no base asset is refused the same way.
        let error = resolve_one("KURU2.MONUSDC", GasSpec::default(), |_| Ok(None)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("set mark_instrument or mon_price")
        );

        let fixed = GasSpec {
            mon_price: Some(0.02),
            ..GasSpec::default()
        };
        let gas = resolve_one("KURU2.WETHUSDC", fixed, eth_base).unwrap();
        assert_eq!(gas.mon_price, MonPrice::Fixed(0.02));
        let both = GasSpec {
            mon_price: Some(0.02),
            mark_instrument: Some(InstrumentId::from("KURU2.MONUSDC")),
            ..GasSpec::default()
        };
        assert!(resolve_one("KURU2.WETHUSDC", both, eth_base).is_err());
    }

    #[test]
    fn a_mark_instrument_the_strategy_does_not_mark_fails_before_replay() {
        let spec = GasSpec {
            mark_instrument: Some(InstrumentId::from("KURU2.MONUSDC")),
            ..GasSpec::default()
        };
        let weth = InstrumentId::from("KURU2.WETHUSDC");
        let gas = BTreeMap::from([(
            weth.clone(),
            resolve_one("KURU2.WETHUSDC", spec, eth_base).unwrap(),
        )]);
        let error = check_gas_marks(&gas, [&weth]).unwrap_err();
        assert!(error.to_string().contains("no PnL mark for KURU2.MONUSDC"));
        let mon = InstrumentId::from("KURU2.MONUSDC");
        check_gas_marks(&gas, [&weth, &mon]).unwrap();
    }

    #[test]
    fn gas_is_refused_off_kuru2_and_off_the_simulated_instruments() {
        let hyperliquid = InstrumentId::from("HYPERLIQUID.MON");
        let simulated = BTreeSet::from([&hyperliquid]);
        let kuru2 = InstrumentId::from("KURU2.MONUSDC");
        let error = resolve_gas(
            &simulated,
            &BTreeMap::from([(kuru2, GasSpec::default())]),
            mon_base,
        )
        .unwrap_err();
        assert!(error.to_string().contains("not a simulated instrument"));
        let error = resolve_gas(
            &simulated,
            &BTreeMap::from([(hyperliquid.clone(), GasSpec::default())]),
            mon_base,
        )
        .unwrap_err();
        assert!(error.to_string().contains("only for KURU2"));
    }
}
