//! The gas a simulated strategy's transactions pay, for KURU2 with `direct`
//! order entry (through Relay, Kuru pays), Crystal, Uniswap and Pendle. The
//! simulator splits each cycle's requests into transactions, as the live venue
//! does (`monte_venues::kuru::plan_calls`, `super::dex_gas`) or, on Pendle, as
//! its contracts allow (`super::pendle_gas`), and charges each its gas. Monad charges a
//! transaction's gas limit; most chains charge the gas it uses. Gas is paid in
//! the chain's native token, valued at the ending PnL mark of
//! `mark_instrument`, as the PnL values an open position, unless the spec
//! gives the token's price.

use super::summary::SimulationSummary;
use super::{dex_gas::DexGas, pendle_gas::PendleGas};
use anyhow::{Context, Result, anyhow, bail};
use monte_core::{InstrumentId, Timestamp};
use monte_execution::OrderRequest;
use monte_simulator::{GasLimits, GasPrice, GasPrices, SimulatedGas};
use monte_venues::evm::chains::{MONAD_CHAIN_ID, chain_spec};
use monte_venues::kuru::{plan_calls, v2::Kuru2Gas};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Monad's minimum base fee, where both mainnet and testnet sit when not
/// congested.
const DEFAULT_BASE_FEE_GWEI: f64 = 100.0;
const WEI_PER_GWEI: f64 = 1e9;
const WEI_PER_NATIVE: f64 = 1e18;

/// A spec's `gas` entry for one instrument. Gas amounts it leaves out are the
/// live venue's defaults, or what its transactions were measured to pay; set
/// them as the venue config's `gas` sets them.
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
    place: Option<u64>,
    #[serde(default)]
    replace: Option<u64>,
    #[serde(default)]
    cancel: Option<u64>,
    #[serde(default)]
    cancel_extra: Option<u64>,
    #[serde(default)]
    ioc: Option<u64>,
    /// The instrument whose ending PnL mark prices the native token in quote.
    /// Defaults to the instrument itself when its recorded base asset is MON.
    #[serde(default)]
    mark_instrument: Option<InstrumentId>,
    /// A fixed price of the native token in quote, in place of
    /// `mark_instrument`.
    #[serde(default, alias = "mon_price")]
    native_price: Option<f64>,
    /// Prices that change during the run, oldest first, in place of
    /// `base_fee_gwei` and, where given, of the native token's price.
    #[serde(default)]
    prices: Vec<GasPricePoint>,
}

/// The price of gas from `start_ns` until the next entry.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct GasPricePoint {
    start_ns: Timestamp,
    base_fee_gwei: f64,
    #[serde(default)]
    native_price: Option<f64>,
}

/// What prices the native token in quote.
#[derive(Clone, Debug, PartialEq)]
enum NativePrice {
    Mark(InstrumentId),
    Fixed(f64),
    /// Each transaction pays the price of its time, which
    /// [`SimulatedGas::quote`] adds up.
    Metered,
}

/// What a unit of gas costs in the native token.
#[derive(Clone, Debug, PartialEq)]
enum GasFee {
    FixedGwei(f64),
    /// By time, oldest first.
    Changing(Arc<[(Timestamp, GasPrice)]>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum VenueGas {
    Kuru2(Kuru2Gas),
    Dex {
        gas: DexGas,
        /// Whether an order that filled takes a transaction to withdraw.
        withdraws_fills: bool,
    },
    Pendle(PendleGas),
}

/// How one simulated instrument's sends pay gas.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Gas {
    limits: VenueGas,
    fee: GasFee,
    native_price: NativePrice,
    /// Whether the native token is MON.
    on_monad: bool,
}

impl Gas {
    /// The gas of each transaction a cycle's requests would take.
    pub(crate) fn limits(&self) -> GasLimits {
        let limits = self.limits;
        Box::new(move |requests: &[OrderRequest]| match limits {
            VenueGas::Kuru2(limits) => plan_calls(requests)
                .iter()
                .map(|call| limits.call_limit(call))
                .collect(),
            VenueGas::Dex { gas, .. } => gas.limits(requests),
            VenueGas::Pendle(limits) => limits.limits(requests),
        })
    }

    /// The gas of the transaction that withdraws each filled resting order, on
    /// a venue that needs one.
    pub(crate) fn fill_limit(&self) -> Option<u64> {
        match self.limits {
            VenueGas::Dex {
                gas,
                withdraws_fills: true,
            } => Some(gas.cancel),
            _ => None,
        }
    }

    /// The price of gas by time, if it changes during the run.
    pub(crate) fn prices(&self) -> Option<GasPrices> {
        let GasFee::Changing(prices) = &self.fee else {
            return None;
        };
        let prices = Arc::clone(prices);
        Some(Box::new(move |timestamp| {
            let started = prices.partition_point(|(start_ns, _)| *start_ns <= timestamp);
            // `resolve_prices` checked that the first covers the run's start.
            prices[started.saturating_sub(1)].1
        }))
    }

    /// What `spent` cost in the native token.
    fn native(&self, spent: &SimulatedGas) -> f64 {
        match self.fee {
            GasFee::FixedGwei(gwei) => spent.gas as f64 * gwei * WEI_PER_GWEI / WEI_PER_NATIVE,
            GasFee::Changing(_) => spent.native,
        }
    }
}

/// `spec.prices` with the tip added, checked to cover the run from `start_ns`.
fn resolve_prices(
    instrument: &InstrumentId,
    spec: &GasSpec,
    priority_fee: f64,
    start_ns: Timestamp,
) -> Result<Arc<[(Timestamp, GasPrice)]>> {
    let prices = &spec.prices;
    if spec.base_fee_gwei.is_some() {
        bail!("gas.{instrument}: set base_fee_gwei or prices, not both");
    }
    if prices[0].start_ns > start_ns {
        bail!("gas.{instrument}.prices must start by the run's start_ns, {start_ns}");
    }
    if !prices.is_sorted_by(|a, b| a.start_ns < b.start_ns) {
        bail!("gas.{instrument}.prices must be in order of start_ns, each once");
    }
    prices
        .iter()
        .map(|point| {
            if point.native_price.is_some() != prices[0].native_price.is_some() {
                bail!("gas.{instrument}.prices must give native_price in every entry or in none");
            }
            check_fee(instrument, "prices.base_fee_gwei", point.base_fee_gwei)?;
            if let Some(price) = point.native_price {
                check_native_price(instrument, "prices.native_price", price)?;
            }
            let native = (point.base_fee_gwei + priority_fee) * WEI_PER_GWEI / WEI_PER_NATIVE;
            let quote = native * point.native_price.unwrap_or(0.0);
            Ok((point.start_ns, GasPrice { native, quote }))
        })
        .collect()
}

fn check_fee(instrument: &InstrumentId, name: &str, gwei: f64) -> Result<()> {
    if !(gwei.is_finite() && gwei >= 0.0) {
        bail!("gas.{instrument}.{name} must be finite and not negative, not {gwei}");
    }
    Ok(())
}

fn check_native_price(instrument: &InstrumentId, name: &str, price: f64) -> Result<()> {
    if !(price.is_finite() && price > 0.0) {
        bail!("gas.{instrument}.{name} must be positive and finite, not {price}");
    }
    Ok(())
}

impl GasSpec {
    /// The venue's gas amounts with the spec's own applied, and whether its
    /// chain is Monad.
    fn venue_gas(&self, instrument: &InstrumentId) -> Result<(VenueGas, bool)> {
        let mut parts = instrument.as_str().split('.');
        let venue = parts.next().unwrap_or_default();
        let applicable: &[&str] = match venue {
            "KURU2" => &["packed_base", "packed_per_op", "ioc"],
            "CRYSTAL" | "UNIV3" | "UNIV4" => &["place", "replace", "cancel", "ioc"],
            "PENDLELOB" => &["cancel", "cancel_extra", "ioc"],
            // The pool holds no orders to cancel.
            "PENDLE" => &["ioc"],
            _ => bail!(
                "gas.{instrument}: gas is simulated only for KURU2 direct order entry, \
                 CRYSTAL, UNIV3, UNIV4, PENDLE and PENDLELOB"
            ),
        };
        for (name, gas) in [
            ("packed_base", self.packed_base),
            ("packed_per_op", self.packed_per_op),
            ("place", self.place),
            ("replace", self.replace),
            ("cancel", self.cancel),
            ("cancel_extra", self.cancel_extra),
            ("ioc", self.ioc),
        ] {
            if gas.is_some() && !applicable.contains(&name) {
                bail!("gas.{instrument}.{name} does not apply to {venue}");
            }
        }
        let dex = |defaults: DexGas, withdraws_fills| VenueGas::Dex {
            gas: DexGas {
                place: self.place.unwrap_or(defaults.place),
                replace: self.replace.unwrap_or(defaults.replace),
                cancel: self.cancel.unwrap_or(defaults.cancel),
                ioc: self.ioc.unwrap_or(defaults.ioc),
            },
            withdraws_fills,
        };
        if venue == "KURU2" {
            let defaults = Kuru2Gas::default();
            let gas = Kuru2Gas {
                packed_base: self.packed_base.unwrap_or(defaults.packed_base),
                packed_per_op: self.packed_per_op.unwrap_or(defaults.packed_per_op),
                ioc: self.ioc.unwrap_or(defaults.ioc),
            };
            return Ok((VenueGas::Kuru2(gas), true));
        }
        if venue == "CRYSTAL" {
            return Ok((dex(DexGas::crystal(), false), true));
        }
        let chain_id: u64 = parts
            .next()
            .and_then(|chain_id| chain_id.parse().ok())
            .ok_or_else(|| anyhow!("gas.{instrument}: its ID does not name a chain"))?;
        let chain = chain_spec(chain_id)
            .ok_or_else(|| anyhow!("gas.{instrument}: unknown chain {chain_id}"))?;
        let gas = if venue.starts_with("UNI") {
            dex(DexGas::uniswap(chain.bills_gas_limit), true)
        } else {
            let defaults = PendleGas::measured(venue == "PENDLELOB", chain.bills_gas_limit);
            VenueGas::Pendle(PendleGas {
                cancel: self.cancel.unwrap_or(defaults.cancel),
                cancel_extra: self.cancel_extra.unwrap_or(defaults.cancel_extra),
                ioc: self.ioc.unwrap_or(defaults.ioc),
            })
        };
        Ok((gas, chain_id == MONAD_CHAIN_ID))
    }

    fn native_price(
        &self,
        instrument: &InstrumentId,
        records_base: bool,
        base_asset: impl Fn(&InstrumentId) -> Result<Option<String>>,
    ) -> Result<NativePrice> {
        let changing = self.prices.iter().any(|point| point.native_price.is_some());
        let given = usize::from(changing)
            + usize::from(self.mark_instrument.is_some())
            + usize::from(self.native_price.is_some());
        if given > 1 {
            bail!(
                "gas.{instrument}: set only one of mark_instrument, native_price \
                 and the native_price of prices"
            );
        }
        if changing {
            return Ok(NativePrice::Metered);
        }
        if let Some(mark) = &self.mark_instrument {
            return Ok(NativePrice::Mark(mark.clone()));
        }
        if let Some(price) = self.native_price {
            check_native_price(instrument, "native_price", price)?;
            return Ok(NativePrice::Fixed(price));
        }
        if !records_base {
            bail!(
                "gas.{instrument}: nothing says what the chain's native token is worth; \
                 set native_price or mark_instrument"
            );
        }
        if base_asset(instrument)?.as_deref() != Some("MON") {
            bail!(
                "gas.{instrument}: its recording does not name MON as its base, \
                 so its mark cannot price gas; set mark_instrument or native_price"
            );
        }
        Ok(NativePrice::Mark(instrument.clone()))
    }
}

/// Every `gas` entry, checked against the simulated instruments and the run's
/// `start_ns`. `base_asset`
/// gives an instrument's recorded base asset, which must be MON for its own
/// mark to price MON.
pub(crate) fn resolve_gas(
    simulated: &BTreeSet<&InstrumentId>,
    specs: &BTreeMap<InstrumentId, GasSpec>,
    start_ns: Timestamp,
    base_asset: impl Fn(&InstrumentId) -> Result<Option<String>>,
) -> Result<BTreeMap<InstrumentId, Gas>> {
    specs
        .iter()
        .map(|(instrument, spec)| {
            if !simulated.contains(instrument) {
                bail!("gas.{instrument} is not a simulated instrument");
            }
            let (limits, on_monad) = spec.venue_gas(instrument)?;
            let priority_fee = spec.priority_fee_gwei.unwrap_or(0.0);
            check_fee(instrument, "priority_fee_gwei", priority_fee)?;
            let fee = if !spec.prices.is_empty() {
                GasFee::Changing(resolve_prices(instrument, spec, priority_fee, start_ns)?)
            } else {
                let base_fee = match spec.base_fee_gwei {
                    Some(base_fee) => base_fee,
                    None if on_monad => DEFAULT_BASE_FEE_GWEI,
                    None => bail!(
                        "gas.{instrument}: set base_fee_gwei or prices; only Monad's gas \
                         has a default price"
                    ),
                };
                check_fee(instrument, "base_fee_gwei", base_fee)?;
                GasFee::FixedGwei(base_fee + priority_fee)
            };
            // These name their base asset in their recordings.
            let records_base = ["KURU2.", "CRYSTAL."]
                .iter()
                .any(|venue| instrument.as_str().starts_with(venue));
            Ok((
                instrument.clone(),
                Gas {
                    limits,
                    fee,
                    native_price: spec.native_price(instrument, records_base, &base_asset)?,
                    on_monad,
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
        if let NativePrice::Mark(mark) = &gas.native_price
            && !marked.contains(mark)
        {
            bail!(
                "gas.{instrument}: the strategy has no PnL mark for {mark} to price \
                 gas; set mark_instrument to a marked instrument, or native_price"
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
    /// The cost in the chain's native token, as `gas_mon` on Monad.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) gas_mon: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) gas_native: Option<f64>,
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
        let native = gas.native(&spent);
        let gas_quote = match &gas.native_price {
            NativePrice::Metered => spent.quote,
            NativePrice::Fixed(price) => native * price,
            NativePrice::Mark(mark) => {
                let mark = ending_mark_prices
                    .get(mark)
                    .with_context(|| format!("gas.{instrument}: no ending PnL mark for {mark}"))?;
                native * mark
            }
        };
        total_quote += gas_quote;
        if let Some(stats) = summary.instr_stats.get_mut(instrument) {
            stats.gas = Some(InstrumentGas {
                calls: spent.calls,
                gas: spent.gas,
                gas_mon: gas.on_monad.then_some(native),
                gas_native: (!gas.on_monad).then_some(native),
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
    use monte_core::{ActorId, InternalOrderId, OrderType, Side, TimeInForce};
    use monte_execution::{CancelOrderRequest, ReplaceOrderRequest, SubmitOrderRequest};

    const START: Timestamp = 1_000;
    const LOB: &str = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    const ETHEREUM_LOB: &str = "PENDLELOB.1.PT_SUSDE_28JAN2027_9BF15C";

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
            START,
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
        let spent = SimulatedGas {
            gas: 520_000,
            ..SimulatedGas::default()
        };
        assert!((gas.native(&spent) - 0.05304).abs() < 1e-12);
        assert_eq!(
            gas.native_price,
            NativePrice::Mark(InstrumentId::from("KURU2.MONUSDC"))
        );
    }

    #[test]
    fn a_market_not_based_on_mon_must_say_what_prices_mon() {
        let error = resolve_one("KURU2.WETHUSDC", GasSpec::default(), eth_base).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("set mark_instrument or native_price")
        );
        // A recording that names no base asset is refused the same way.
        let error = resolve_one("KURU2.MONUSDC", GasSpec::default(), |_| Ok(None)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("set mark_instrument or native_price")
        );

        let fixed = GasSpec {
            native_price: Some(0.02),
            ..GasSpec::default()
        };
        let gas = resolve_one("KURU2.WETHUSDC", fixed, eth_base).unwrap();
        assert_eq!(gas.native_price, NativePrice::Fixed(0.02));
        let both = GasSpec {
            native_price: Some(0.02),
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
            START,
            mon_base,
        )
        .unwrap_err();
        assert!(error.to_string().contains("not a simulated instrument"));
        let error = resolve_gas(
            &simulated,
            &BTreeMap::from([(hyperliquid.clone(), GasSpec::default())]),
            START,
            mon_base,
        )
        .unwrap_err();
        assert!(error.to_string().contains("only for KURU2"));
    }

    fn submit(ioc: bool) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: START,
            internal_order_id: InternalOrderId::from("new"),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(LOB),
            side: Side::Buy,
            order_type: if ioc {
                OrderType::Ioc
            } else {
                OrderType::Limit
            },
            time_in_force: if ioc {
                TimeInForce::Ioc
            } else {
                TimeInForce::Gtc
            },
            price: 0.01,
            quantity: 100.0,
            post_only: !ioc,
            reference_price: None,
        }
    }

    fn cancel() -> CancelOrderRequest {
        CancelOrderRequest {
            timestamp: START,
            internal_order_id: InternalOrderId::from("old"),
            venue_order_id: None,
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(LOB),
            side: Side::Buy,
        }
    }

    fn fixed_price() -> GasSpec {
        GasSpec {
            native_price: Some(0.02),
            ..GasSpec::default()
        }
    }

    #[test]
    fn pendle_pays_to_cancel_and_take_but_not_to_post() {
        let limits = resolve_one(LOB, fixed_price(), mon_base).unwrap().limits();
        let post = || OrderRequest::Submit(submit(false));
        let take = || OrderRequest::Submit(submit(true));
        let cancel_one = || OrderRequest::Cancel(cancel());
        let replace = OrderRequest::Replace(ReplaceOrderRequest {
            cancel: cancel(),
            submit: submit(false),
        });
        assert!(limits(&[post(), post()]).is_empty());
        assert_eq!(limits(&[cancel_one(), post()]), [122_000]);
        // One transaction cancels every order of the cycle.
        assert_eq!(limits(&[replace, cancel_one(), cancel_one()]), [222_000]);
        assert_eq!(limits(&[take(), take()]), [1_500_000, 1_500_000]);
    }

    #[test]
    fn pendle_gas_depends_on_the_chain_and_the_spec() {
        let on_ethereum = |spec| resolve_one(ETHEREUM_LOB, spec, eth_base);
        let error = on_ethereum(fixed_price()).unwrap_err();
        assert!(error.to_string().contains("set base_fee_gwei"));
        let spec = GasSpec {
            base_fee_gwei: Some(0.5),
            ioc: Some(700_000),
            ..fixed_price()
        };
        let gas = on_ethereum(spec).unwrap();
        assert!(!gas.on_monad);
        assert_eq!(
            gas.limits,
            VenueGas::Pendle(PendleGas {
                cancel: 65_000,
                cancel_extra: 32_000,
                ioc: 700_000,
            })
        );

        let pool = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C";
        resolve_one(pool, fixed_price(), mon_base).unwrap();
        for (instrument, spec) in [
            // Neither a PT nor a YT prices MON.
            (pool, GasSpec::default()),
            // A pool has no orders to cancel, and only KURU2 packs calls.
            (
                pool,
                GasSpec {
                    cancel: Some(1),
                    ..fixed_price()
                },
            ),
            (
                LOB,
                GasSpec {
                    packed_base: Some(1),
                    ..fixed_price()
                },
            ),
            (
                "KURU2.MONUSDC",
                GasSpec {
                    cancel: Some(1),
                    ..fixed_price()
                },
            ),
            ("PENDLELOB.12345.PT_X_28JAN2027_9BF15C", fixed_price()),
        ] {
            assert!(resolve_one(instrument, spec, mon_base).is_err());
        }
    }

    #[test]
    fn crystal_and_uniswap_pay_for_every_request() {
        let ioc = || OrderRequest::Submit(submit(true));
        let requests = || {
            [
                OrderRequest::Submit(submit(false)),
                OrderRequest::Replace(ReplaceOrderRequest {
                    cancel: cancel(),
                    submit: submit(false),
                }),
                OrderRequest::Cancel(cancel()),
                ioc(),
            ]
        };
        // Crystal's own mark prices MON, as on KURU2.
        let crystal = resolve_one("CRYSTAL.MONUSDC", GasSpec::default(), mon_base).unwrap();
        assert_eq!(
            crystal.limits()(&requests()),
            [350_000, 350_000, 250_000, 900_000]
        );
        assert_eq!(crystal.fill_limit(), None);

        let monad = resolve_one("UNIV4.143.MONUSDC_500", fixed_price(), mon_base).unwrap();
        assert!(monad.on_monad);
        assert_eq!(
            monad.limits()(&requests()),
            [650_000, 650_000, 400_000, 600_000]
        );
        assert_eq!(monad.fill_limit(), Some(400_000));

        let spec = GasSpec {
            base_fee_gwei: Some(0.1),
            cancel: Some(130_000),
            ..fixed_price()
        };
        let ethereum = resolve_one("UNIV3.1.WETHUSDC_500", spec, eth_base).unwrap();
        assert!(!ethereum.on_monad);
        assert_eq!(
            ethereum.limits()(&requests()),
            [270_000, 290_000, 130_000, 120_000]
        );
        assert_eq!(ethereum.fill_limit(), Some(130_000));
        assert!(resolve_one("UNIV4.143.MONUSDC_500", GasSpec::default(), mon_base).is_err());
    }

    fn point(start_ns: Timestamp, base_fee_gwei: f64, native_price: Option<f64>) -> GasPricePoint {
        GasPricePoint {
            start_ns,
            base_fee_gwei,
            native_price,
        }
    }

    #[test]
    fn changing_prices_apply_from_their_start() {
        let spec = GasSpec {
            priority_fee_gwei: Some(1.0),
            prices: vec![point(0, 1.0, Some(3000.0)), point(2_000, 4.0, Some(2000.0))],
            ..GasSpec::default()
        };
        let gas = resolve_one(ETHEREUM_LOB, spec, eth_base).unwrap();
        assert_eq!(gas.native_price, NativePrice::Metered);
        let prices = gas.prices().unwrap();
        for (timestamp, gwei, token) in [
            (1_000, 2.0, 3000.0),
            (1_999, 2.0, 3000.0),
            (2_000, 5.0, 2000.0),
        ] {
            let price = prices(timestamp);
            assert!((price.native / (gwei * 1e-9) - 1.0).abs() < 1e-12);
            assert!((price.quote / (gwei * 1e-9 * token) - 1.0).abs() < 1e-12);
        }
        // A fixed price is applied to the total instead.
        let fixed = resolve_one(LOB, fixed_price(), mon_base).unwrap();
        assert!(fixed.prices().is_none());
    }

    #[test]
    fn prices_that_leave_a_gap_or_contradict_are_refused() {
        let token = Some(3000.0);
        for (prices, extra, message) in [
            (
                vec![point(START + 1, 1.0, token)],
                GasSpec::default(),
                "must start by",
            ),
            (
                vec![point(0, 1.0, token), point(0, 2.0, token)],
                GasSpec::default(),
                "in order",
            ),
            (
                vec![point(0, 1.0, token), point(5, 2.0, None)],
                GasSpec::default(),
                "in every entry",
            ),
            (
                vec![point(0, -1.0, token)],
                GasSpec::default(),
                "not negative",
            ),
            (
                vec![point(0, 1.0, Some(0.0))],
                GasSpec::default(),
                "must be positive",
            ),
            (vec![point(0, 1.0, token)], fixed_price(), "only one of"),
            (
                vec![point(0, 1.0, None)],
                GasSpec::default(),
                "nothing says",
            ),
            (
                vec![point(0, 1.0, token)],
                GasSpec {
                    base_fee_gwei: Some(1.0),
                    ..GasSpec::default()
                },
                "not both",
            ),
        ] {
            let error = resolve_one(ETHEREUM_LOB, GasSpec { prices, ..extra }, eth_base)
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{error}");
        }
    }
}
