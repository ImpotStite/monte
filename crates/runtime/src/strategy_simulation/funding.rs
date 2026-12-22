use anyhow::{Result, anyhow};
use monte_core::{InstrumentId, SignalId, Timestamp};
use monte_market_data::funding::{Schedule, Settlement};
use monte_signals::SignalSnapshot;
use std::collections::BTreeMap;

pub(super) fn next_deadline(funding: &Schedule, other: Option<Timestamp>) -> Option<Timestamp> {
    funding
        .keys()
        .next()
        .copied()
        .into_iter()
        .chain(other)
        .min()
}

// All instruments settling together contribute to one drawdown check.
pub(super) fn settle(
    engine: &mut monte_strategy::StrategyEngine,
    venue: &monte_simulator::MultiInstrumentOrderBookExchangeSimulator,
    rows: &[(InstrumentId, Settlement)],
    marks: &BTreeMap<SignalId, SignalSnapshot>,
) -> Result<()> {
    let mut payment = 0.0;
    for (id, row) in rows {
        let position = venue.venue_position(id, engine.strategy.position_for_instrument(id));
        if position == 0.0 || row.funding_rate == 0.0 {
            continue;
        }
        let price = row
            .reference_price
            .or_else(|| {
                let mark = marks.get(engine.pnl_mark_signals.get(id)?)?;
                mark.is_valid.then(|| mark.value.as_f64()).flatten()
            })
            .filter(|p| p.is_finite() && *p > 0.0)
            .ok_or_else(|| {
                anyhow!(
                    "missing valid funding reference price or PnL mark for {id} at {}",
                    row.timestamp_ns
                )
            })?;
        payment -= position * price * row.funding_rate;
    }
    anyhow::ensure!(
        (engine.strategy.state.funding_quote + payment).is_finite(),
        "nonfinite funding payment"
    );
    engine.strategy.state.apply_funding(payment);
    Ok(())
}
