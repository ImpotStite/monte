//! Price and size conversions for one OKX instrument (spot or perpetual swap).
//!
//! Strategy prices are in quote per base; strategy quantities are always in
//! **base units** (OKX market data already scales swap contract sizes by
//! `ctVal`).
//!
//! On the wire:
//! - Prices are multiples of `tickSz`.
//! - Spot sizes are in base units, multiples of `lotSz`, at least `minSz`.
//! - Swap sizes are in **contracts** (`quantity / ctVal`), multiples of
//!   `lotSz`, at least `minSz`.
//!
//! Internally, `OrderUnits` counts sizes in integer **lots** (units of `lotSz`
//! on the wire, i.e., `lotSz * ctVal` base units), so fills and remaining
//! quantities add up with no floating-point drift.

use super::{Instrument, MarketDefinition, MarketKind};
use crate::units::DecimalStep;
use monte_execution::RejectReason;

/// How close a floating-point price or size must be to a whole multiple of
/// `tickSz` / `lotSz` to count as on-grid.
const GRID_TOLERANCE: f64 = 1e-6;

/// Price and size rules for one OKX instrument.
#[derive(Clone, Debug)]
pub struct OrderUnits {
    inst_id: String,
    inst_id_code: u64,
    kind: MarketKind,
    base: String,
    quote: String,
    tick: DecimalStep,
    lot: DecimalStep,
    /// Minimum wire size in lots (`ceil(minSz / lotSz)`, at least 1).
    min_lots: u64,
    /// Base units per wire unit: `1.0` for spot, `ctVal` for swap.
    contract_value: f64,
    /// Maximum leverage allowed by OKX (`lever`), present on swaps.
    max_leverage: Option<u32>,
}

impl OrderUnits {
    pub fn from_instrument(
        definition: &MarketDefinition,
        instrument: &Instrument,
    ) -> Result<Self, String> {
        let tick = DecimalStep::parse(&definition.tick_size, "OKX", "tickSz")?;
        let lot = DecimalStep::parse(&definition.lot_size, "OKX", "lotSz")?;
        let contract_value = definition.quantity_multiplier()?;
        let inst_id_code = instrument
            .inst_id_code
            .ok_or_else(|| format!("OKX {} has no instIdCode", definition.inst_id))?;
        let min_lots = if instrument.min_sz.trim().is_empty() {
            1
        } else {
            let parsed = lot
                .parse_units_ceil(&instrument.min_sz)
                .map_err(|e| format!("invalid OKX minSz {:?}: {e}", instrument.min_sz))?;
            if parsed == 0 {
                return Err(format!("invalid OKX minSz {:?}", instrument.min_sz));
            }
            parsed
        };
        let max_leverage = if definition.kind == MarketKind::Perp {
            let trimmed = instrument.lever.trim();
            if trimmed.is_empty() {
                None
            } else {
                let parsed = trimmed
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite() && *v >= 1.0)
                    .ok_or_else(|| format!("invalid OKX lever {:?}", instrument.lever))?;
                Some(parsed.floor() as u32)
            }
        } else {
            None
        };
        Ok(Self {
            inst_id: definition.inst_id.clone(),
            inst_id_code,
            kind: definition.kind,
            base: definition.base.clone(),
            quote: definition.quote.clone(),
            tick,
            lot,
            min_lots,
            contract_value,
            max_leverage,
        })
    }

    pub fn inst_id(&self) -> &str {
        &self.inst_id
    }

    pub fn inst_id_code(&self) -> u64 {
        self.inst_id_code
    }

    pub fn kind(&self) -> MarketKind {
        self.kind
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn quote(&self) -> &str {
        &self.quote
    }

    pub fn max_leverage(&self) -> Option<u32> {
        self.max_leverage
    }

    /// Base units per single lot (`lotSz * ctVal`).
    pub fn base_lot_step(&self) -> f64 {
        self.lot.value() * self.contract_value
    }

    /// Minimum order quantity in base units (`min_lots * lotSz * ctVal`).
    pub fn min_base_quantity(&self) -> f64 {
        self.min_lots as f64 * self.base_lot_step()
    }

    /// Check that the configured `tick_size` is a positive whole multiple of
    /// OKX's `tickSz`.
    pub fn check_tick_size(&self, tick_size: f64) -> Result<(), String> {
        if !tick_size.is_finite() || tick_size <= 0.0 {
            return Err(format!("tick_size {tick_size} must be positive"));
        }
        grid_count(tick_size, self.tick.value()).ok_or_else(|| {
            format!(
                "configured tick_size {tick_size} is not a multiple of OKX {} tickSz {}",
                self.inst_id,
                self.tick.value()
            )
        })?;
        Ok(())
    }

    /// Validate and format a strategy price onto OKX's `tickSz` grid.
    pub fn format_price(&self, price: f64) -> Result<String, RejectReason> {
        if !price.is_finite() || price <= 0.0 {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} must be positive"
            )));
        }
        let ticks = grid_count(price, self.tick.value()).ok_or_else(|| {
            RejectReason::InvalidPrice(format!(
                "price {price} is not a multiple of OKX {} tickSz {}",
                self.inst_id,
                self.tick.value()
            ))
        })?;
        Ok(self.tick.format_units(ticks))
    }

    /// Convert a strategy base quantity into integer lots and the wire `sz`
    /// string, enforcing both `lotSz` grid alignment and `minSz`.
    pub fn size_to_lots(&self, base_quantity: f64) -> Result<(u64, String), RejectReason> {
        if !base_quantity.is_finite() || base_quantity <= 0.0 {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {base_quantity} must be positive"
            )));
        }
        let step = self.base_lot_step();
        let lots = grid_count(base_quantity, step).ok_or_else(|| {
            RejectReason::InvalidSize(format!(
                "quantity {base_quantity} is not a multiple of OKX {} lot step {step}",
                self.inst_id
            ))
        })?;
        if lots < self.min_lots {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {base_quantity} is below OKX {} minimum {}",
                self.inst_id,
                self.min_base_quantity()
            )));
        }
        Ok((lots, self.format_lots(lots)))
    }

    /// Format `lots` as a wire `sz` string (base for spot, contracts for swap).
    pub fn format_lots(&self, lots: u64) -> String {
        self.lot.format_units(lots)
    }

    /// Convert `lots` to strategy base quantity (`f64`).
    pub fn lots_to_base(&self, lots: u64) -> f64 {
        lots as f64 * self.base_lot_step()
    }

    /// Convert signed `lots` to strategy base position (`f64`).
    pub fn signed_lots_to_base(&self, lots: i128) -> f64 {
        lots as f64 * self.base_lot_step()
    }

    /// Parse a wire `sz` / `fillSz` / `accFillSz` string into integer lots.
    pub fn parse_wire_lots(&self, text: &str) -> Result<u64, String> {
        self.lot.parse_units(text)
    }

    /// Parse a wire `pos` string (for SWAP) into signed integer lots.
    pub fn parse_wire_signed_lots(&self, text: &str) -> Result<i128, String> {
        self.lot.parse_signed_units(text)
    }
}

/// Exact positive whole multiple of `step` for `value`, or `None` if off-grid
/// or out of `u64` range.
fn grid_count(value: f64, step: f64) -> Option<u64> {
    let count = value / step;
    let nearest = count.round();
    let tol = (count.abs() * 1e-9).max(GRID_TOLERANCE);
    if nearest < 1.0 || nearest > u64::MAX as f64 || (count - nearest).abs() > tol {
        return None;
    }
    Some(nearest as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::okx::{MarketId, resolve};
    use serde_json::json;
    use std::collections::BTreeMap;

    fn sample_units(inst_id: &str) -> OrderUnits {
        let swap = |id: &str, ct_val: &str, ccy: &str, tick: &str, lot: &str, min: &str| {
            serde_json::from_value::<Instrument>(json!({
                "instType": "SWAP", "instId": id, "instIdCode": 1, "ctType": "linear",
                "ctVal": ct_val, "ctMult": "1", "ctValCcy": ccy, "settleCcy": "USDT",
                "tickSz": tick, "lotSz": lot, "minSz": min, "lever": "50"
            }))
            .unwrap()
        };
        let spot = |id: &str, base: &str, tick: &str, lot: &str, min: &str| {
            serde_json::from_value::<Instrument>(json!({
                "instType": "SPOT", "instId": id, "instIdCode": 1, "baseCcy": base, "quoteCcy": "USDT",
                "tickSz": tick, "lotSz": lot, "minSz": min
            }))
            .unwrap()
        };
        let listed = BTreeMap::from([
            (
                MarketKind::Perp,
                vec![
                    swap("BTC-USDT-SWAP", "0.01", "BTC", "0.1", "0.01", "0.01"),
                    swap("MON-USDT-SWAP", "10", "MON", "0.00001", "1", "1"),
                ],
            ),
            (
                MarketKind::Spot,
                vec![
                    spot("BTC-USDT", "BTC", "0.1", "0.00000001", "0.00001"),
                    spot("MON-USDT", "MON", "0.00001", "0.1", "1"),
                ],
            ),
        ]);
        let def = resolve(
            &[MarketId {
                inst_id: inst_id.to_owned(),
            }],
            &listed,
        )
        .unwrap()
        .pop()
        .unwrap();
        let kind = MarketKind::of(inst_id);
        let inst = listed[&kind]
            .iter()
            .find(|i| i.inst_id == inst_id)
            .unwrap();
        OrderUnits::from_instrument(&def, inst).unwrap()
    }

    #[test]
    fn spot_price_and_size_conversions() {
        let units = sample_units("BTC-USDT");
        assert!(units.check_tick_size(0.1).is_ok());
        assert!(units.check_tick_size(1.0).is_ok());
        assert!(units.check_tick_size(0.05).is_err());

        assert_eq!(units.format_price(95000.1).unwrap(), "95000.1");
        assert_eq!(units.format_price(95000.0).unwrap(), "95000");
        assert!(matches!(
            units.format_price(95000.05),
            Err(RejectReason::InvalidPrice(_))
        ));

        // 0.001 BTC => 100_000 lots of 1e-8 => wire "0.001"
        let (lots, wire) = units.size_to_lots(0.001).unwrap();
        assert_eq!(lots, 100_000);
        assert_eq!(wire, "0.001");
        assert!((units.lots_to_base(lots) - 0.001).abs() < 1e-12);
        assert_eq!(units.parse_wire_lots("0.001").unwrap(), 100_000);

        // Exact minSz (0.00001 BTC = 1000 lots of 1e-8) is accepted, not
        // inflated to 1001 by float ceil().
        let (min_lots, min_wire) = units.size_to_lots(0.00001).unwrap();
        assert_eq!(min_lots, 1_000);
        assert_eq!(min_wire, "0.00001");
        assert!((units.min_base_quantity() - 0.00001).abs() < 1e-12);

        // Below minSz (0.00001 BTC) is refused
        assert!(matches!(
            units.size_to_lots(0.000001),
            Err(RejectReason::InvalidSize(_))
        ));
    }

    #[test]
    fn perp_contract_conversions_for_btc_and_mon() {
        // BTC-USDT-SWAP: ctVal=0.01 BTC, lotSz=0.01 contracts => 1 lot = 0.0001 BTC
        let btc = sample_units("BTC-USDT-SWAP");
        assert_eq!(btc.max_leverage(), Some(50));
        let (lots, wire) = btc.size_to_lots(0.0025).unwrap();
        assert_eq!(lots, 25);
        assert_eq!(wire, "0.25");
        assert!((btc.lots_to_base(lots) - 0.0025).abs() < 1e-12);
        assert_eq!(btc.parse_wire_signed_lots("-0.25").unwrap(), -25);
        assert!((btc.signed_lots_to_base(-25) + 0.0025).abs() < 1e-12);

        // MON-USDT-SWAP: ctVal=10 MON, lotSz=1 contract => 1 lot = 10 MON
        let mon = sample_units("MON-USDT-SWAP");
        let (lots, wire) = mon.size_to_lots(30.0).unwrap();
        assert_eq!(lots, 3);
        assert_eq!(wire, "3");
        assert!((mon.lots_to_base(lots) - 30.0).abs() < 1e-12);
        // 25 MON is off the 10-MON contract grid
        assert!(matches!(
            mon.size_to_lots(25.0),
            Err(RejectReason::InvalidSize(_))
        ));
    }
}
