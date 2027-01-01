//! Fixed-point price and contract-quantity arithmetic for Kalshi.
//!
//! Kalshi represents:
//! - **Prices** as fixed-point dollar strings with up to 4 decimal places
//!   (`0.0001` = 1 ten-thousandth of a dollar = 1 `PRICE_SCALE` unit).
//! - **Contract quantities** as fixed-point strings with up to 2 decimal places
//!   (`0.01` = 1 hundredth of a contract = 1 `QTY_SCALE` unit).
//!
//! Event markets use tapered or uniform `price_ranges` bands strictly within
//! `($0.0000, $1.0000)`. Perp/margin markets use a uniform `tick_size` and
//! positive prices.

use super::{KalshiCategory, MarketDefinition, PriceRange};
use monte_execution::RejectReason;

pub const PRICE_SCALE: i64 = 10_000;
pub const QTY_SCALE: i64 = 100;

/// Parsed fixed-point price range band in `1e-4` dollar units.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PriceBandTicks {
    pub start_ticks: i64,
    pub end_ticks: i64,
    pub step_ticks: i64,
}

/// Validated pricing and sizing rules for one Kalshi market.
#[derive(Clone, Debug, PartialEq)]
pub struct KalshiMarketRules {
    pub category: KalshiCategory,
    pub ticker: String,
    /// Base units per wire contract (`1.0` for events; `contract_size` for perps).
    pub contract_size: f64,
    /// Finest wire tick size in `1e-4` dollar units (e.g. `100` for `$0.01`, `1` for `$0.0001`).
    pub min_tick_ticks: i64,
    /// Explicit price bands for event markets (empty for uniform perp markets).
    pub price_bands: Vec<PriceBandTicks>,
    /// Minimum wire order quantity in hundredths of a contract (`100` = 1.00 contract).
    pub min_qty_lots: u64,
    /// Wire lot step in hundredths of a contract (`1` for fractional, `100` for whole).
    pub qty_step_lots: u64,
    pub fractional_trading_enabled: bool,
    pub exchange_index: Option<i32>,
    pub market_version: Option<i32>,
}

impl KalshiMarketRules {
    pub fn from_definition(def: &MarketDefinition) -> Result<Self, String> {
        let contract_size = def.contract_size_f64()?;
        let mut price_bands = Vec::with_capacity(def.price_ranges.len());
        let mut min_step: Option<i64> = None;
        for range in &def.price_ranges {
            let band = parse_price_band(range)?;
            min_step = Some(min_step.map_or(band.step_ticks, |m| m.min(band.step_ticks)));
            price_bands.push(band);
        }
        let tick_from_field = parse_price_ticks(&def.tick_size)
            .map_err(|e| format!("invalid tick_size {:?}: {e}", def.tick_size))?;
        let min_tick_ticks = min_step.unwrap_or(tick_from_field).min(tick_from_field);
        if min_tick_ticks <= 0 {
            return Err(format!(
                "Kalshi tick_size must be > 0, got {}",
                def.tick_size
            ));
        }

        let qty_step_lots = if def.fractional_trading_enabled {
            1
        } else {
            QTY_SCALE as u64
        };
        let min_qty_lots = parse_qty_lots(&def.min_order_size)
            .map_err(|e| format!("invalid min_order_size {:?}: {e}", def.min_order_size))?;
        if min_qty_lots == 0 {
            return Err(format!(
                "Kalshi min_order_size must be > 0, got {}",
                def.min_order_size
            ));
        }
        Ok(Self {
            category: def.category,
            ticker: def.ticker.clone(),
            contract_size,
            min_tick_ticks,
            price_bands,
            min_qty_lots,
            qty_step_lots,
            fractional_trading_enabled: def.fractional_trading_enabled,
            exchange_index: def.exchange_index,
            market_version: def.market_version,
        })
    }

    /// Convert a Kalshi wire contract price (`$/contract`) to base-unit price (`$/base`).
    pub fn wire_price_to_base(&self, wire_price: f64) -> f64 {
        wire_price / self.contract_size
    }

    /// Convert a Kalshi wire contract count to base-unit quantity (`contracts * contract_size`).
    pub fn wire_qty_to_base(&self, wire_qty: f64) -> f64 {
        wire_qty * self.contract_size
    }

    /// Validate a base-unit price (`$/base`) against this market's wire tick
    /// grid and range, returning exact `1e-4` dollar wire ticks.
    pub fn validate_price(&self, price: f64) -> Result<i64, RejectReason> {
        if !price.is_finite() || price <= 0.0 {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} must be finite and > 0"
            )));
        }
        let wire_price = price * self.contract_size;
        let scaled = wire_price * (PRICE_SCALE as f64);
        let ticks = scaled.round() as i64;
        if (scaled - ticks as f64).abs() > 1e-4 {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} (wire {wire_price}) exceeds 4-decimal Kalshi precision"
            )));
        }
        match self.category {
            KalshiCategory::Event => {
                if ticks <= 0 || ticks >= PRICE_SCALE {
                    return Err(RejectReason::InvalidPrice(format!(
                        "event price {} must be strictly within ($0, $1)",
                        format_price_ticks(ticks)
                    )));
                }
                if !self.price_bands.is_empty() {
                    let on_band = self.price_bands.iter().any(|b| {
                        ticks >= b.start_ticks
                            && ticks <= b.end_ticks
                            && (ticks - b.start_ticks) % b.step_ticks == 0
                    });
                    if !on_band {
                        return Err(RejectReason::InvalidPrice(format!(
                            "event price {} is not on market {} price_ranges grid",
                            format_price_ticks(ticks),
                            self.ticker
                        )));
                    }
                } else if ticks % self.min_tick_ticks != 0 {
                    return Err(RejectReason::InvalidPrice(format!(
                        "event price {} is not aligned to tick {}",
                        format_price_ticks(ticks),
                        format_price_ticks(self.min_tick_ticks)
                    )));
                }
            }
            KalshiCategory::Perp => {
                if ticks <= 0 || ticks % self.min_tick_ticks != 0 {
                    return Err(RejectReason::InvalidPrice(format!(
                        "perp price {price} (wire {}) is not aligned to wire tick {}",
                        format_price_ticks(ticks),
                        format_price_ticks(self.min_tick_ticks)
                    )));
                }
            }
        }
        Ok(ticks)
    }

    /// Validate a base-unit quantity against this market's wire lot step and
    /// minimum quantity, returning exact hundredths of a wire contract.
    pub fn validate_qty(&self, quantity: f64) -> Result<u64, RejectReason> {
        if !quantity.is_finite() || quantity <= 0.0 {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} must be finite and > 0"
            )));
        }
        let wire_qty = quantity / self.contract_size;
        let scaled = wire_qty * (QTY_SCALE as f64);
        let lots = scaled.round() as u64;
        if (scaled - lots as f64).abs() > 1e-4 || lots == 0 {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} (wire {wire_qty}) exceeds 2-decimal Kalshi precision"
            )));
        }
        if !lots.is_multiple_of(self.qty_step_lots) {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} (wire {}) is not a multiple of wire step {} on {}",
                format_qty_lots(lots),
                format_qty_lots(self.qty_step_lots),
                self.ticker
            )));
        }
        if lots < self.min_qty_lots {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} (wire {}) is below wire minimum {} on {}",
                format_qty_lots(lots),
                format_qty_lots(self.min_qty_lots),
                self.ticker
            )));
        }
        Ok(lots)
    }

    /// Check whether a configured base-unit `tick_size` matches this market's
    /// wire tick grid (`configured_tick * contract_size`).
    pub fn matches_configured_tick(&self, configured_tick: f64) -> bool {
        if !configured_tick.is_finite() || configured_tick <= 0.0 {
            return false;
        }
        let wire_tick = configured_tick * self.contract_size;
        let scaled = wire_tick * (PRICE_SCALE as f64);
        let ticks = scaled.round() as i64;
        if (scaled - ticks as f64).abs() > 1e-4 || ticks <= 0 {
            return false;
        }
        if ticks == self.min_tick_ticks {
            return true;
        }
        self.price_bands.iter().any(|b| b.step_ticks == ticks)
    }
}

fn parse_price_band(range: &PriceRange) -> Result<PriceBandTicks, String> {
    let start_ticks = parse_price_ticks(&range.start)?;
    let end_ticks = parse_price_ticks(&range.end)?;
    let step_ticks = parse_price_ticks(&range.step)?;
    if step_ticks <= 0 || end_ticks < start_ticks {
        return Err(format!(
            "invalid Kalshi price range start={} end={} step={}",
            range.start, range.end, range.step
        ));
    }
    Ok(PriceBandTicks {
        start_ticks,
        end_ticks,
        step_ticks,
    })
}

/// Parse a fixed-point dollar string (up to 4 decimal places, e.g. `"0.5600"`)
/// into exact `1e-4` dollar ticks.
pub fn parse_price_ticks(raw: &str) -> Result<i64, String> {
    parse_fixed_i64(raw, 4)
}

/// Parse a non-negative fixed-point contract count string (up to 2 decimal
/// places, e.g. `"10.00"`) into exact `1e-2` contract lots.
pub fn parse_qty_lots(raw: &str) -> Result<u64, String> {
    let v = parse_fixed_i64(raw, 2)?;
    if v < 0 {
        return Err(format!("negative quantity {raw:?}"));
    }
    Ok(v as u64)
}

/// Parse a signed fixed-point contract count string (e.g. `"-54.00"` or `"10.50"`)
/// into exact `1e-2` contract lots.
pub fn parse_signed_qty_lots(raw: &str) -> Result<i64, String> {
    parse_fixed_i64(raw, 2)
}

/// Format `1e-4` dollar ticks as a 4-decimal Kalshi price string (`"0.5600"`).
pub fn format_price_ticks(ticks: i64) -> String {
    let neg = ticks < 0;
    let abs = ticks.unsigned_abs();
    let whole = abs / (PRICE_SCALE as u64);
    let frac = abs % (PRICE_SCALE as u64);
    if neg {
        format!("-{whole}.{frac:04}")
    } else {
        format!("{whole}.{frac:04}")
    }
}

/// Format `1e-2` contract lots as a 2-decimal Kalshi count string (`"10.00"`).
pub fn format_qty_lots(lots: u64) -> String {
    let whole = lots / (QTY_SCALE as u64);
    let frac = lots % (QTY_SCALE as u64);
    format!("{whole}.{frac:02}")
}

/// Convert `1e-4` dollar ticks to `f64` dollars.
#[inline]
pub fn ticks_to_dollars(ticks: i64) -> f64 {
    ticks as f64 / PRICE_SCALE as f64
}

/// Convert `1e-2` contract lots to `f64` contracts.
#[inline]
pub fn lots_to_contracts(lots: u64) -> f64 {
    lots as f64 / QTY_SCALE as f64
}

/// Convert signed `1e-2` contract lots to `f64` contracts.
#[inline]
pub fn signed_lots_to_contracts(lots: i128) -> f64 {
    lots as f64 / QTY_SCALE as f64
}

/// Parse an ASCII decimal string with up to `decimals` fractional digits into a
/// scaled `i64` without floating-point rounding error.
pub fn parse_fixed_i64(raw: &str, decimals: u32) -> Result<i64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("empty decimal string".to_owned());
    }
    let (neg, unsigned) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };
    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, f),
        None => (unsigned, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(format!("invalid decimal {raw:?}"));
    }
    let int_val: i64 = if int_part.is_empty() {
        0
    } else {
        int_part
            .parse::<i64>()
            .map_err(|_| format!("invalid integer part in {raw:?}"))?
    };
    let scale = 10_i64.pow(decimals);
    let mut frac_val: i64 = 0;
    let mut digits = 0_u32;
    for b in frac_part.bytes() {
        if !b.is_ascii_digit() {
            return Err(format!("invalid fractional digit in {raw:?}"));
        }
        if digits < decimals {
            frac_val = frac_val * 10 + i64::from(b - b'0');
            digits += 1;
        } else if b != b'0' {
            return Err(format!("decimal {raw:?} has more than {decimals} places"));
        }
    }
    while digits < decimals {
        frac_val *= 10;
        digits += 1;
    }
    let total = int_val
        .checked_mul(scale)
        .and_then(|v| v.checked_add(frac_val))
        .ok_or_else(|| format!("decimal overflow for {raw:?}"))?;
    Ok(if neg { -total } else { total })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tapered_event_def() -> MarketDefinition {
        MarketDefinition {
            schema_version: 1,
            instrument: "KALSHI.KXTEST".to_owned(),
            category: KalshiCategory::Event,
            ticker: "KXTEST".to_owned(),
            market_id: None,
            event_ticker: Some("KXTEST".to_owned()),
            kind: "prediction".to_owned(),
            quote: "USD".to_owned(),
            tick_size: "0.0010".to_owned(),
            price_ranges: vec![
                PriceRange {
                    start: "0.0000".to_owned(),
                    end: "0.1000".to_owned(),
                    step: "0.0010".to_owned(),
                },
                PriceRange {
                    start: "0.1000".to_owned(),
                    end: "0.9000".to_owned(),
                    step: "0.0100".to_owned(),
                },
                PriceRange {
                    start: "0.9000".to_owned(),
                    end: "1.0000".to_owned(),
                    step: "0.0010".to_owned(),
                },
            ],
            fractional_trading_enabled: false,
            min_order_size: "1.00".to_owned(),
            contract_size: None,
            underlying_multiplier: None,
            exchange_index: Some(0),
            market_version: None,
        }
    }

    #[test]
    fn validates_tapered_event_price_bands() {
        let rules = KalshiMarketRules::from_definition(&tapered_event_def()).unwrap();
        assert_eq!(rules.validate_price(0.055).unwrap(), 550);
        assert_eq!(rules.validate_price(0.56).unwrap(), 5600);
        assert_eq!(rules.validate_price(0.955).unwrap(), 9550);
        // 0.565 is off-grid in the [0.10, 0.90] cent band
        assert!(matches!(
            rules.validate_price(0.565),
            Err(RejectReason::InvalidPrice(_))
        ));
        // Boundary 0.0 and 1.0 are invalid for event contracts
        assert!(matches!(
            rules.validate_price(0.0),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            rules.validate_price(1.0),
            Err(RejectReason::InvalidPrice(_))
        ));
    }

    #[test]
    fn validates_whole_vs_fractional_quantities() {
        let mut def = tapered_event_def();
        let whole = KalshiMarketRules::from_definition(&def).unwrap();
        assert_eq!(whole.validate_qty(5.0).unwrap(), 500);
        assert!(matches!(
            whole.validate_qty(1.5),
            Err(RejectReason::InvalidSize(_))
        ));

        def.fractional_trading_enabled = true;
        def.min_order_size = "0.01".to_owned();
        let frac = KalshiMarketRules::from_definition(&def).unwrap();
        assert_eq!(frac.validate_qty(1.55).unwrap(), 155);
        assert_eq!(format_qty_lots(155), "1.55");
    }

    #[test]
    fn formats_and_parses_fixed_point_without_float_drift() {
        assert_eq!(parse_price_ticks("0.5600").unwrap(), 5600);
        assert_eq!(parse_price_ticks("0.01").unwrap(), 100);
        assert_eq!(format_price_ticks(5600), "0.5600");
        assert_eq!(parse_signed_qty_lots("-54.00").unwrap(), -5400);
        assert_eq!(parse_signed_qty_lots("12.34").unwrap(), 1234);
    }

    #[test]
    fn scales_perp_prices_quantities_and_ticks_by_contract_size() {
        let btc = MarketDefinition {
            schema_version: 1,
            instrument: "KALSHI.PERP.BTCUSDP".to_owned(),
            category: KalshiCategory::Perp,
            ticker: "KXBTCPERP".to_owned(),
            market_id: None,
            event_ticker: None,
            kind: "perp".to_owned(),
            quote: "USD".to_owned(),
            tick_size: "0.0001".to_owned(),
            price_ranges: Vec::new(),
            fractional_trading_enabled: false,
            min_order_size: "1.00".to_owned(),
            contract_size: Some("0.000100".to_owned()),
            underlying_multiplier: Some("1.000000".to_owned()),
            exchange_index: Some(0),
            market_version: Some(1),
        };
        let rules = KalshiMarketRules::from_definition(&btc).unwrap();
        assert!(rules.matches_configured_tick(1.0));
        assert!(!rules.matches_configured_tick(0.0001));
        assert_eq!(rules.validate_price(44_945.0).unwrap(), 44_945);
        assert_eq!(format_price_ticks(44_945), "4.4945");
        assert!((rules.wire_price_to_base(4.4945) - 44_945.0).abs() < 1e-9);
        assert_eq!(rules.validate_qty(0.0237).unwrap(), 23_700);
        assert_eq!(format_qty_lots(23_700), "237.00");
        assert!((rules.wire_qty_to_base(237.0) - 0.0237).abs() < 1e-12);

        let aapl = MarketDefinition {
            instrument: "KALSHI.PERP.AAPLUSDP".to_owned(),
            ticker: "KXAAPLPERP".to_owned(),
            fractional_trading_enabled: true,
            min_order_size: "0.01".to_owned(),
            contract_size: Some("0.020000".to_owned()),
            ..btc
        };
        let aapl_rules = KalshiMarketRules::from_definition(&aapl).unwrap();
        assert!(aapl_rules.matches_configured_tick(0.005));
        assert_eq!(aapl_rules.validate_price(329.15).unwrap(), 65_830);
        assert_eq!(format_price_ticks(65_830), "6.5830");
        assert_eq!(aapl_rules.validate_qty(10.0).unwrap(), 50_000);
        assert_eq!(format_qty_lots(50_000), "500.00");
    }
}
