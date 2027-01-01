//! Single-instrument target positions with adverse slippage at the next open.
//! A candle has no queue, spread or ordering of the high and low.

use monte_core::{Candle, fees::valid_fee_bps};

pub struct CandleSimulator {
    slippage: f64,
    taker_fee: f64,
    max_participation: f64,
    pending_quantity: f64,
    position: f64,
    previous_close: Option<f64>,
    quote_pnl: f64,
}

#[derive(Debug)]
pub struct CandleResult {
    pub fill_quantity: f64,
    pub fill_price: Option<f64>,
    pub fee_quote: f64,
    pub slippage_quote: f64,
    pub position: f64,
    pub quote_pnl: f64,
}

impl CandleSimulator {
    pub fn new(
        slippage_bps: f64,
        taker_fee_bps: f64,
        max_participation: f64,
    ) -> Result<Self, &'static str> {
        if !(0.0..10_000.0).contains(&slippage_bps) {
            return Err("slippage_bps must be in [0, 10000)");
        }
        if !valid_fee_bps(taker_fee_bps) {
            return Err("invalid taker_fee_bps");
        }
        if !(max_participation > 0.0 && max_participation <= 1.0) {
            return Err("max_participation must be in (0, 1]");
        }
        Ok(Self {
            slippage: (slippage_bps / 10_000.0) + 0.0,
            taker_fee: (taker_fee_bps / 10_000.0) + 0.0,
            max_participation,
            pending_quantity: 0.0,
            position: 0.0,
            previous_close: None,
            quote_pnl: 0.0,
        })
    }

    /// Fill the quantity fixed at the preceding close using the venue's
    /// reported open, which can differ from the first trade. Zero volume
    /// prevents a fill. Positive volume only affects the next decision's size.
    pub fn on_candle(
        &mut self,
        candle: &Candle,
        target_at_close: Option<f64>,
    ) -> Result<CandleResult, &'static str> {
        if !(candle.open.is_finite()
            && candle.open > 0.0
            && candle.close.is_finite()
            && candle.close > 0.0
            && candle.volume.is_finite()
            && candle.volume >= 0.0)
        {
            return Err("invalid candle");
        }
        let quantity = if candle.volume > 0.0 && self.pending_quantity != 0.0 {
            self.pending_quantity
        } else {
            0.0
        };
        let (fill_price, fee_quote, slippage_quote) = if quantity != 0.0 {
            let price = candle.open * (1.0 + quantity.signum() * self.slippage);
            let fee_quote = quantity.abs() * price * self.taker_fee;
            let slippage_quote = quantity.abs() * candle.open * self.slippage;
            if !price.is_finite() || !fee_quote.is_finite() || !slippage_quote.is_finite() {
                return Err("non-finite candle simulation result");
            }
            (Some(price), fee_quote + 0.0, slippage_quote + 0.0)
        } else {
            (None, 0.0, 0.0)
        };
        // Only the position carried overnight earns the gap to the next open.
        let mut next_pnl = self.quote_pnl;
        if let Some(previous) = self.previous_close {
            next_pnl += self.position * (candle.open - previous);
        }
        let next_position = self.position + quantity;
        next_pnl += next_position * (candle.close - candle.open) - slippage_quote - fee_quote;
        if !next_pnl.is_finite() || !next_position.is_finite() {
            return Err("non-finite candle simulation result");
        }
        let cap = self.max_participation * candle.volume;
        let next_pending = match target_at_close {
            None => 0.0,
            Some(target) if target.is_finite() => (target - next_position).clamp(-cap, cap),
            Some(_) => return Err("non-finite target position"),
        };
        self.position = next_position;
        self.quote_pnl = next_pnl;
        self.previous_close = Some(candle.close);
        self.pending_quantity = next_pending;
        Ok(CandleResult {
            fill_quantity: quantity,
            fill_price,
            fee_quote,
            slippage_quote,
            position: self.position,
            quote_pnl: self.quote_pnl,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(open: f64, close: f64, volume: f64) -> Candle {
        Candle {
            start_ns: 0,
            open,
            high: open.max(close),
            low: open.min(close),
            close,
            volume,
        }
    }

    #[test]
    fn delayed_reversal_pays_both_costs_and_carries_the_gap() {
        let mut sim = CandleSimulator::new(100., 10., 0.1).unwrap();
        let first = sim.on_candle(&bar(50., 60., 10.), Some(4.)).unwrap();
        assert_eq!(first.fill_price, None);
        assert_eq!(first.quote_pnl, 0.);
        let buy = sim.on_candle(&bar(100., 110., 50.), Some(-1.)).unwrap();
        assert_eq!(buy.fill_price, Some(101.));
        assert_eq!(buy.position, 1.);
        assert!((buy.quote_pnl - 8.899).abs() < 1e-12);
        let sell = sim.on_candle(&bar(120., 100., 1.), None).unwrap();
        assert_eq!(sell.fill_quantity, -2.);
        assert_eq!(sell.position, -1.);
        assert_eq!(sell.fill_price, Some(118.8));
        assert!((sell.quote_pnl - (8.899 + 10. + 20. - 2.4 - 0.2376)).abs() < 1e-12);
        let hold = sim.on_candle(&bar(80., 70., 50.), Some(0.)).unwrap();
        assert_eq!(hold.fill_price, None);
        assert_eq!(hold.position, -1.);
        assert!((hold.quote_pnl - sell.quote_pnl - 30.).abs() < 1e-12);
    }

    #[test]
    fn empty_intervals_have_no_fill_and_supply_no_capacity() {
        let mut sim = CandleSimulator::new(0., 0., 1.).unwrap();
        for volume in [3., 0., 3.] {
            let result = sim.on_candle(&bar(100., 100., volume), Some(-1.)).unwrap();
            assert_eq!(result.position, 0.);
            assert_eq!(result.fill_quantity.to_string(), "0");
        }
        assert!(CandleSimulator::new(-1., 0., 1.).is_err());
        assert!(CandleSimulator::new(0., 100., 1.).is_err());
        assert!(CandleSimulator::new(0., 0., 1.1).is_err());
    }

    #[test]
    fn negative_fee_rebate_avoids_negative_zero_on_non_fill_bars() {
        let mut sim = CandleSimulator::new(-0.0, -5.0, 1.0).unwrap();
        let first = sim.on_candle(&bar(100.0, 100.0, 10.0), Some(2.0)).unwrap();
        assert_eq!(first.fill_price, None);
        assert_eq!(first.fee_quote.to_string(), "0");
        assert_eq!(first.slippage_quote.to_string(), "0");
        let second = sim.on_candle(&bar(100.0, 100.0, 10.0), None).unwrap();
        assert_eq!(second.fill_price, Some(100.0));
        assert!((second.fee_quote + 0.1).abs() < 1e-12);
        assert!((second.quote_pnl - 0.1).abs() < 1e-12);
    }

    #[test]
    fn invalid_inputs_do_not_panic_or_mutate_state() {
        let mut sim = CandleSimulator::new(0.0, 0.0, 1.0).unwrap();
        sim.on_candle(&bar(100.0, 100.0, 10.0), Some(1.0)).unwrap();
        for bad in [
            bar(100.0, 100.0, -1.0),
            bar(100.0, 100.0, f64::NAN),
            bar(0.0, 100.0, 10.0),
            bar(100.0, -5.0, 10.0),
        ] {
            assert!(sim.on_candle(&bad, Some(1.0)).is_err());
        }
        assert!(
            sim.on_candle(&bar(100.0, 110.0, 10.0), Some(f64::NAN))
                .is_err()
        );
        let ok = sim.on_candle(&bar(100.0, 110.0, 10.0), None).unwrap();
        assert_eq!(ok.fill_quantity, 1.0);
        assert_eq!(ok.position, 1.0);
        assert_eq!(ok.quote_pnl, 10.0);
    }
}
