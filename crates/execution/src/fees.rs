use crate::FillLiquidity;
use monte_core::fees::{MAX_FEE_BPS, valid_fee_bps};

/// Maker and taker fees in basis points of a fill's notional (2.5 is
/// 0.025%). Negative is a rebate.
///
/// Fields are private so callers cannot accidentally multiply notional by a
/// raw basis-point value instead of dividing by 10,000 via [`Self::fee_quote`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FeeBps {
    maker: f64,
    taker: f64,
    pool_input_fee: bool,
}

impl FeeBps {
    pub const ZERO: Self = Self {
        maker: 0.0,
        taker: 0.0,
        pool_input_fee: false,
    };

    /// Construct a validated `FeeBps` from maker and taker rates in basis points.
    pub fn new(maker: f64, taker: f64) -> Result<Self, String> {
        if !valid_fee_bps(maker) {
            return Err(format!(
                "maker fee must be in bps, finite and below {MAX_FEE_BPS} in magnitude, not {maker}"
            ));
        }
        if !valid_fee_bps(taker) {
            return Err(format!(
                "taker fee must be in bps, finite and below {MAX_FEE_BPS} in magnitude, not {taker}"
            ));
        }
        Ok(Self {
            maker,
            taker,
            pool_input_fee: false,
        })
    }

    /// Construct a compile-time constant `FeeBps`, panicking at compile time
    /// if either side is non-finite or >= [`MAX_FEE_BPS`] in magnitude.
    pub const fn from_const_bps(maker: f64, taker: f64) -> Self {
        assert!(maker.is_finite() && maker.abs() < MAX_FEE_BPS);
        assert!(taker.is_finite() && taker.abs() < MAX_FEE_BPS);
        Self {
            maker,
            taker,
            pool_input_fee: false,
        }
    }

    /// Use the recorded directional input fee for takers on a CLMM pool. Explicit
    /// overrides remain flat basis points of pre-fee quote notional.
    pub fn with_pool_input_fee(mut self) -> Self {
        self.pool_input_fee = true;
        self
    }

    pub fn uses_pool_input_fee(self) -> bool {
        self.pool_input_fee
    }

    pub const fn maker_bps(self) -> f64 {
        self.maker
    }

    pub const fn taker_bps(self) -> f64 {
        self.taker
    }

    /// The fee, in quote, of a fill of `notional` quote: the maker fee for a
    /// passive fill, the taker fee otherwise, since an unknown side most
    /// likely took.
    pub fn fee_quote(self, liquidity: FillLiquidity, notional: f64) -> f64 {
        let bps = match liquidity {
            FillLiquidity::Passive => self.maker,
            FillLiquidity::Aggressive | FillLiquidity::Unknown => self.taker,
        };
        notional * bps / 10_000.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fill_pays_its_side_s_fee_on_its_notional() {
        let fees = FeeBps::new(-0.5, 2.5).unwrap();
        assert_eq!(fees.fee_quote(FillLiquidity::Passive, 10_000.0), -0.5);
        assert_eq!(fees.fee_quote(FillLiquidity::Aggressive, 10_000.0), 2.5);
        assert_eq!(fees.fee_quote(FillLiquidity::Unknown, 10_000.0), 2.5);
    }

    #[test]
    fn rejects_non_finite_or_out_of_range_fee_bps() {
        assert!(FeeBps::new(100.0, 1.0).is_err());
        assert!(FeeBps::new(1.0, -100.0).is_err());
        assert!(FeeBps::new(f64::NAN, 1.0).is_err());
        assert!(FeeBps::new(1.0, f64::INFINITY).is_err());
    }
}
