//! Settled amounts and taker fee of a `PENDLELOB` fill, as `LimitMathCore.sol`
//! computes them.

use super::OrderBookExchangeSimulator;
use super::level_queue::QueueModel;
use super::pendle_lob::PendleLobKind;
use crate::util::opposite_side;
use monte_core::{Side, Timestamp};
use monte_execution::FillLiquidity;

const YEAR_NS: f64 = 365.0 * 86_400.0 * 1_000_000_000.0;
/// Units in one token of a 6-decimal market.
#[cfg(test)]
const UNITS_PER_TOKEN: f64 = 1e6;

/// Tolerance, in token units, for an amount that `f64` holds just off a whole
/// number of units.
fn slack(units: f64) -> f64 {
    1e-6 + 4.0 * f64::EPSILON * units
}

fn floor_units(amount: f64, units_per_token: f64) -> f64 {
    let units = amount * units_per_token;
    (units + slack(units)).floor() / units_per_token
}

/// The price at which `quantity` settles in whole token units, or `None` when
/// the contract would reject the fill (base quantity or settled quote below
/// one token unit).
///
/// The contract rounds down what the maker gets: the proceeds of a maker who
/// sells, the tokens of one who buys, who so pays up to a unit more for them.
fn whole_unit_price(maker: Side, price: f64, quantity: f64, units_per_token: f64) -> Option<f64> {
    if floor_units(quantity, units_per_token) <= 0.0 {
        return None;
    }
    let notional = price * quantity;
    let settled = match maker {
        Side::Sell => floor_units(notional, units_per_token),
        Side::Buy => {
            let units = notional * units_per_token;
            (units - slack(units)).ceil() / units_per_token
        }
    };
    // The contract refuses only a fill that moves zero units. Rounding can make
    // a small PT purchase settle at exactly 1.0, which it accepts.
    // `quantity` can be float noise below a whole number of units.
    let units = quantity * units_per_token;
    (settled > 0.0 && settled * units_per_token <= units + slack(units))
        .then_some((settled / quantity).min(1.0))
}

/// `fee` in whole token units.
///
/// When a taker buys YT, the contract rounds the fee down before dividing it
/// by `yt_price / pt_price`, which can lower a small fee by a visible amount.
fn whole_unit_taker_fee(
    fee: f64,
    kind: PendleLobKind,
    taker: Side,
    price: f64,
    units_per_token: f64,
) -> f64 {
    if kind == PendleLobKind::Yt && taker == Side::Buy {
        let ratio = price / (1.0 - price);
        floor_units(
            floor_units(fee * ratio, units_per_token) / ratio,
            units_per_token,
        )
    } else {
        floor_units(fee, units_per_token)
    }
}

/// The fee, in quote, a taker pays for `quantity` PT or YT at `price`.
///
/// `annual_bps` is the market's `feeRate`. With `t` years left, the contract
/// uses the factor `f = (1 + feeRate)^t` and charges the PT value of the fill,
/// even when YT trades: `1 - 1/f` of it when the maker is a PT bid or a YT ask,
/// `f - 1` of it otherwise.
fn taker_fee(
    kind: PendleLobKind,
    taker: Side,
    price: f64,
    quantity: f64,
    years: f64,
    annual_bps: f64,
) -> f64 {
    let ln_factor = libm::log1p(annual_bps / 10_000.0) * years.max(0.0);
    let (pt_price, taker_buys_pt) = match kind {
        PendleLobKind::Pt => (price, taker == Side::Buy),
        PendleLobKind::Yt => (1.0 - price, taker == Side::Sell),
    };
    let rate = if taker_buys_pt {
        libm::expm1(ln_factor)
    } else {
        -libm::expm1(-ln_factor)
    };
    pt_price * quantity * rate
}

impl OrderBookExchangeSimulator {
    /// The price a fill of our order on `side` settles at: `Some(price)`,
    /// except that `PENDLELOB` moves whole token units and rejects sub-unit
    /// fills.
    pub(super) fn settled_price(
        &self,
        liquidity: FillLiquidity,
        side: Side,
        price: f64,
        quantity: f64,
    ) -> Option<f64> {
        match self.queue_model {
            QueueModel::PendleLob(model) => match model.units_per_token() {
                Some(units_per_token) => {
                    let maker = if liquidity == FillLiquidity::Passive {
                        side
                    } else {
                        opposite_side(side)
                    };
                    whole_unit_price(maker, price, quantity, units_per_token)
                }
                None => Some(price),
            },
            _ => Some(price),
        }
    }

    /// The fee, in quote, of a fill of our order on `side`.
    pub(super) fn fill_fee_quote(
        &self,
        liquidity: FillLiquidity,
        side: Side,
        price: f64,
        quantity: f64,
        timestamp: Timestamp,
    ) -> f64 {
        if let (Some(annual_bps), QueueModel::PendleLob(model)) =
            (self.config.taker_fee_per_year_bps, self.queue_model)
            && liquidity != FillLiquidity::Passive
        {
            let years = model.expiry_ns.saturating_sub(timestamp) as f64 / YEAR_NS;
            let fee = taker_fee(model.kind, side, price, quantity, years, annual_bps);
            return match model.units_per_token() {
                Some(units_per_token) => {
                    whole_unit_taker_fee(fee, model.kind, side, price, units_per_token)
                }
                None => fee,
            };
        }
        if liquidity == FillLiquidity::Aggressive && self.config.fees.uses_pool_input_fee() {
            return self.clmm_input_fee(side, price * quantity);
        }
        self.config.fees.fee_quote(liquidity, price * quantity)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real fill on Monad: a taker bought 518.459262 YT-USDat for 1.934734
    /// plus a fee of 0.057666, on a market whose `feeRate` is 0.2015929 %.
    /// The contract works in whole units of 1e-6, which moves the fee by up to
    /// `1e-6 / (r - 1)`, about 0.00027 here.
    #[test]
    fn charges_the_fee_of_a_real_yt_purchase() {
        let years = (1_799_884_800 - 1_798_128_840) as f64 / (365.0 * 86_400.0);
        let quantity = 518.459_262;
        let price = 1.934_734 / quantity;
        let fee = taker_fee(
            PendleLobKind::Yt,
            Side::Buy,
            price,
            quantity,
            years,
            20.159_293_506_563_09,
        );
        assert!((fee - 0.057_666).abs() < 0.000_27, "{fee}");
        // Almost 3 % of what the YT cost.
        assert!((fee / 1.934_734 - 0.029_9).abs() < 0.000_2, "{fee}");
    }

    #[test]
    fn the_pt_and_yt_sides_of_one_fill_pay_the_same_fee() {
        let fee = |kind, side, price| taker_fee(kind, side, price, 1_000.0, 0.25, 20.0);
        let sells_pt = fee(PendleLobKind::Pt, Side::Sell, 0.98);
        let buys_pt = fee(PendleLobKind::Pt, Side::Buy, 0.98);
        assert!((sells_pt - fee(PendleLobKind::Yt, Side::Buy, 0.02)).abs() < 1e-12);
        assert!((buys_pt - fee(PendleLobKind::Yt, Side::Sell, 0.02)).abs() < 1e-12);
        let factor = libm::pow(1.002, 0.25);
        assert!((sells_pt - 980.0 * (1.0 - 1.0 / factor)).abs() < 1e-9);
        assert!((buys_pt - 980.0 * (factor - 1.0)).abs() < 1e-9);
    }

    #[test]
    fn the_fee_falls_to_zero_at_maturity() {
        for years in [0.0, -1.0] {
            let fee = taker_fee(PendleLobKind::Pt, Side::Buy, 0.99, 10.0, years, 20.0);
            assert_eq!(fee, 0.0);
        }
    }

    /// Real fills on Monad, in units of 1e-6: a taker's purchase of YT with its
    /// fee, two sales of ours and a purchase of ours.
    #[test]
    fn settles_the_exact_amounts_of_real_fills() {
        const EXPIRY: f64 = 1_799_884_800.0;
        let cases = [
            (
                Side::Sell,
                0.067_144_497_629_330_39,
                1_798_128_840.0,
                518.459_262,
                1_934_734.0,
            ),
            (Side::Sell, 1.0688_f64, 1_798_194_800.0, 135.5, 482_286.0),
            (Side::Sell, 1.069_f64, 1_798_194_800.0, 130.0, 464_009.0),
            (
                Side::Buy,
                1.068_73_f64,
                1_798_131_292.0,
                135.531_048,
                500_000.0,
            ),
        ];
        for (maker, rate, at, quantity, expected) in cases {
            let ln_rate = if rate > 1.0 { libm::log(rate) } else { rate };
            let years = (EXPIRY - at) / (365.0 * 86_400.0);
            let price = -libm::expm1(-ln_rate * years);
            let settled =
                whole_unit_price(maker, price, quantity, UNITS_PER_TOKEN).unwrap() * quantity;
            assert!(
                (settled * 1e6 - expected).abs() < 1e-4,
                "{settled} {expected}"
            );
        }
        let years = (EXPIRY - 1_798_128_840.0) / (365.0 * 86_400.0);
        let price = -libm::expm1(-0.067_144_497_629_330_39 * years);
        let annual_bps = 20.159_293_506_563_09;
        let fee = taker_fee(
            PendleLobKind::Yt,
            Side::Buy,
            price,
            518.459_262,
            years,
            annual_bps,
        );
        let fee = whole_unit_taker_fee(fee, PendleLobKind::Yt, Side::Buy, price, UNITS_PER_TOKEN);
        assert!((fee * 1e6 - 57_666.0).abs() < 1e-4, "{fee}");
    }

    #[test]
    fn a_fill_below_one_unit_is_rejected() {
        // Sub-unit notional (0.003 * 1e-4 = 3e-7 < 1e-6) rounds maker proceeds to 0.
        assert_eq!(
            whole_unit_price(Side::Sell, 0.003, 1e-4, UNITS_PER_TOKEN),
            None
        );
        // Sub-unit base quantity (1e-7 < 1e-6) is rejected on both sides for PT and YT.
        assert_eq!(
            whole_unit_price(Side::Sell, 0.97, 1e-7, UNITS_PER_TOKEN),
            None
        );
        assert_eq!(
            whole_unit_price(Side::Buy, 0.97, 1e-7, UNITS_PER_TOKEN),
            None
        );
        assert_eq!(
            whole_unit_price(Side::Sell, 0.03, 1e-7, UNITS_PER_TOKEN),
            None
        );
        assert_eq!(
            whole_unit_price(Side::Buy, 0.03, 1e-7, UNITS_PER_TOKEN),
            None
        );
    }

    /// `calcSyForPt` gives a PT bid `floor(makeSy * r)` and requires only that
    /// it is above zero: 5,000 units at 0.9999 buy exactly 5,000.
    #[test]
    fn a_small_pt_purchase_can_settle_at_par() {
        for (price, quantity) in [(0.9999, 0.005), (0.97, 1e-6)] {
            assert_eq!(
                whole_unit_price(Side::Buy, price, quantity, UNITS_PER_TOKEN),
                Some(1.0)
            );
        }
    }
}
