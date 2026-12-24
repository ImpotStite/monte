//! Taker fee of a `PENDLELOB` fill, as `LimitMathCore.sol` computes it.

use super::OrderBookExchangeSimulator;
use super::level_queue::QueueModel;
use super::pendle_lob::PendleLobKind;
use monte_core::{Side, Timestamp};
use monte_execution::FillLiquidity;

const YEAR_NS: f64 = 365.0 * 86_400.0 * 1_000_000_000.0;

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
            return taker_fee(model.kind, side, price, quantity, years, annual_bps);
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
}
