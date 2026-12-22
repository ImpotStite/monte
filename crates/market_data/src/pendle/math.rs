//! Pendle V2 AMM curve math, ported from `MarketMathCore.sol` and
//! `ActionMarketCoreStatic.sol`.
//!
//! Uses `libm` exclusively (`exp`, `log`, `expm1`, `log1p`, `pow`) for
//! cross-platform determinism. Both PT and YT quotes are computed in
//! `accountingAsset` (`SY.assetInfo().assetAddress`) using the exact
//! `MarketMathCore` normalization where `totalAsset = totalSy * pyIndex / 1e18`
//! shares raw unit scale `10^pt_decimals` with `totalPt`, handling standard and
//! `Scaled18` SY wrappers identically.

use anyhow::{Result, ensure};

/// Seconds in Pendle's fixed 365-day year (`MarketMathCore.IMPLIED_RATE_TIME`).
pub(crate) const IMPLIED_RATE_TIME: f64 = 31_536_000.0;

/// Hard upper bound on post-trade pool PT proportion (`MarketMathCore.MAX_MARKET_PROPORTION`).
pub(crate) const MAX_MARKET_PROPORTION: f64 = 0.96;

/// Lower guard against `log(0)` when inverting the logit curve near empty PT reserves.
pub(crate) const MIN_TRADE_PROPORTION: f64 = 1e-12;

/// Fixed-point 1e18 WAD scaling used by Pendle contracts.
pub(crate) const WAD: f64 = 1e18;

/// Exact raw on-chain state of a Pendle V2 AMM market (plus `YT.pyIndexCurrent()`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendlePoolState {
    pub total_pt: i128,
    pub total_sy: i128,
    pub total_lp: i128,
    pub scalar_root: i128,
    pub expiry: u64,
    pub ln_fee_rate_root: u128,
    pub reserve_fee_percent: u8,
    pub last_ln_implied_rate: u128,
    pub py_index: u128,
}

impl PendlePoolState {
    pub(crate) fn empty() -> Self {
        Self {
            total_pt: 0,
            total_sy: 0,
            total_lp: 0,
            scalar_root: 0,
            expiry: 0,
            ln_fee_rate_root: 0,
            reserve_fee_percent: 0,
            last_ln_implied_rate: 0,
            py_index: 0,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.total_pt <= 0 || self.total_sy <= 0 || self.scalar_root <= 0 || self.py_index == 0
    }

    /// Apply a `PendleMarket.Swap` event (`net_pt_out` and `net_sy_out` are
    /// signed from the trader's side; `net_sy_to_reserve` leaves `total_sy`
    /// toward the treasury).
    pub(crate) fn apply_swap(
        &mut self,
        net_pt_out: i128,
        net_sy_out: i128,
        net_sy_to_reserve: u128,
        last_ln_implied_rate: Option<u128>,
    ) -> Result<()> {
        let reserve = i128::try_from(net_sy_to_reserve)
            .map_err(|_| anyhow::anyhow!("netSyToReserve overflows i128: {net_sy_to_reserve}"))?;
        let total_sy_out = net_sy_out
            .checked_add(reserve)
            .ok_or_else(|| anyhow::anyhow!("netSyOut + netSyToReserve overflows i128"))?;
        let total_pt = self
            .total_pt
            .checked_sub(net_pt_out)
            .ok_or_else(|| anyhow::anyhow!("totalPt underflow applying Swap"))?;
        let total_sy = self
            .total_sy
            .checked_sub(total_sy_out)
            .ok_or_else(|| anyhow::anyhow!("totalSy underflow applying Swap"))?;
        ensure!(
            total_pt >= 0 && total_sy >= 0,
            "negative reserves after Swap: total_pt={total_pt} total_sy={total_sy}"
        );
        self.total_pt = total_pt;
        self.total_sy = total_sy;
        if let Some(rate) = last_ln_implied_rate {
            self.last_ln_implied_rate = rate;
        }
        Ok(())
    }

    /// Apply a `PendleMarket.Mint` event.
    pub(crate) fn apply_mint(
        &mut self,
        net_lp_minted: u128,
        net_sy_used: u128,
        net_pt_used: u128,
        last_ln_implied_rate: Option<u128>,
    ) -> Result<()> {
        let lp = i128::try_from(net_lp_minted)
            .map_err(|_| anyhow::anyhow!("netLpMinted overflows i128"))?;
        let sy =
            i128::try_from(net_sy_used).map_err(|_| anyhow::anyhow!("netSyUsed overflows i128"))?;
        let pt =
            i128::try_from(net_pt_used).map_err(|_| anyhow::anyhow!("netPtUsed overflows i128"))?;
        // The first Mint emits only the receiver's LP. MarketMathCore
        // also locks MINIMUM_LIQUIDITY in the pool's total supply.
        let locked = if self.total_lp == 0 && lp > 0 {
            1_000
        } else {
            0
        };
        let total_lp = self
            .total_lp
            .checked_add(lp)
            .and_then(|total| total.checked_add(locked))
            .ok_or_else(|| anyhow::anyhow!("totalLp overflow applying Mint"))?;
        let total_sy = self
            .total_sy
            .checked_add(sy)
            .ok_or_else(|| anyhow::anyhow!("totalSy overflow applying Mint"))?;
        let total_pt = self
            .total_pt
            .checked_add(pt)
            .ok_or_else(|| anyhow::anyhow!("totalPt overflow applying Mint"))?;
        self.total_pt = total_pt;
        self.total_sy = total_sy;
        self.total_lp = total_lp;
        if let Some(rate) = last_ln_implied_rate {
            self.last_ln_implied_rate = rate;
        }
        Ok(())
    }

    /// Apply a `PendleMarket.Burn` event.
    pub(crate) fn apply_burn(
        &mut self,
        net_lp_burned: u128,
        net_sy_out: u128,
        net_pt_out: u128,
        last_ln_implied_rate: Option<u128>,
    ) -> Result<()> {
        let lp = i128::try_from(net_lp_burned)
            .map_err(|_| anyhow::anyhow!("netLpBurned overflows i128"))?;
        let sy =
            i128::try_from(net_sy_out).map_err(|_| anyhow::anyhow!("netSyOut overflows i128"))?;
        let pt =
            i128::try_from(net_pt_out).map_err(|_| anyhow::anyhow!("netPtOut overflows i128"))?;
        let total_lp = self
            .total_lp
            .checked_sub(lp)
            .ok_or_else(|| anyhow::anyhow!("totalLp underflow applying Burn"))?;
        let total_sy = self
            .total_sy
            .checked_sub(sy)
            .ok_or_else(|| anyhow::anyhow!("totalSy underflow applying Burn"))?;
        let total_pt = self
            .total_pt
            .checked_sub(pt)
            .ok_or_else(|| anyhow::anyhow!("totalPt underflow applying Burn"))?;
        ensure!(
            total_pt >= 0 && total_sy >= 0 && total_lp >= 0,
            "negative reserves after Burn: total_pt={total_pt} total_sy={total_sy} total_lp={total_lp}"
        );
        self.total_pt = total_pt;
        self.total_sy = total_sy;
        self.total_lp = total_lp;
        if let Some(rate) = last_ln_implied_rate {
            self.last_ln_implied_rate = rate;
        }
        Ok(())
    }
}

/// Pre-computed normalized AMM parameters at a specific block timestamp
/// (`MarketMathCore.getMarketPreCompute`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct MarketPreCompute {
    /// Pool PT reserve in natural PT units (`total_pt_raw / 10^pt_decimals`).
    pub total_pt: f64,
    /// Pool SY reserve expressed in natural `accountingAsset` units
    /// (`total_sy_raw * (py_index / 1e18) / 10^pt_decimals`).
    pub total_asset: f64,
    /// `py_index / 1e18`.
    pub py_index: f64,
    /// Remaining seconds until `expiry`.
    pub time_to_expiry: f64,
    /// `scalar_root * IMPLIED_RATE_TIME / time_to_expiry`.
    pub rate_scalar: f64,
    /// Curve anchor computed from `last_ln_implied_rate` and current proportion.
    pub rate_anchor: f64,
    /// Multiplicative swap fee factor `exp(ln_fee_rate_root * T / YEAR) >= 1.0`.
    pub fee_rate: f64,
    /// Pre-fee spot exchange rate `exp(last_ln_implied_rate * T / YEAR)`.
    pub last_exchange_rate: f64,
    /// Current PT proportion `total_pt / (total_pt + total_asset)`.
    pub proportion: f64,
    /// Current implied APY `expm1(last_ln_implied_rate)`.
    pub spot_implied_apy: f64,
}

/// Exact output of one Pendle AMM PT swap (`MarketMathCore.calcTrade`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct PtTradeQuote {
    /// Signed `accountingAsset` delta to the account (`< 0` paid, `> 0` received).
    pub net_asset_to_account: f64,
    /// Signed `SY` delta to the account (`net_asset_to_account / py_index`).
    pub net_sy_to_account: f64,
    /// Positive fee paid in `accountingAsset`.
    pub net_asset_fee: f64,
    pub pre_fee_exchange_rate: f64,
    pub post_fee_exchange_rate: f64,
}

/// `exchangeRate = exp(lnImpliedRate * timeToExpiry / IMPLIED_RATE_TIME)`.
pub(crate) fn exchange_rate_from_ln_implied_rate(ln_implied_rate: f64, time_to_expiry: f64) -> f64 {
    libm::exp(ln_implied_rate * time_to_expiry / IMPLIED_RATE_TIME)
}

/// `exchangeRate = exp(ln(1 + apy) * timeToExpiry / IMPLIED_RATE_TIME)`.
pub(crate) fn exchange_rate_from_implied_apy(implied_apy: f64, time_to_expiry: f64) -> Option<f64> {
    if !implied_apy.is_finite() || implied_apy <= -1.0 || time_to_expiry <= 0.0 {
        return None;
    }
    let ln_rate = libm::log1p(implied_apy);
    let rate = exchange_rate_from_ln_implied_rate(ln_rate, time_to_expiry);
    rate.is_finite().then_some(rate)
}

/// Pre-compute normalized curve parameters at `block_ts_s`. Returns `None` if
/// the pool is empty, expired (`block_ts_s >= expiry`), or degenerate.
pub(crate) fn pre_compute(
    state: &PendlePoolState,
    pt_decimals: u8,
    block_ts_s: u64,
) -> Option<MarketPreCompute> {
    if state.is_empty() || block_ts_s >= state.expiry {
        return None;
    }
    let time_to_expiry = (state.expiry - block_ts_s) as f64;
    let pt_scale = libm::pow(10.0, f64::from(pt_decimals));
    let py_index = (state.py_index as f64) / WAD;
    if !(py_index > 0.0 && py_index.is_finite() && pt_scale > 0.0 && pt_scale.is_finite()) {
        return None;
    }
    let total_pt = (state.total_pt as f64) / pt_scale;
    let total_asset = (state.total_sy as f64) * py_index / pt_scale;
    if !(total_pt > 0.0 && total_asset > 0.0) {
        return None;
    }
    let scalar_root = (state.scalar_root as f64) / WAD;
    let rate_scalar = scalar_root * IMPLIED_RATE_TIME / time_to_expiry;
    if !(rate_scalar > 0.0 && rate_scalar.is_finite()) {
        return None;
    }
    let total_liq = total_pt + total_asset;
    let proportion = total_pt / total_liq;
    if !(proportion > 0.0 && proportion < 1.0) {
        return None;
    }
    let last_ln_rate = (state.last_ln_implied_rate as f64) / WAD;
    let last_exchange_rate = exchange_rate_from_ln_implied_rate(last_ln_rate, time_to_expiry);
    let rate_anchor = last_exchange_rate - libm::log(proportion / (1.0 - proportion)) / rate_scalar;
    let fee_rate =
        exchange_rate_from_ln_implied_rate((state.ln_fee_rate_root as f64) / WAD, time_to_expiry);
    // `expm1(last_ln_rate)` can overflow to `+inf` very close to maturity even
    // when `last_exchange_rate` is small and on-chain swaps succeed; the book
    // drawer switches to a dimensionless logit grid in that regime.
    let spot_implied_apy = libm::expm1(last_ln_rate);
    if !(rate_anchor.is_finite()
        && fee_rate.is_finite()
        && fee_rate >= 1.0
        && last_exchange_rate.is_finite()
        && last_exchange_rate >= 1.0
        && !spot_implied_apy.is_nan())
    {
        return None;
    }
    Some(MarketPreCompute {
        total_pt,
        total_asset,
        py_index,
        time_to_expiry,
        rate_scalar,
        rate_anchor,
        fee_rate,
        last_exchange_rate,
        proportion,
        spot_implied_apy,
    })
}

/// Evaluate `MarketMathCore.calcTrade` for `net_pt_to_account` (`> 0` account
/// buys PT from the pool; `< 0` account sells PT into the pool).
pub(crate) fn calc_pt_trade(
    comp: &MarketPreCompute,
    net_pt_to_account: f64,
) -> Option<PtTradeQuote> {
    if !net_pt_to_account.is_finite()
        || net_pt_to_account == 0.0
        || net_pt_to_account >= comp.total_pt
    {
        return None;
    }
    let total_liq = comp.total_pt + comp.total_asset;
    let proportion = (comp.total_pt - net_pt_to_account) / total_liq;
    if !(proportion > MIN_TRADE_PROPORTION && proportion <= MAX_MARKET_PROPORTION) {
        return None;
    }
    let pre_fee_exchange_rate =
        libm::log(proportion / (1.0 - proportion)) / comp.rate_scalar + comp.rate_anchor;
    if !(pre_fee_exchange_rate.is_finite() && pre_fee_exchange_rate >= 1.0) {
        return None;
    }
    let post_fee_exchange_rate = if net_pt_to_account > 0.0 {
        let rate = pre_fee_exchange_rate / comp.fee_rate;
        if rate < 1.0 {
            return None;
        }
        rate
    } else {
        pre_fee_exchange_rate * comp.fee_rate
    };
    let pre_fee_asset_to_account = -net_pt_to_account / pre_fee_exchange_rate;
    let net_asset_to_account = -net_pt_to_account / post_fee_exchange_rate;
    let net_asset_fee = pre_fee_asset_to_account - net_asset_to_account;
    let net_sy_to_account = net_asset_to_account / comp.py_index;
    if !(net_asset_to_account.is_finite() && net_sy_to_account.is_finite()) {
        return None;
    }
    Some(PtTradeQuote {
        net_asset_to_account,
        net_sy_to_account,
        net_asset_fee,
        pre_fee_exchange_rate,
        post_fee_exchange_rate,
    })
}

/// Cost in `accountingAsset` (and SY) to buy `exact_yt_out > 0` YT via flash-swap
/// (`swapSyForExactYt`: mint `exact_yt_out` PT+YT, sell `exact_yt_out` PT into pool).
#[cfg(test)]
pub(crate) fn calc_yt_buy_cost(comp: &MarketPreCompute, exact_yt_out: f64) -> Option<(f64, f64)> {
    if !(exact_yt_out > 0.0 && exact_yt_out.is_finite()) {
        return None;
    }
    let pt_sell = calc_pt_trade(comp, -exact_yt_out)?;
    let asset_cost = exact_yt_out - pt_sell.net_asset_to_account;
    if !(asset_cost > 0.0 && asset_cost.is_finite()) {
        return None;
    }
    Some((asset_cost, asset_cost / comp.py_index))
}

/// Proceeds in `accountingAsset` (and SY) from selling `exact_yt_in > 0` YT via
/// flash-swap (`swapExactYtForSy`: buy `exact_yt_in` PT from pool, redeem PT+YT).
#[cfg(test)]
pub(crate) fn calc_yt_sell_proceeds(
    comp: &MarketPreCompute,
    exact_yt_in: f64,
) -> Option<(f64, f64)> {
    if !(exact_yt_in > 0.0 && exact_yt_in.is_finite()) {
        return None;
    }
    let pt_buy = calc_pt_trade(comp, exact_yt_in)?;
    let asset_proceeds = exact_yt_in + pt_buy.net_asset_to_account;
    if !(asset_proceeds > 0.0 && asset_proceeds.is_finite()) {
        return None;
    }
    Some((asset_proceeds, asset_proceeds / comp.py_index))
}

/// Analytic inverse of `_getExchangeRate`: returns `(net_pt_to_account, proportion)`
/// that moves the pool's pre-fee exchange rate to `target_exchange_rate`.
pub(crate) fn net_pt_for_exchange_rate(
    comp: &MarketPreCompute,
    target_exchange_rate: f64,
) -> Option<(f64, f64)> {
    if !target_exchange_rate.is_finite() {
        return None;
    }
    let logit = (target_exchange_rate - comp.rate_anchor) * comp.rate_scalar;
    let proportion = if logit >= 0.0 {
        1.0 / (1.0 + libm::exp(-logit))
    } else {
        let e = libm::exp(logit);
        e / (1.0 + e)
    };
    if !(proportion.is_finite() && proportion > 0.0 && proportion < 1.0) {
        return None;
    }
    let net_pt_to_account = comp.total_pt - proportion * (comp.total_pt + comp.total_asset);
    net_pt_to_account
        .is_finite()
        .then_some((net_pt_to_account, proportion))
}

/// Maximum pre-fee exchange rate reachable when selling PT (`proportion = MAX_MARKET_PROPORTION`).
pub(crate) fn max_sell_exchange_rate(comp: &MarketPreCompute) -> f64 {
    libm::log(MAX_MARKET_PROPORTION / (1.0 - MAX_MARKET_PROPORTION)) / comp.rate_scalar
        + comp.rate_anchor
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verified Monad `sUSDe` (28 Jan 2027) on-chain state at finalized block `131_042_226`.
    fn monad_susde_state() -> PendlePoolState {
        PendlePoolState {
            total_pt: 6_439_981_011_968_969_223_184_988,
            total_sy: 5_350_338_913_335_879_107_022_296,
            total_lp: 5_867_731_671_742_178_651_248_252,
            scalar_root: 75_742_575_689_254_618_507,
            expiry: 1_801_094_400,
            ln_fee_rate_root: 1_440_392_983_174_847,
            reserve_fee_percent: 80,
            last_ln_implied_rate: 48_007_314_779_127_117,
            py_index: 1_263_510_328_141_625_962,
        }
    }

    const MONAD_BLOCK_TS: u64 = 1_797_346_873;

    #[test]
    fn matches_monad_router_static_at_block_131042226() {
        let state = monad_susde_state();
        let comp = pre_compute(&state, 18, MONAD_BLOCK_TS).expect("valid pre_compute");

        // 1. swapExactPtForSy(100_000 PT): RouterStatic = 78677.17162283526 SY
        let sell_pt = calc_pt_trade(&comp, -100_000.0).unwrap();
        assert!(
            (sell_pt.net_sy_to_account - 78_677.171_622_835_26).abs() < 1e-9,
            "sell PT mismatch: got {}",
            sell_pt.net_sy_to_account
        );

        // 2. swapSyForExactPt(100_000 PT): RouterStatic = 78711.55629429201 SY paid
        let buy_pt = calc_pt_trade(&comp, 100_000.0).unwrap();
        assert!(
            (-buy_pt.net_sy_to_account - 78_711.556_294_292_01).abs() < 1e-9,
            "buy PT mismatch: got {}",
            -buy_pt.net_sy_to_account
        );

        // 3. swapSyForExactYt(100_000 YT): RouterStatic = 467.4129308028859 SY paid
        let (_, buy_yt_sy) = calc_yt_buy_cost(&comp, 100_000.0).unwrap();
        assert!(
            (buy_yt_sy - 467.412_930_802_885_9).abs() < 1e-9,
            "buy YT mismatch: got {buy_yt_sy}"
        );

        // 4. swapExactYtForSy(100_000 YT): RouterStatic = 433.0282593461439 SY received
        let (_, sell_yt_sy) = calc_yt_sell_proceeds(&comp, 100_000.0).unwrap();
        assert!(
            (sell_yt_sy - 433.028_259_346_143_9).abs() < 1e-9,
            "sell YT mismatch: got {sell_yt_sy}"
        );
    }

    #[test]
    fn analytic_logit_inversion_round_trips_calc_trade() {
        let comp = pre_compute(&monad_susde_state(), 18, MONAD_BLOCK_TS).unwrap();
        for net_pt in [-500_000.0, -50_000.0, 50_000.0, 500_000.0] {
            let quote = calc_pt_trade(&comp, net_pt).unwrap();
            let (inv_net_pt, _) =
                net_pt_for_exchange_rate(&comp, quote.pre_fee_exchange_rate).unwrap();
            assert!(
                (inv_net_pt - net_pt).abs() < 1e-6,
                "inversion mismatch for {net_pt}: got {inv_net_pt}"
            );
        }
    }

    #[test]
    fn enforces_expiry_and_hard_proportion_and_rate_bounds() {
        let state = monad_susde_state();
        assert!(pre_compute(&state, 18, state.expiry).is_none());
        assert!(pre_compute(&state, 18, state.expiry + 1).is_none());
        assert!(pre_compute(&PendlePoolState::empty(), 18, MONAD_BLOCK_TS).is_none());

        let comp = pre_compute(&state, 18, MONAD_BLOCK_TS).unwrap();
        // Exceeding MAX_MARKET_PROPORTION (0.96) when selling PT must fail.
        let over_max_sell =
            (MAX_MARKET_PROPORTION * (comp.total_pt + comp.total_asset) - comp.total_pt) + 100.0;
        assert!(calc_pt_trade(&comp, -over_max_sell).is_none());
        // Buying all PT in the pool must fail.
        assert!(calc_pt_trade(&comp, comp.total_pt).is_none());
    }

    #[test]
    fn handles_scaled18_and_sub18_decimals() {
        // 6-decimal PT/SY pool: scale divides both reserves equally, leaving prices identical.
        let mut state = monad_susde_state();
        state.total_pt /= 1_000_000_000_000;
        state.total_sy /= 1_000_000_000_000;
        let comp6 = pre_compute(&state, 6, MONAD_BLOCK_TS).unwrap();
        let comp18 = pre_compute(&monad_susde_state(), 18, MONAD_BLOCK_TS).unwrap();
        assert!((comp6.total_pt - comp18.total_pt).abs() < 1e-3);
        assert!((comp6.total_asset - comp18.total_asset).abs() < 1e-3);
        assert!((comp6.rate_anchor - comp18.rate_anchor).abs() < 1e-9);
    }

    #[test]
    fn rejected_transitions_preserve_all_reserves_and_rate() {
        let original = monad_susde_state();
        let mut state = original.clone();
        assert!(
            state
                .apply_swap(1, original.total_sy + 1, 0, Some(42))
                .is_err()
        );
        assert_eq!(state, original);
        assert!(state.apply_mint(1, 1, i128::MAX as u128, Some(42)).is_err());
        assert_eq!(state, original);
        assert!(
            state
                .apply_burn(1, 1, original.total_pt as u128 + 1, Some(42))
                .is_err()
        );
        assert_eq!(state, original);
    }

    #[test]
    fn state_transitions_subtract_net_sy_to_reserve_on_swap() {
        let mut state = monad_susde_state();
        let orig_pt = state.total_pt;
        let orig_sy = state.total_sy;
        state
            .apply_swap(1_000, -800, 15, Some(48_100_000_000_000_000))
            .unwrap();
        assert_eq!(state.total_pt, orig_pt - 1_000);
        // Pool receives 800 SY from trader, minus 15 SY sent to treasury.
        assert_eq!(state.total_sy, orig_sy + 800 - 15);
        assert_eq!(state.last_ln_implied_rate, 48_100_000_000_000_000);
    }
}
