//! Each instrument's default fees: what a simulation charges unless its spec
//! overrides them, and what a live venue whose fills do not report their fee
//! (HelloTrade) charges unless its config does.
//!
//! A default is the venue's lowest-volume tier, with no token, referral,
//! staking, or market-maker program discount: what a new account pays. Venues
//! revise their schedules, so each entry says where it came from and when it
//! was read. Where a venue sets fees per market and this cannot tell which
//! market pays what, the default is the common case and the entry says so.
//! A venue with no fee confirmed has no default, so a simulation must give one.

use crate::{
    aster, atlas, based, binance, bitget, bybit, cdc, coinbase, crystal, extended, gate,
    hellotrade, hyperliquid, kraken, kucoin, kuru, kuru2, lighter, okx, phoenix, polymarket, qfex, travix,
    univ3, univ4,
};
use monte_execution::FeeBps;

/// Lighter's default fees by account tier
/// (`docs.lighter.xyz/developers/reference/account-types`, 2026-12):
/// - Premium (no LIT staked): 0.4 bps maker / 2.8 bps taker.
/// - Standard: 0 / 0 bps.
/// - Plus: 1.5 / 1.5 bps (0.015%).
pub const LIGHTER_PREMIUM_FEE_BPS: FeeBps = FeeBps::from_const_bps(0.4, 2.8);
pub const LIGHTER_STANDARD_FEE_BPS: FeeBps = FeeBps::from_const_bps(0.0, 0.0);
pub const LIGHTER_PLUS_FEE_BPS: FeeBps = FeeBps::from_const_bps(1.5, 1.5);

const fn bps(maker: f64, taker: f64) -> Option<FeeBps> {
    Some(FeeBps::from_const_bps(maker, taker))
}

/// `instrument`'s default fees, or `None` where there is no fee to default
/// to: a venue that is not a trading venue (Databento, Pyth), or one this
/// does not know.
pub fn default_fee_bps(instrument: &str) -> Option<FeeBps> {
    let instrument = monte_core::canonical_id(instrument);
    let (venue, symbol) = instrument.split_once('.')?;
    let perp = monte_core::is_perp_symbol(symbol);
    match venue {
        // Market data only. No execution model or assumed fee tier.
        aster::VENUE => None,
        // Arcus tier 0 on crypto markets (GET /v1/markets baseMakerFeePpm and
        // baseTakerFeePpm), 2026-12-28. Its equity, commodity and index markets
        // charge 0 / 2.25 bps: give those in the simulation spec.
        crate::arcus::VENUE => bps(1.5, 4.5),
        // BULK Growth Mode base tier (docs.bulk.trade/bulk-exchange/fees and
        // GET /api/v1/feeState, 2026-12-26): 0 bps maker everywhere; 3.5 bps
        // taker on crypto perps (stocks, ETFs, indices, and commodities pay
        // 1.5 bps taker — specify in simulation spec). Volume-based maker
        // rebates are omitted from defaults.
        crate::bulk::VENUE => bps(0.0, 3.5),
        // docs.based.trade/concepts/fees (U0 base tier, 2026-12): 1.5 bps maker / 4.5 bps taker
        // on perpetuals (matches GET /fapi/v1/commissionRate). Spot is not yet live on Based API.
        based::VENUE if perp => bps(1.5, 4.5),
        based::VENUE => None,
        // binance.com/en/fee/schedule (VIP 0) and the USDⓈ-M FAQ, 2026-11.
        binance::VENUE if perp => bps(2.0, 5.0),
        binance::VENUE => bps(10.0, 10.0),
        // Bitget VIP 0 spot and USDT-M perpetual rates (bitget.com/fee), 2026-12.
        bitget::VENUE if perp => bps(2.0, 6.0),
        bitget::VENUE => bps(10.0, 10.0),
        // Bybit's non-VIP spot and USDT perpetual rates, 2026-11.
        bybit::VENUE if perp => bps(2.0, 5.5),
        bybit::VENUE => bps(10.0, 10.0),
        // Crypto.com Exchange Level 1 (no CRO balance) spot (crypto.com/exchange/document/fees-limits)
        // and derivatives rates, 2026-12.
        cdc::VENUE if perp => bps(2.0, 4.0),
        cdc::VENUE => bps(25.0, 50.0),
        // Extended Tier 1 (< $5M 30-day volume, no XTEN stake, no referral;
        // docs.extended.exchange/trading/trading-fees-and-rebates, 2026-12):
        // maker is 0 bps on every market; crypto perps taker is 3.5 bps
        // (RWA perps are 1.5 bps, specify in simulation spec); spot taker is 5.5 bps.
        extended::VENUE if perp => bps(0.0, 3.5),
        extended::VENUE => bps(0.0, 5.5),
        // EdgeX V2 getMetaData defaultMakerFeeRate/defaultTakerFeeRate, 2026-12-21.
        crate::edgex::VENUE => bps(4.0, 4.5),
        // Gate's VIP 0 spot and USDT perpetual rates (gate.com/fee), 2026-12.
        gate::VENUE if perp => bps(2.0, 5.0),
        gate::VENUE => bps(10.0, 10.0),
        // Ondo /v1/markets makerFee and takerFee, 2026-12-21.
        crate::ondo::VENUE => bps(2.0, 5.0),
        // Bullet GET /fapi/v1/exchangeInfo makerFeeBps/takerFeeBps (all 0) and
        // docs.bullet.xyz/exchange/trading/fees.md, 2026-12-26.
        // Hourly funding carries a separate 5% funding spread per side.
        crate::bullet::VENUE => bps(0.0, 0.0),
        // Gum GET /markets makerFeeBps and takerFeeBps, the same on all 13
        // markets, 2026-12-23. Its published docs do not list either field.
        crate::gum::VENUE => bps(0.5, 3.5),
        // KuCoin's VIP 0 Class A spot and futures rates (kucoin.com/vip/privilege), 2026-12.
        kucoin::VENUE if perp => bps(2.0, 6.0),
        kucoin::VENUE => bps(10.0, 10.0),
        // OKX's regular-user Lv1 rates, 2026-11.
        okx::VENUE if perp => bps(2.0, 5.0),
        okx::VENUE => bps(8.0, 10.0),
        // Coinbase Advanced's US entry tier from 2026-09-16, as reported;
        // Coinbase's own page could not be read.
        coinbase::VENUE => bps(50.0, 90.0),
        // Kraken Futures base tier, support.kraken.com/articles/360048917612-fee-schedule, 2026-12-20.
        kraken::VENUE if perp => bps(2.0, 5.0),
        // Kraken Pro tier 1, from 2026-07-09
        // (blog.kraken.com/product/pro/new-kraken-pro-fee-tiers).
        kraken::VENUE => bps(40.0, 80.0),
        // Perp tier 0 (under 2.5M USD over 14 days) and spot tier 0, before
        // any ZRO staking discount or market discount
        // (docs.atlas.layerzero.network, Fees: Trading fees), 2026-12.
        atlas::VENUE if perp => bps(1.5, 4.5),
        atlas::VENUE => bps(4.0, 7.0),
        hyperliquid::VENUE => hyperliquid_fees(symbol, perp),
        // Default to Premium (no LIT staked); Standard and Plus are selected
        // via simulator `account_type` (see LIGHTER_*_FEE_BPS above).
        lighter::VENUE => Some(LIGHTER_PREMIUM_FEE_BPS),
        // Tier 0 (docs.kuru.io/matching-engine/fees), 2026-11. A market may
        // cap fees lower; the account's tier sets them under the cap.
        kuru::definition::CURRENT_VENUE | kuru2::definition::VENUE => bps(1.0, 2.0),
        // Standard pairs, with a 0.5 bps maker rebate
        // (docs.crystal.exchange/spot-trading/fees.md), 2026-11. Stable
        // pairs pay 0 / 1: give those in the simulation spec.
        crystal::definition::VENUE => bps(-0.5, 3.5),
        // Aftermath Perpetuals on Sui: -0.5 bps maker rebate and 4.5 bps taker
        // fee, read from `POST /api/perpetuals/markets` and BTCUSD
        // `ClearingHouse.market_params.fees_params` on Sui mainnet, 2026-12-10.
        // Priority taker fee (10 bps) applies only when `gas_price > epoch_RGP`.
        crate::aftermath_perps::definition::VENUE => bps(-0.5, 4.5),
        // Tier 0, charged on every fill at execution; higher tiers are
        // rebated the next day (docs.hello.trade/about/trading/trading-fees,
        // 2026-12).
        hellotrade::market::VENUE => bps(0.0, 4.0),
        // Uniswap v3 and v4 pools encode their LP fee in pips as the symbol
        // suffix (`<chain>.<BASE><QUOTE>_<pips>`). Swappers pay the fee; LPs
        // earn it as a negative maker fee (rebate), before any protocol cut.
        univ3::definition::VENUE | univ4::definition::VENUE => clmm_pool_fees(symbol),
        // Travix does not publish a public VIP 0 fee schedule as of 2026-12
        // (travix.gitbook.io/travix-docs/trading/trading-fees.md notes the
        // example rate is illustrative only; actual rates come from
        // authenticated `/api/v1/account/fee-rates/{symbol}`). Simulations
        // must specify fees explicitly until a public schedule is confirmed.
        travix::VENUE => None,
        // Phoenix Eternal fees are configured per market on-chain (and recorded
        // per slot in `history/v1/market_state`), so simulations specify
        // maker/taker fees explicitly rather than assuming one flat tier.
        phoenix::VENUE => None,
        // Polymarket fees vary per market (0% on many markets; nonlinear
        // price-dependent taker fees `C * rate * (p * (1 - p))^exp` with
        // maker rebates on fee-enabled markets, docs.polymarket.com, 2026-12),
        // so there is no single flat bps default.
        polymarket::VENUE => None,
        // Kalshi event fees are nonlinear in price (`ceil(0.07 * C * P * (1 - P))`
        // taker; series-dependent maker fees `ceil(0.0175 * C * P * (1 - P))` or 0),
        // and Kalshi perp/margin fees vary by asset class and member tier
        // (`GET /margin/fees`, docs.kalshi.com, 2026-12), so there is no single
        // flat bps default. Live fills report exact `fee_cost` per fill.
        crate::kalshi::VENUE => None,
        // QFEX Tier 5 (< $2M 30-day effective volume; docs.qfex.com/qfex/fees,
        // 2026-12): single stocks (the common case across ~340 listed symbols)
        // pay 5.0 bps maker / 10.0 bps taker; commodities and equity indices
        // pay 2.0 bps maker / 5.0 bps taker (specify in simulation spec).
        qfex::VENUE => bps(5.0, 10.0),
        // Slipstream pools adjust swap fees dynamically via `swapFeeManager`
        // and suffix their instrument IDs with `tickSpacing` rather than fee,
        // so there is no static bps default from the symbol alone.
        crate::slipstream::definition::VENUE => None,
        // Pendle AMM swap fees depend on time to expiry (`exp(lnFeeRateRoot * T / 365d)`)
        // and per-market router fee overrides (`factory.getMarketConfig(market, router)`),
        // and are already baked into the projected PT/YT book prices, so no
        // additional flat bps fee is charged on top.
        crate::pendle::definition::VENUE => bps(0.0, 0.0),
        // Pendle Limit Order Book maker fees are 0, while taker fees scale with
        // time to expiry and a rate `PendleLimitRouter` sets per market, so
        // there is no default. A simulation gives `taker_per_year`.
        crate::pendle_lob::VENUE => None,
        _ => None,
    }
}

/// Parse the `_<pips>` suffix from a UNIV3/UNIV4 symbol (`143.MONUSDC_500`).
fn clmm_pool_fees(symbol: &str) -> Option<FeeBps> {
    let (_, pips_str) = symbol.rsplit_once('_')?;
    let pips: u32 = pips_str.parse().ok()?;
    if pips >= univ4::PIPS_DENOMINATOR {
        return None;
    }
    let fee_bps = f64::from(pips) / 100.0;
    FeeBps::new(-fee_bps, fee_bps)
        .ok()
        .map(FeeBps::with_pool_input_fee)
}

/// Tier 0 (hyperliquid.gitbook.io/hyperliquid-docs/trading/fees), 2026-11.
/// A builder dex's perps (`XYZ.TSLAUSDCP`) pay twice the main dex's at the
/// standard fee scale. This cannot tell a market's own scale or growth mode;
/// a simulation reads them from the recording (`hyperliquid_builder_fees`).
/// HIP-4 outcome markets (`OUTCOME.<ID>_<SIDE>`) follow the spot tier (4/7 bps
/// at VIP 0) on closing/settling legs (0 bps on opening/minting; deployer
/// markets with `deployerFeeScale: "1.0"` pay 2x), so give custom fees in the
/// simulation spec when modeling deployer markets or closing-only asymmetry.
fn hyperliquid_fees(symbol: &str, perp: bool) -> Option<FeeBps> {
    let builder_dex = symbol.contains('.');
    match (perp, builder_dex) {
        (true, true) => hyperliquid_builder_fees(1.0, false),
        (true, false) => HYPERLIQUID_PERP_FEE_BPS,
        (false, _) => bps(4.0, 7.0),
    }
}

const HYPERLIQUID_PERP_FEE_BPS: Option<FeeBps> = bps(1.5, 4.5);

/// Tier 0 fees of a Hyperliquid builder dex's perp: the main dex's, times the
/// scale its deployer set, over 10 in growth mode
/// (hyperliquid.gitbook.io/hyperliquid-docs/trading/fees), 2026-12. `None` for
/// a scale no deployer can set.
pub fn hyperliquid_builder_fees(deployer_fee_scale: f64, growth_mode: bool) -> Option<FeeBps> {
    if !(0.0..=10.0).contains(&deployer_fee_scale) {
        return None;
    }
    let scale = if deployer_fee_scale < 1.0 {
        1.0 + deployer_fee_scale
    } else {
        2.0 * deployer_fee_scale
    };
    let divisor = if growth_mode { 10.0 } else { 1.0 };
    let main_dex = HYPERLIQUID_PERP_FEE_BPS?;
    FeeBps::new(
        main_dex.maker_bps() * scale / divisor,
        main_dex.taker_bps() * scale / divisor,
    )
    .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fees(instrument: &str) -> Option<(f64, f64)> {
        default_fee_bps(instrument).map(|fees| (fees.maker_bps(), fees.taker_bps()))
    }

    #[test]
    fn builder_dex_fees_follow_the_deployer_s_scale_and_growth_mode() {
        let fees = |scale, growth_mode| {
            hyperliquid_builder_fees(scale, growth_mode)
                .map(|fees| (fees.maker_bps(), fees.taker_bps()))
        };
        assert_eq!(fees(1.0, false), Some((3.0, 9.0)));
        assert_eq!(fees(1.0, true), Some((0.3, 0.9)));
        assert_eq!(fees(0.0, false), Some((1.5, 4.5)));
        assert_eq!(fees(0.5, false), Some((2.25, 6.75)));
        assert_eq!(fees(10.0, false), Some((30.0, 90.0)));
        for scale in [-0.1, 10.1, f64::NAN] {
            assert_eq!(fees(scale, false), None);
        }
    }

    /// Spot and perps on one venue pay different fees, told apart by
    /// `is_perp_symbol`, GBP-quoted spot included.
    #[test]
    fn spot_and_perps_pay_their_own_venue_s_fees() {
        for (instrument, expected) in [
            ("ARCUS.BTCUSDGP", (1.5, 4.5)),
            ("ATLAS.BTCUSDTP", (1.5, 4.5)),
            ("ATLAS.ZROUSDT", (4.0, 7.0)),
            ("BASED.BTCUSDTP", (1.5, 4.5)),
            ("BINANCE.BTCUSDT", (10.0, 10.0)),
            ("BINANCE.BTCUSDTP", (2.0, 5.0)),
            ("BINANCE.BTCGBP", (10.0, 10.0)),
            ("BITGET.BTCUSDT", (10.0, 10.0)),
            ("BITGET.BTCUSDTP", (2.0, 6.0)),
            ("BULLET.BTCUSDCP", (0.0, 0.0)),
            ("BULK.BTCUSDCP", (0.0, 3.5)),
            ("BYBIT.BTCUSDT", (10.0, 10.0)),
            ("CDC.BTCUSD", (25.0, 50.0)),
            ("CDC.BTCUSDP", (2.0, 4.0)),
            ("BYBIT.BTCUSDTP", (2.0, 5.5)),
            ("BYBIT.ETHGBP", (10.0, 10.0)),
            ("EXTENDED.BTCUSDC", (0.0, 5.5)),
            ("EXTENDED.BTCUSDCP", (0.0, 3.5)),
            ("GATE.BTCUSDT", (10.0, 10.0)),
            ("GATE.BTCUSDTP", (2.0, 5.0)),
            ("GUM.BTCUSDCP", (0.5, 3.5)),
            ("KUCOIN.BTCUSDT", (10.0, 10.0)),
            ("KUCOIN.BTCUSDTP", (2.0, 6.0)),
            ("OKX.BTCUSDT", (8.0, 10.0)),
            ("OKX.BTCUSDTP", (2.0, 5.0)),
            ("COINBASE.BTCUSD", (50.0, 90.0)),
            ("KRAKEN.BTCUSDP", (2.0, 5.0)),
            ("KRAKEN.BTCUSD", (40.0, 80.0)),
            ("HYPERLIQUID.BTCUSDCP", (1.5, 4.5)),
            ("HYPERLIQUID.HYPEUSDC", (4.0, 7.0)),
            ("HYPERLIQUID.XYZ.TSLAUSDCP", (3.0, 9.0)),
            ("HYPERLIQUID.OUTCOME.53892_YES", (4.0, 7.0)),
            ("HYPERLIQUID.OUTCOME.70373_NOP", (4.0, 7.0)),
            ("LIGHTER.BTCUSDCP", (0.4, 2.8)),
            ("KURU2.MONUSDC", (1.0, 2.0)),
            ("CRYSTAL.MONUSDC", (-0.5, 3.5)),
            ("AFPERPS.BTCUSDCP", (-0.5, 4.5)),
            ("HELLOTRADE.BTCUSDCP", (0.0, 4.0)),
            ("QFEX.AAPLUSDP", (5.0, 10.0)),
            ("UNIV3.143.MONUSDC_3000", (-30.0, 30.0)),
            ("UNIV4.143.MONUSDC_500", (-5.0, 5.0)),
            ("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C", (0.0, 0.0)),
            ("PENDLE.143.YT_SUSDE_28JAN2027_9BF15C", (0.0, 0.0)),
        ] {
            assert_eq!(fees(instrument), Some(expected), "{instrument}");
        }
    }

    /// KURU1 recordings, archived under `KURU`, still simulate.
    #[test]
    fn a_retired_venue_name_reads_as_its_current_one() {
        assert_eq!(fees("KURU.MONUSDC"), Some((1.0, 2.0)));
        assert_eq!(fees("KURU1.MONUSDC"), Some((1.0, 2.0)));
    }

    #[test]
    fn non_trading_and_unknown_venues_have_no_default() {
        for instrument in [
            "BASED.BTCUSDT",
            "DB.EQUSM.AAPL",
            "PHOENIX.SOLUSDCP",
            "POLYMARKET.TEST_YES_01234567",
            "PYTH.METAL.XAUUSD",
            "NOWHERE.BTCUSD",
            "BTCUSD",
            "ASTER.BTCUSDTP",
            "TRAVIX.BTCUSDCP",
            "UNIV3.143.MONUSDC_10000",
            // Slipstream suffixes tick spacing, not fee, and uses dynamic fees.
            "SLIPSTREAM.99901.KNTQHYPE_200",
            // Pendle LOB taker fees scale with time-to-expiry and implied rate.
            "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
        ] {
            assert_eq!(fees(instrument), None, "{instrument}");
        }
    }
}
