//! Each venue's size rules, as the strategy sizes reducing orders by them,
//! from the market parameters the venue reads at startup.

use monte_market_data::replay::{size_units_for_step, units_per_step};
use monte_strategy::OrderSizeRules;
use monte_venues::hellotrade::Instrument as HelloTradeInstrument;
use monte_venues::kuru::KuruOrderBookParams;

/// KURU2: `size_precision` raw size units per unit of base, and the
/// market's minimum order value in quote atoms.
pub fn kuru2_order_rules(params: &KuruOrderBookParams) -> OrderSizeRules {
    OrderSizeRules {
        size_units: Some(params.size_precision as f64),
        min_notional: params.kuru2.min_quote_notional as f64
            / 10f64.powi(params.quote_asset_decimals as i32),
        min_quantity: 0.0,
    }
}

/// Hyperliquid: whole lots of `10^-sz_decimals`. Main-dex perps enforce a
/// 10 USDC minimum notional; HIP-4 outcomes size in whole shares (`sz_decimals = 0`)
/// with a 1 USDC minimum notional, matching `min_order_notional` in simulation.
pub fn hyperliquid_order_rules(sz_decimals: u32, is_outcome: bool) -> OrderSizeRules {
    OrderSizeRules {
        size_units: Some(10f64.powi(sz_decimals as i32)),
        min_notional: if is_outcome {
            monte_venues::hyperliquid::OUTCOME_MIN_ORDER_NOTIONAL
        } else {
            monte_venues::hyperliquid::MIN_ORDER_NOTIONAL
        },
        min_quantity: 0.0,
    }
}

/// Aftermath Perpetuals: whole lots, and worth at least `min_order_usd_value`.
pub fn aftermath_order_rules(
    market: &monte_venues::aftermath_perps::order_entry::contracts::Market,
) -> OrderSizeRules {
    let lot_step = market.grid.lot_size as f64 / 1e9;
    OrderSizeRules {
        size_units: units_per_step(lot_step),
        min_notional: market.min_order_usd_value as f64 / 1e18,
        min_quantity: lot_step,
    }
}

/// Crystal: worth at least `min_size` in quote, matching what simulation reads
/// from the recorded market definition. Only resting orders must meet it; the
/// strategy exempts an Aggressor's (`min_notional_covers_ioc`).
pub fn crystal_order_rules(params: &monte_venues::crystal::CrystalMarketParams) -> OrderSizeRules {
    OrderSizeRules {
        size_units: None,
        min_notional: params.min_size as f64 / 10f64.powi(params.quote_decimals.into()),
        min_quantity: 0.0,
    }
}

/// HelloTrade: whole steps of `quantity_increment` (or `10^-quantity_precision`
/// when no increment is given), at least `min_quantity`, and worth at least
/// `MIN_ORDER_NOTIONAL`, matching simulation. An increment that is not one
/// over a whole number is an error here as in simulation: no size grid can
/// express it, and order entry would refuse every reducing order not on it.
pub fn hellotrade_order_rules(instrument: &HelloTradeInstrument) -> Result<OrderSizeRules, String> {
    let size_units =
        match instrument.quantity_increment {
            Some(step) => Some(units_per_step(step).ok_or_else(|| {
                format!("quantity_increment {step} is not one over a whole number")
            })?),
            None => (instrument.quantity_precision >= 0)
                .then(|| 10f64.powi(instrument.quantity_precision)),
        };
    let min_quantity = instrument
        .min_quantity
        .filter(|value| value.is_finite() && *value >= 0.0)
        .unwrap_or(0.0);
    Ok(OrderSizeRules {
        size_units,
        min_notional: monte_venues::hellotrade::MIN_ORDER_NOTIONAL,
        min_quantity,
    })
}

/// Kraken: whole lots of `10^-qty_precision`, at least `min_base_amount`
/// (`ordermin`), and worth at least `min_quote_amount` (`costmin`), matching
/// what simulation reads from the recorded market definition.
pub fn kraken_order_rules(definition: &monte_venues::kraken::MarketDefinition) -> OrderSizeRules {
    OrderSizeRules {
        size_units: Some(10f64.powi(definition.qty_precision as i32)),
        min_notional: minimum(&definition.min_quote_amount),
        min_quantity: minimum(&definition.min_base_amount),
    }
}

/// OKX: whole multiples of `lotSz * ctVal` (`1 / base_lot_step`), and at least
/// `minSz * ctVal`, matching what `recorded_size_rules` reads from OKX segment
/// headers.
pub fn okx_order_rules(info: &monte_venues::okx::OkxStartupInfo) -> OrderSizeRules {
    let size_units = (info.base_lot_step.is_finite() && info.base_lot_step > 0.0)
        .then_some(1.0 / info.base_lot_step);
    let min_quantity = if info.min_base_quantity.is_finite() && info.min_base_quantity >= 0.0 {
        info.min_base_quantity
    } else {
        0.0
    };
    OrderSizeRules {
        size_units,
        min_notional: 0.0,
        min_quantity,
    }
}

/// Based: whole lots of `LOT_SIZE.stepSize`, at least `minQty`, and worth at
/// least the `MIN_NOTIONAL` / `NOTIONAL` minimum, matching what simulation
/// reads from the recorded market definition (including Atlas markets with
/// `step_size > 1`, such as `100`).
pub fn based_order_rules(
    definition: &monte_venues::based::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    let step: f64 = definition
        .step_size
        .parse()
        .map_err(|e| format!("invalid step_size {:?}: {e}", definition.step_size))?;
    if !step.is_finite() || step <= 0.0 {
        return Err(format!("step_size {step} is not a positive finite number"));
    }
    let size_units = units_per_step(step).unwrap_or(1.0 / step);
    Ok(OrderSizeRules {
        size_units: Some(size_units),
        min_notional: minimum(&definition.min_notional),
        min_quantity: minimum(&definition.min_qty),
    })
}

/// Binance: whole lots of `LOT_SIZE.stepSize`, at least `minQty`, and worth at
/// least the `NOTIONAL` / `MIN_NOTIONAL` minimum, matching what simulation
/// reads from the recorded market definition.
pub fn binance_order_rules(
    definition: &monte_venues::binance::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    step_order_rules(
        "step_size",
        &definition.step_size,
        &definition.min_qty,
        &definition.min_notional,
    )
}

/// Bitget: whole steps of `qty_step`, at least `min_size`, and worth at least
/// `min_notional`, matching what `recorded_size_rules` gives simulation.
pub fn bitget_order_rules(
    definition: &monte_venues::bitget::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    step_order_rules(
        "qty_step",
        &definition.qty_step,
        &definition.min_size,
        &definition.min_notional,
    )
}

/// Bybit: whole steps of `qty_step`, at least `min_order_qty`, and worth at
/// least `min_notional`, matching what `recorded_size_rules` gives simulation.
pub fn bybit_order_rules(
    definition: &monte_venues::bybit::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    step_order_rules(
        "qty_step",
        &definition.qty_step,
        &definition.min_order_qty,
        &definition.min_notional,
    )
}

/// QFEX: whole steps of `quantity_step` and at least `min_quantity`, matching
/// what `recorded_size_rules` gives simulation.
pub fn qfex_order_rules(
    definition: &monte_venues::qfex::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    step_order_rules(
        "quantity_step",
        &definition.quantity_step,
        &definition.min_quantity,
        &None,
    )
}

/// Phoenix: whole base lots of `quantity_step`, and no minimum, matching
/// what `recorded_size_rules` gives simulation. A lot larger than one base
/// unit (a negative `baseLotsDecimals`) gives fewer than one unit per lot.
pub fn phoenix_order_rules(
    definition: &monte_venues::phoenix::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    let step: f64 = definition
        .quantity_step
        .parse()
        .map_err(|e| format!("invalid quantity_step {:?}: {e}", definition.quantity_step))?;
    if !(step.is_finite() && step > 0.0) {
        return Err(format!("quantity_step {step} is not a positive number"));
    }
    Ok(OrderSizeRules {
        size_units: Some(units_per_step(step).unwrap_or(1.0 / step)),
        min_notional: 0.0,
        min_quantity: 0.0,
    })
}

/// Kalshi: whole steps of `(0.01 or 1) * contract_size` and at least
/// `min_order_size * contract_size` in base units, matching what
/// `recorded_size_rules` gives simulation.
pub fn kalshi_order_rules(
    definition: &monte_venues::kalshi::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    let contract_size = definition.contract_size_f64()?;
    let wire_step = if definition.fractional_trading_enabled {
        0.01
    } else {
        1.0
    };
    let step = wire_step * contract_size;
    if !step.is_finite() || step <= 0.0 {
        return Err(format!(
            "Kalshi base size step {step} must be positive and finite"
        ));
    }
    let size_units = units_per_step(step).unwrap_or(1.0 / step);
    let wire_min: f64 = definition.min_order_size.parse().map_err(|_| {
        format!(
            "invalid Kalshi min_order_size {:?}",
            definition.min_order_size
        )
    })?;
    let min_qty = wire_min * contract_size;
    if !min_qty.is_finite() || min_qty <= 0.0 {
        return Err(format!("Kalshi base min_order_size {min_qty} must be > 0"));
    }
    Ok(OrderSizeRules {
        size_units: Some(size_units),
        min_notional: 0.0,
        min_quantity: min_qty,
    })
}

/// Travix: whole steps of `quantity_step`, at least `min_quantity`, and worth
/// at least `min_notional`, matching what `recorded_size_rules` gives
/// simulation.
pub fn travix_order_rules(
    definition: &monte_venues::travix::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    step_order_rules(
        "quantity_step",
        &definition.quantity_step,
        &definition.min_quantity,
        &definition.min_notional,
    )
}

/// Polymarket: 0.01-share lot grid (`SHARE_LOT_UNITS = 100.0`) and `min_order_size`
/// from the venue's live `/book` / `/markets` response, matching `recorded_size_rules`.
pub fn polymarket_order_rules(
    info: &monte_venues::polymarket::PolymarketMarketInfo,
) -> OrderSizeRules {
    let min_quantity = if info.min_order_size.is_finite() && info.min_order_size >= 0.0 {
        info.min_order_size
    } else {
        0.0
    };
    OrderSizeRules {
        size_units: Some(monte_venues::polymarket::units::SHARE_LOT_UNITS),
        min_notional: 0.0,
        min_quantity,
    }
}

pub(crate) fn step_order_rules(
    step_field: &str,
    step_text: &str,
    min_quantity: &Option<String>,
    min_notional: &Option<String>,
) -> Result<OrderSizeRules, String> {
    let step: f64 = step_text
        .parse()
        .map_err(|e| format!("invalid {step_field} {step_text:?}: {e}"))?;
    let size_units = size_units_for_step(step)
        .ok_or_else(|| format!("{step_field} {step} is neither 1/N nor a whole number"))?;
    Ok(OrderSizeRules {
        size_units: Some(size_units),
        min_notional: minimum(min_notional),
        min_quantity: minimum(min_quantity),
    })
}

/// A venue's optional decimal minimum; absent or unreadable means none.
fn minimum(text: &Option<String>) -> f64 {
    text.as_deref()
        .and_then(|text| text.parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value >= 0.0)
        .unwrap_or(0.0)
}

/// Coinbase: whole steps of `base_increment`, at least `base_min_size`, and
/// worth at least `quote_min_size`, matching what simulation reads from the
/// recorded market definition.
pub fn coinbase_order_rules(
    units: &monte_venues::coinbase::MarketUnits,
) -> Result<OrderSizeRules, String> {
    let size_units = units_per_step(units.base_increment).ok_or_else(|| {
        format!(
            "Coinbase {} base_increment {} is not 1/N for a whole number N",
            units.product_id, units.base_increment
        )
    })?;
    Ok(OrderSizeRules {
        size_units: Some(size_units),
        min_notional: units.quote_min_size.unwrap_or(0.0),
        min_quantity: units.base_min_size.unwrap_or(0.0),
    })
}

/// Extended: whole steps of `size_step` (`minOrderSizeChange`) and at least
/// `min_order_size`, matching what `recorded_size_rules` gives simulation.
pub fn extended_order_rules(
    info: &monte_venues::extended::ExtendedStartupInfo,
) -> Result<OrderSizeRules, String> {
    let step = info.units.size_step;
    let size_units = if let Some(units) = units_per_step(step) {
        units
    } else if step.is_finite() && step > 0.0 && (step - step.round()).abs() < 1e-9 {
        1.0 / step.round()
    } else {
        return Err(format!(
            "Extended {} size_step {step} is neither 1/N nor a whole number",
            info.base
        ));
    };
    Ok(OrderSizeRules {
        size_units: Some(size_units),
        min_notional: 0.0,
        min_quantity: info.units.min_order_size,
    })
}

/// Arcus: whole steps of `stepSize`, at least `minOrderSize`, and worth at
/// least `minOrderNotional`, matching what `recorded_size_rules` gives
/// simulation.
pub fn arcus_order_rules(
    definition: &monte_venues::arcus::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    step_order_rules(
        "quantity_step",
        &definition.quantity_step,
        &Some(definition.min_quantity.clone()),
        &Some(definition.min_notional.clone()),
    )
}

pub fn edgex_order_rules(
    market: &monte_venues::edgex::MarketDefinition,
) -> Result<OrderSizeRules, String> {
    let step: f64 = market
        .size_step
        .parse()
        .map_err(|_| "invalid EdgeX size step")?;
    let minimum = market
        .min_order_size
        .parse()
        .map_err(|_| "invalid EdgeX minimum")?;
    Ok(OrderSizeRules {
        size_units: Some(units_per_step(step).unwrap_or(1.0 / step)),
        min_quantity: minimum,
        min_notional: 0.0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Live Bitget sizing agrees with what simulation reads from a recording,
    /// whose segment header holds this definition.
    #[test]
    fn bitget_rules_match_the_recorded_size_rules() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data");
        let recorded = monte_market_data::replay::recorded_size_rules(&root, "BITGET.BTCUSDTP");
        let recorded = recorded.unwrap().expect("the fixture is recorded");
        let definition = r#"{"schema_version": 1, "instrument": "BITGET.BTCUSDTP",
            "category": "perp", "symbol": "BTCUSDT", "base": "BTC", "quote": "USDT",
            "tick_size": "0.1", "qty_step": "0.0001", "min_size": "0.0001", "min_notional": "5"}"#;
        let live = bitget_order_rules(&serde_json::from_str(definition).unwrap()).unwrap();
        assert_eq!(live.size_units, Some(10_000.0));
        assert_eq!(live.size_units, recorded.size_units);
        assert_eq!(Some(live.min_quantity), recorded.min_quantity);
        assert_eq!(Some(live.min_notional), recorded.min_notional);
    }

    /// Live Arcus sizing agrees with what simulation reads from a recording,
    /// whose segment header holds these values.
    #[test]
    fn arcus_rules_match_the_recorded_size_rules() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data");
        for (instrument, quantity_step, min_quantity, size_units) in [
            ("ARCUS.BTCUSDGP", "0.00000001", "0.0001", 100_000_000.0),
            ("ARCUS.NVDAUSDGP", "0.0000001", "0.01", 10_000_000.0),
        ] {
            let recorded = monte_market_data::replay::recorded_size_rules(&root, instrument);
            let recorded = recorded.unwrap().expect("the fixture is recorded");
            let live = arcus_order_rules(&monte_venues::arcus::MarketDefinition {
                schema_version: 1,
                instrument: instrument.into(),
                market: String::new(),
                market_id: 1,
                category: String::new(),
                base: String::new(),
                quote: "USDG".into(),
                tick_size: "0.1".into(),
                tick_tiers: Vec::new(),
                quantity_step: quantity_step.into(),
                min_quantity: min_quantity.into(),
                min_notional: "5".into(),
            })
            .unwrap();
            assert_eq!(live.size_units, Some(size_units));
            assert_eq!(live.size_units, recorded.size_units);
            assert_eq!(Some(live.min_quantity), recorded.min_quantity);
            assert_eq!(Some(live.min_notional), recorded.min_notional);
        }
    }

    /// Low-priced perpetuals trade in steps above one: 1000PEPEUSDT in
    /// hundreds.
    #[test]
    fn bybit_rules_take_a_step_above_one() {
        let definition = |qty_step: &str| monte_venues::bybit::MarketDefinition {
            schema_version: 2,
            instrument: "BYBIT.1000PEPEUSDTP".to_owned(),
            category: monte_venues::bybit::Category::Linear,
            symbol: "1000PEPEUSDT".to_owned(),
            base: "1000PEPE".to_owned(),
            quote: "USDT".to_owned(),
            tick_size: "0.0000010".to_owned(),
            qty_step: qty_step.to_owned(),
            min_order_qty: Some("100".to_owned()),
            min_notional: Some("5".to_owned()),
        };
        let rules = bybit_order_rules(&definition("100")).unwrap();
        assert_eq!(rules.min_quantity, 100.0);
        assert!(rules.is_on_grid(1_200.0));
        assert!(!rules.is_on_grid(1_250.0));
        assert_eq!(rules.on_grid(1_250.0), 1_200.0);
        assert_eq!(rules.on_grid(1_199.9999999999998), 1_200.0);
        assert!(bybit_order_rules(&definition("0.3")).is_err());
    }

    /// The KURU2 cbBTC market: 1e8 size units and a minimum of 10,000,000
    /// quote atoms at six decimals, so 10 USDC.
    #[test]
    fn kuru2_rules_come_from_the_market_scales() {
        use monte_venues::kuru::v2::{Kuru2Context, Kuru2Gas, slots::SlotBook};
        let params = KuruOrderBookParams {
            price_precision: 10,
            size_precision: 100_000_000,
            base_asset_decimals: 8,
            quote_asset_decimals: 6,
            kuru2: std::sync::Arc::new(Kuru2Context::new(
                1,
                "0x0000000000000000000000000000000000000001",
                1,
                10_000_000,
                Kuru2Gas::default(),
                SlotBook::default(),
            )),
        };
        let rules = kuru2_order_rules(&params);
        assert_eq!(rules.size_units, Some(1e8));
        assert_eq!(rules.min_notional, 10.0);
        assert!(!rules.meets_minimum(0.00000117, 61_256.0));
    }

    /// A 0.0001 BTC position near 60,000 is worth 6 USDC, under the minimum,
    /// so the strategy sends no order to reduce it. Sizes snap to `10^-sz_decimals`.
    #[test]
    fn hyperliquid_orders_must_be_worth_ten_usdc_and_on_size_grid() {
        let rules = hyperliquid_order_rules(5, false);
        assert_eq!(rules.size_units, Some(100_000.0));
        assert!(!rules.meets_minimum(0.0001, 60_000.0));
        assert!(rules.meets_minimum(0.0002, 60_000.0));
        assert_eq!(rules.on_grid(0.00009000000000000021), 0.00009);

        let outcome = hyperliquid_order_rules(0, true);
        assert_eq!(outcome.size_units, Some(1.0));
        assert_eq!(outcome.min_notional, 1.0);
        assert!(!outcome.meets_minimum(1.0, 0.5));
        assert!(outcome.meets_minimum(2.0, 0.5));
    }

    #[test]
    fn crystal_rules_take_the_market_minimum() {
        let rules = crystal_order_rules(&monte_venues::crystal::CrystalMarketParams {
            instrument: "CRYSTAL.MONUSDC".into(),
            market_address: monte_venues::crystal::MON_USDC_MARKET.to_owned(),
            base_decimals: 18,
            quote_decimals: 6,
            scale_factor: 1_000_000_000_000_000_000_000,
            tick_size: 1,
            max_price: 1_000_000_000_000_000,
            min_size: 5_000_000,
            market_type: 1,
        });
        assert_eq!(
            rules,
            OrderSizeRules {
                size_units: None,
                min_notional: 5.0,
                min_quantity: 0.0,
            }
        );
    }

    #[test]
    fn hellotrade_rules_use_increment_precision_and_min_quantity() {
        let base = HelloTradeInstrument {
            id: 1,
            activity_status: "ACTIVE".to_owned(),
            quote_currency: "USDC".to_owned(),
            price_precision: 2,
            quantity_precision: 8,
            min_quantity: Some(0.001),
            max_quantity: None,
            quantity_increment: Some(0.0001),
            max_order_value: None,
            max_depth: None,
            funding_max: None,
            funding_min: None,
            interest_rate: None,
            max_leverage: Some(20.0),
            stork_mark: None,
            stork_index: None,
        };
        let rules = hellotrade_order_rules(&base).unwrap();
        assert_eq!(rules.size_units, Some(10_000.0));
        assert_eq!(rules.min_quantity, 0.001);
        assert_eq!(rules.min_notional, 5.0);
        assert_eq!(rules.on_grid(0.00129), 0.0012);
        assert!(!rules.meets_minimum(0.0009, 60_000.0));
        assert!(rules.meets_minimum(0.001, 60_000.0));
        assert!(!rules.meets_minimum(0.001, 4_999.0));

        // Without quantity_increment, falls back to 10^quantity_precision.
        let no_increment = HelloTradeInstrument {
            quantity_increment: None,
            min_quantity: None,
            ..base.clone()
        };
        let rules = hellotrade_order_rules(&no_increment).unwrap();
        assert_eq!(rules.size_units, Some(1e8));
        assert_eq!(rules.min_quantity, 0.0);

        // An increment no size grid can express is refused, as simulation
        // refuses it, rather than falling back to 10^quantity_precision.
        for bad_step in [0.3, 10.0] {
            let non_unit = HelloTradeInstrument {
                quantity_increment: Some(bad_step),
                ..base.clone()
            };
            assert!(
                hellotrade_order_rules(&non_unit).is_err(),
                "step {bad_step} should be refused"
            );
        }
    }

    #[test]
    fn kraken_rules_use_qty_precision_ordermin_and_costmin() {
        let definition = monte_venues::kraken::MarketDefinition {
            maker_protection_millis: None,
            schema_version: 2,
            instrument: "KRAKEN.BTCUSD".to_owned(),
            pair: "BTC/USD".to_owned(),
            kind: "spot".to_owned(),
            base: "BTC".to_owned(),
            quote: "USD".to_owned(),
            price_precision: 1,
            qty_precision: 8,
            min_base_amount: Some("0.0001".to_owned()),
            min_quote_amount: Some("1.0".to_owned()),
            tick_size: Some("0.1".to_owned()),
        };
        let rules = kraken_order_rules(&definition);
        assert_eq!(rules.size_units, Some(1e8));
        assert_eq!(rules.min_quantity, 0.0001);
        assert_eq!(rules.min_notional, 1.0);
        assert!(!rules.meets_minimum(0.00005, 65_000.0));
        assert!(!rules.meets_minimum(0.0001, 5_000.0));
        assert!(rules.meets_minimum(0.0001, 65_000.0));
    }

    #[test]
    fn binance_rules_use_step_size_min_qty_and_min_notional() {
        let definition = monte_venues::binance::MarketDefinition {
            schema_version: 2,
            instrument: "BINANCE.BTCUSDT".into(),
            category: monte_venues::binance::Category::Spot,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            tick_size: "0.01000000".into(),
            step_size: "0.00001000".into(),
            min_qty: Some("0.00001000".into()),
            min_notional: Some("5.00000000".into()),
        };
        let rules = binance_order_rules(&definition).unwrap();
        assert_eq!(rules.size_units, Some(100_000.0));
        assert_eq!(rules.min_quantity, 0.00001);
        assert_eq!(rules.min_notional, 5.0);
        assert!(!rules.meets_minimum(0.00001, 100_000.0));
        assert!(rules.meets_minimum(0.0001, 100_000.0));
    }

    #[test]
    fn coinbase_rules_use_base_increment_and_minimums() {
        let units = monte_venues::coinbase::MarketUnits {
            product_id: "MON-USD".to_owned(),
            base_currency: "MON".to_owned(),
            quote_currency: "USD".to_owned(),
            quote_increment: 0.00001,
            price_decimals: 5,
            base_increment: 0.01,
            size_decimals: 2,
            base_min_size: Some(1.0),
            base_max_size: Some(1_000_000.0),
            quote_min_size: Some(1.0),
            quote_max_size: None,
        };
        let rules = coinbase_order_rules(&units).unwrap();
        assert_eq!(rules.size_units, Some(100.0));
        assert_eq!(rules.min_quantity, 1.0);
        assert_eq!(rules.min_notional, 1.0);
        assert!(!rules.meets_minimum(0.5, 5.0));
        assert!(!rules.meets_minimum(1.0, 0.5));
        assert!(rules.meets_minimum(2.0, 0.5));
    }

    #[test]
    fn extended_rules_use_exact_units_per_step() {
        let info = monte_venues::extended::ExtendedStartupInfo {
            kind: monte_venues::extended::MarketKind::Perp,
            base: "BTC".to_owned(),
            l2_vault: 1,
            l2_key: "0x1".to_owned(),
            units: monte_venues::extended::units::MarketUnits {
                price_tick: 1.0,
                price_decimals: 0,
                size_step: 0.00001,
                size_decimals: 5,
                min_order_size: 0.0001,
                max_limit_order_value: None,
            },
            starting_position: 0.0,
        };
        let rules = extended_order_rules(&info).unwrap();
        assert_eq!(rules.size_units, Some(100_000.0));
        assert_eq!(rules.min_quantity, 0.0001);
        assert_eq!(rules.min_notional, 0.0);
    }

    #[test]
    fn polymarket_rules_match_hundredth_share_step_and_min_order_size() {
        let info = monte_venues::polymarket::PolymarketMarketInfo {
            definition: monte_venues::polymarket::MarketDefinition {
                schema_version: 1,
                instrument: "POLYMARKET.TEST_YES_00000000".to_owned(),
                token_id: "12345".to_owned(),
                condition_id: "0x1".to_owned(),
                kind: "prediction".to_owned(),
                market_slug: "test".to_owned(),
                outcome: "Yes".to_owned(),
                quote: "USDC".to_owned(),
                tick_size: "0.01".to_owned(),
                min_order_size: "5".to_owned(),
                neg_risk: false,
            },
            rounding: monte_venues::polymarket::units::TickRounding::from_tick_str("0.01").unwrap(),
            min_order_size: 5.0,
        };
        let rules = polymarket_order_rules(&info);
        assert_eq!(rules.size_units, Some(100.0));
        assert_eq!(rules.min_quantity, 5.0);
        assert_eq!(rules.min_notional, 0.0);
        assert!(rules.meets_minimum(5.0, 0.50));
        assert!(!rules.meets_minimum(4.99, 0.50));
    }
}
