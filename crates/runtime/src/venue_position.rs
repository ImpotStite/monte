//! The position an account already holds when a live strategy starts.
//!
//! A strategy counts its position from its own fills, so a restart would
//! otherwise forget what the last run left on: it would quote as if flat while
//! the account is long or short, and its position limits and skew would act
//! on the wrong number. Each venue therefore reads the account once its
//! startup cancels have left nothing resting, so no fill can move it before
//! the first quote, and the strategy starts from it:
//!
//! - a perpetual (HelloTrade, Hyperliquid, Lighter, ATLAS, Bitget) from the
//!   account's position;
//! - a spot venue (KURU2, Crystal) from its base balance minus the venue's
//!   `target_base_quantity`, the balance it holds when flat. A fill moves the
//!   base balance by exactly its size, so a restart resumes the last run's
//!   inventory, while quote deposits and price moves leave it alone.
//!
//! Phoenix uses the order tracker's post-sweep stream snapshot. Other venues
//! use the wallet telemetry read.

use crate::wallet_telemetry::balance_reader;
use monte_config::VenueConfig;
use monte_core::InstrumentId;
use monte_venues::{strategy_key, wallet_balances::WalletBalance};
use std::collections::BTreeMap;

/// Where the strategy starts in `config`'s instrument, read from the account.
pub fn venue_starting_positions(
    config: &VenueConfig,
) -> Result<BTreeMap<InstrumentId, f64>, String> {
    let instrument = config
        .instrument()
        .ok_or("the venue names no instrument")?
        .clone();
    let read = match config {
        VenueConfig::Phoenix(venue) => {
            let position = crate::phoenix::take_starting_position(venue)?;
            return Ok(BTreeMap::from([(instrument, position)]));
        }
        VenueConfig::AftermathPerps(_)
        | VenueConfig::Arcus(_)
        | VenueConfig::EdgeX(_)
        | VenueConfig::Atlas(_)
        | VenueConfig::Bitget(_)
        | VenueConfig::HelloTrade(_)
        | VenueConfig::Lighter(_)
        | VenueConfig::Ondo(_)
        | VenueConfig::Qfex(_)
        | VenueConfig::Travix(_) => AccountRead::Position,
        VenueConfig::Hyperliquid(venue) if !venue.is_outcome() => AccountRead::Position,
        VenueConfig::Extended(venue)
            if venue
                .instrument
                .as_ref()
                .and_then(|i| i.as_str().split_once('.'))
                .is_some_and(|(_, sym)| monte_core::is_perp_symbol(sym)) =>
        {
            AccountRead::Position
        }
        VenueConfig::Kraken(venue) if venue.is_perp() => AccountRead::Position,
        VenueConfig::Okx(venue) if venue.is_perp() => AccountRead::Position,
        VenueConfig::Based(venue) if venue.is_perp() => AccountRead::Position,
        VenueConfig::Binance(venue) if venue.is_perp() => AccountRead::Position,
        VenueConfig::Kalshi(venue) if venue.is_perp() => AccountRead::Position,
        VenueConfig::Bybit(venue)
            if venue.category == Some(monte_config::BybitCategoryConfig::Linear) =>
        {
            AccountRead::Position
        }
        VenueConfig::Hyperliquid(_)
        | VenueConfig::Kuru2(_)
        | VenueConfig::Crystal(_)
        | VenueConfig::Kraken(_)
        | VenueConfig::Extended(_)
        | VenueConfig::Okx(_)
        | VenueConfig::Kalshi(_)
        | VenueConfig::Based(_)
        | VenueConfig::Binance(_)
        | VenueConfig::Bybit(_)
        | VenueConfig::Coinbase(_)
        | VenueConfig::Polymarket(_)
        | VenueConfig::Univ3(_)
        | VenueConfig::Univ4(_) => AccountRead::BaseBalance(config.target_base_quantity().ok_or(
            "venue.target_base_quantity is required to trade spot/outcomes live: set it to \
                 the base balance the account holds when flat",
        )?),
    };
    let address = account_address(config)?;
    let balances = balance_reader(config, address)?
        .read()
        .map_err(|error| format!("cannot read the account's balances: {error}"))?;
    let position = read.position(&balances)?;
    eprintln!("{instrument}: starting from the account's position {position}");
    Ok(BTreeMap::from([(instrument, position)]))
}

/// The account whose balances and position the strategy reads: the signing
/// key's own, on Hyperliquid the account an API wallet signs for, on Lighter
/// the configured account index, on Kraken the API key's fingerprint, on OKX,
/// Binance, Bitget, and Bybit a non-secret label once the API key and secret
/// are in the environment, and on Coinbase the CDP API key name.
pub(crate) fn account_address(config: &VenueConfig) -> Result<String, String> {
    if let VenueConfig::AftermathPerps(venue) = config {
        return crate::aftermath_perps::aftermath_perps_account(venue);
    }
    if let VenueConfig::Arcus(venue) = config {
        strategy_key::from_env_named(config.private_key_env())?;
        return crate::arcus::account_label(venue);
    }
    if let VenueConfig::EdgeX(v) = config {
        let account = crate::edgex::account(v)?;
        return Ok(format!("edgex-{}", account.account_id));
    }
    if let VenueConfig::Extended(venue) = config {
        return crate::extended::extended_account_label(venue);
    }
    if let VenueConfig::Atlas(venue) = config {
        strategy_key::from_env_named(config.private_key_env())?;
        return crate::atlas::atlas_account(venue);
    }
    if let VenueConfig::Polymarket(venue) = config {
        return crate::polymarket::polymarket_account_address(venue, config.private_key_env());
    }
    if let VenueConfig::Lighter(venue) = config {
        strategy_key::from_env_named(config.private_key_env())?;
        return crate::lighter::lighter_account(venue);
    }
    if matches!(config, VenueConfig::Kraken(_)) {
        return crate::kraken::kraken_account(config);
    }
    if let VenueConfig::Okx(venue) = config {
        return crate::okx::okx_account(venue);
    }
    if let VenueConfig::Bitget(venue) = config {
        return crate::bitget::bitget_account(venue);
    }
    if let VenueConfig::Based(venue) = config {
        return crate::based::based_account_label(venue);
    }
    if let VenueConfig::Binance(venue) = config {
        return crate::binance::binance_account_label(venue);
    }
    if let VenueConfig::Bybit(venue) = config {
        let api_key = strategy_key::from_env_named(venue.api_key_env())?;
        strategy_key::from_env_named(venue.api_secret_env())?;
        return Ok(crate::bybit::bybit_account_label(&api_key));
    }
    if let VenueConfig::Coinbase(venue) = config {
        strategy_key::from_env_named(config.private_key_env())?;
        return crate::coinbase::coinbase_api_key_name(venue);
    }
    if let VenueConfig::Ondo(v) = config {
        return Ok(v.account_id.clone());
    }
    if matches!(config, VenueConfig::Phoenix(_)) {
        return crate::phoenix::phoenix_authority(config);
    }
    if let VenueConfig::Qfex(venue) = config {
        return crate::qfex::qfex_account_label(venue);
    }
    if let VenueConfig::Kalshi(venue) = config {
        return crate::kalshi::kalshi_account_label(venue);
    }
    let key_address = strategy_key::from_env_named(config.private_key_env())
        .and_then(|key| strategy_key::address(&key))?;
    Ok(match config {
        VenueConfig::Hyperliquid(venue) => {
            crate::hyperliquid::hyperliquid_account(venue, &key_address)
        }
        _ => key_address,
    })
}

enum AccountRead {
    /// A perpetual's signed position.
    Position,
    /// A spot account's base balance less this target.
    BaseBalance(f64),
}

impl AccountRead {
    fn position(&self, balances: &[WalletBalance]) -> Result<f64, String> {
        match self {
            Self::Position => {
                let balance = balances
                    .iter()
                    .find(|balance| balance.kind == "position")
                    .ok_or("the account read reports no position")?;
                amount(balance)
            }
            Self::BaseBalance(target) => {
                // Spot readers report the base token first, then the quote.
                let base = balances
                    .first()
                    .ok_or("the account read reports no base balance")?;
                let held = amount(base)?;
                let position = held - target;
                eprintln!(
                    "{}: base balance {held} less target_base_quantity {target}",
                    base.asset
                );
                Ok(position)
            }
        }
    }
}

fn amount(balance: &WalletBalance) -> Result<f64, String> {
    balance
        .amount
        .parse::<f64>()
        .ok()
        .filter(|amount| amount.is_finite())
        .ok_or_else(|| {
            format!(
                "the account reports an invalid {} {} {}",
                balance.kind, balance.asset, balance.amount
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_config::RuntimeConfig;

    fn balance(asset: &str, amount: &str, kind: &str) -> WalletBalance {
        WalletBalance {
            asset: asset.into(),
            amount: amount.into(),
            kind: kind.into(),
        }
    }

    fn perp(position: &str) -> Vec<WalletBalance> {
        vec![
            balance("USDC", "200.78", "deposited collateral"),
            balance("BTC", position, "position"),
        ]
    }

    fn spot(base: &str) -> Vec<WalletBalance> {
        vec![
            balance("WETH", base, "deposited"),
            balance("USDC", "100", "deposited"),
        ]
    }

    #[test]
    fn phoenix_starts_from_the_tracker_even_when_rest_lags() {
        let venue = serde_json::from_str(r#"{"instrument":"PHOENIX.SOLUSDCP"}"#).unwrap();
        let lagging = AccountRead::Position.position(&perp("0")).unwrap();
        crate::phoenix::record_starting_position(&venue, -2.5);
        let config = VenueConfig::Phoenix(venue);
        let positions = venue_starting_positions(&config).unwrap();
        let position = positions[config.instrument().unwrap()];
        assert_eq!(position, -2.5);
        assert_ne!(position, lagging);
        assert!(
            venue_starting_positions(&config).is_err(),
            "cannot reuse an old startup"
        );
    }

    #[test]
    fn a_perpetual_starts_from_the_signed_position() {
        let read = AccountRead::Position;
        assert_eq!(read.position(&perp("-0.00339206")).unwrap(), -0.00339206);
        assert_eq!(read.position(&perp("0")).unwrap(), 0.0);
        assert!(read.position(&perp("NaN")).is_err());
        assert!(read.position(&perp("")).is_err());
        assert!(read.position(&perp("1")[..1]).is_err());
    }

    #[test]
    fn a_spot_account_starts_from_its_base_balance_less_the_target() {
        let read = AccountRead::BaseBalance(0.04);
        assert!((read.position(&spot("0.046")).unwrap() - 0.006).abs() < 1e-12);
        assert!((read.position(&spot("0.016")).unwrap() + 0.024).abs() < 1e-12);
        assert_eq!(read.position(&spot("0.04")).unwrap(), 0.0);
        assert!(read.position(&spot("NaN")).is_err());
        assert!(read.position(&[]).is_err());
    }

    fn runtime(venue: &str) -> RuntimeConfig {
        RuntimeConfig::from_json(&format!(
            r#"{{
              "strategy_id": "Strategy:test",
              "venue": {venue},
              "strategy": {{
                "actors": [{{"id": "Quoter:q", "type": "Quoter", "valuation": "Midpoint:fair",
                             "instrument": "KURU2.WETHUSDC", "quantity": 0.006,
                             "iterations_widen": 2, "iterations_max": 4, "baseline_edge_bps": 4,
                             "prop_skew_entry": 0.3, "prop_skew_exit": 0.15,
                             "prop_maintain": 0.4}}],
                "signals": [{{"id": "Midpoint:fair", "type": "Midpoint",
                              "instrument": "COINBASE.ETHUSD"}}],
                "feeds": [{{"instrument": "KURU2.WETHUSDC"}}, {{"instrument": "COINBASE.ETHUSD"}}],
                "pnl_monitor_params": {{"drawdown_reduce": 2, "drawdown_shutdown": 5}}
              }}
            }}"#
        ))
        .unwrap()
    }

    #[test]
    fn keyless_edgex_has_no_wallet_monitor() {
        let venue = VenueConfig::EdgeX(serde_json::from_str(
            r#"{"instrument":"EDGEX.BTCUSDCP","account_id":42,"contract_id":30000001,"tick_size":0.1,"api_key_env":"MONTE_MISSING_EDGEX_TEST_KEY"}"#,
        ).unwrap());
        assert!(account_address(&venue).is_err());
    }

    #[test]
    fn a_spot_venue_without_a_target_does_not_start() {
        let config = runtime(
            r#"{"type": "Kuru2", "instrument": "KURU2.WETHUSDC", "tick_size": 0.01,
                "market_address": "0x8121EE960066e4344A213F9aC7502395502aEe7a",
                "account_id": 54}"#,
        );
        let error = venue_starting_positions(&config.venues[0]).unwrap_err();
        assert!(
            error.contains("target_base_quantity is required"),
            "{error}"
        );
    }

    #[test]
    fn the_engine_starts_at_the_position_it_is_given() {
        let config = runtime(
            r#"{"type": "Kuru2", "instrument": "KURU2.WETHUSDC", "tick_size": 0.01,
                "market_address": "0x8121EE960066e4344A213F9aC7502395502aEe7a",
                "account_id": 54, "target_base_quantity": 0.04}"#,
        );
        let weth = InstrumentId::from("KURU2.WETHUSDC");
        let engine = crate::build_strategy_engine_starting_at(
            &config,
            &monte_signals::SignalRegistry::with_builtins(),
            3,
            BTreeMap::from([(weth.clone(), 0.006)]),
            BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(engine.strategy.position_for_instrument(&weth), 0.006);
        assert_eq!(
            engine.strategy.starting_positions_by_instrument(),
            &BTreeMap::from([(weth, 0.006)])
        );
    }

    #[test]
    fn hyperliquid_outcome_uses_target_base_quantity_and_base_balance() {
        let balances = vec![
            balance("+713380", "15", "deposited"),
            balance("USDC", "997.745", "deposited"),
        ];
        assert_eq!(
            AccountRead::BaseBalance(10.0).position(&balances).unwrap(),
            5.0
        );
        // A HIP-4 outcome config without target_base_quantity is refused before any network call.
        let venue = VenueConfig::Hyperliquid(monte_config::HyperliquidVenueConfig {
            instrument: Some(InstrumentId::from("HYPERLIQUID.OUTCOME.71338_YES")),
            tick_size: Some(0.001),
            native_id: Some("#713380".to_owned()),
            leverage: None,
            target_base_quantity: None,
            network: None,
            account_address: None,
            vault_address: None,
            shutdown_grace_secs: None,
            max_order_quantity: None,
            max_order_quote_notional: None,
            private_key_env: None,
        });
        let err = venue_starting_positions(&venue).unwrap_err();
        assert!(err.contains("target_base_quantity is required"), "{err}");
    }
}
