//! Assembling the Bybit live venue (spot or linear perpetual) from runtime
//! config and the environment.
//!
//! Market units (`tickSize`, `qty_step`, `minOrderQty`, `minNotional`) come
//! from Bybit's `/v5/market/instruments-info` at startup. Credentials come
//! from `api_key_env` (default `BYBIT_API_KEY`) and `api_secret_env` (default
//! `BYBIT_API_SECRET`) in `--secrets-env`. Startup claims exclusive locks on
//! both the API key and the account's Bybit UID, so two strategies cannot
//! trade the same key or account.

use crate::RuntimeBuildError;
pub use crate::order_rules::bybit_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{BybitCategoryConfig, BybitNetworkConfig, BybitVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::bybit::{BybitLiveConfig, BybitNetwork, Category, connect_bybit_live_venue};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn bybit_venue_config(venue: &VenueConfig) -> Result<&BybitVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Bybit(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn bybit_shutdown_grace(venue: &BybitVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn bybit_network(venue: &BybitVenueConfig) -> BybitNetwork {
    match venue.network.unwrap_or_default() {
        BybitNetworkConfig::Mainnet => BybitNetwork::Mainnet,
        BybitNetworkConfig::Testnet => BybitNetwork::Testnet,
    }
}

pub fn bybit_category(category: BybitCategoryConfig) -> Category {
    match category {
        BybitCategoryConfig::Spot => Category::Spot,
        BybitCategoryConfig::Linear => Category::Linear,
    }
}

/// A non-secret label for telemetry (`WalletSnapshot.address`) that identifies
/// the API key without exposing it.
pub fn bybit_account_label(api_key: &str) -> String {
    let prefix: String = api_key.chars().take(4).collect();
    format!("bybit:{prefix}...")
}

/// Connect to Bybit and start the venue. Startup validates credentials,
/// instrument and tick, cancels resting orders on the symbol (refusing orders
/// on other symbols), sets leverage for linear perpetuals, reads starting
/// position/balance, and opens Private WS and Trade WS.
pub fn build_bybit_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = bybit_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let category = bybit_category(
        venue
            .category
            .ok_or(RuntimeBuildError::MissingField("venue.category"))?,
    );
    let symbol = venue
        .symbol
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.symbol"))?;
    let network = bybit_network(venue);
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let api_secret = strategy_key::from_env_named(venue.api_secret_env()).map_err(venue_error)?;

    // Claim both the API key and the account UID before connecting so a second
    // strategy on the same key or subaccount fails before touching resting
    // orders or leverage.
    crate::wallet_lock::claim_bybit_api_key(&api_key)?;
    let uid =
        monte_venues::bybit::query_api_uid_blocking(network.rest_url(), &api_key, &api_secret)
            .map_err(venue_error)?;
    crate::wallet_lock::claim_bybit_account(&uid)?;

    let (live, startup) = connect_bybit_live_venue(BybitLiveConfig {
        instrument,
        category,
        symbol,
        tick_size,
        leverage: venue.leverage,
        rest_url: network.rest_url().to_owned(),
        private_ws_url: network.private_ws_url().to_owned(),
        trade_ws_url: network.trade_ws_url().to_owned(),
        api_key,
        api_secret,
    })
    .map_err(|error| venue_error(error.to_string()))?;

    let order_rules = bybit_order_rules(&startup.definition).map_err(venue_error)?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Bybit: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_venues::bybit::MarketDefinition;

    #[test]
    fn order_rules_come_from_the_market_definition() {
        let def = MarketDefinition {
            schema_version: 2,
            instrument: "BYBIT.BTCUSDTP".to_owned(),
            category: Category::Linear,
            symbol: "BTCUSDT".to_owned(),
            base: "BTC".to_owned(),
            quote: "USDT".to_owned(),
            tick_size: "0.10".to_owned(),
            qty_step: "0.001".to_owned(),
            min_order_qty: Some("0.001".to_owned()),
            min_notional: Some("5".to_owned()),
        };
        let rules = bybit_order_rules(&def).unwrap();
        assert_eq!(rules.size_units, Some(1000.0));
        assert_eq!(rules.min_quantity, 0.001);
        assert_eq!(rules.min_notional, 5.0);
        assert!(!rules.meets_minimum(0.0005, 80_000.0));
        assert!(!rules.meets_minimum(0.001, 4_000.0));
        assert!(rules.meets_minimum(0.001, 80_000.0));
    }
}
