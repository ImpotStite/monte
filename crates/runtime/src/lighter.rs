//! Assembling the Lighter live venue from runtime config and the environment.
//!
//! The market's units and order minimums come from Lighter's `orderBooks`;
//! the config names the instrument, its market index, its tick, the account,
//! and the API key indexes. Each private key comes from a named environment
//! variable. The primary key signs account reads and maker traffic. Startup
//! refuses an API key or an account another live strategy holds. The account
//! needs USDC collateral; the venue trades the account's margin mode and
//! leverage as they are set on Lighter.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{LighterNetworkConfig, LighterVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::lighter::{
    LighterKeyMode, LighterLiveConfig, MarketDefinition, connect_lighter_live_venue,
    fetch_definition_blocking,
};
use monte_venues::strategy_key;
use std::time::Duration;

/// A Lighter deployment: mainnet is production.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LighterNetwork {
    pub rest_url: &'static str,
    pub websocket_url: &'static str,
    pub chain_id: u32,
}

pub fn lighter_network(venue: &LighterVenueConfig) -> LighterNetwork {
    match venue.network.unwrap_or_default() {
        LighterNetworkConfig::Mainnet => LighterNetwork {
            rest_url: "https://mainnet.zklighter.elliot.ai",
            websocket_url: "wss://mainnet.zklighter.elliot.ai/stream",
            chain_id: 304,
        },
        LighterNetworkConfig::Testnet => LighterNetwork {
            rest_url: "https://api.testnet.lighter.xyz",
            websocket_url: "wss://api.testnet.lighter.xyz/stream",
            chain_id: 300,
        },
    }
}

pub fn lighter_venue_config(venue: &VenueConfig) -> Result<&LighterVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Lighter(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

/// Cancels execute within the account tier's speed bump: none on Premium,
/// 300 ms on Standard.
pub fn lighter_shutdown_grace(venue: &LighterVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// The account traded, as the wallet telemetry and locks name it.
pub fn lighter_account(venue: &LighterVenueConfig) -> Result<String, String> {
    venue
        .account_index
        .map(|index| index.to_string())
        .ok_or_else(|| "venue.account_index is required".to_owned())
}

/// The index of the API key that signs for the venue: the maker's, when
/// takers have a key of their own.
pub fn lighter_api_key_index(venue: &LighterVenueConfig) -> Result<u8, RuntimeBuildError> {
    // Validation keeps it from 4 to 254.
    venue
        .primary_key()
        .map(|key| key.api_key_index)
        .or(venue.api_key_index.map(|index| index as u8))
        .ok_or(RuntimeBuildError::MissingField("venue.api_key_index"))
}

/// The market's order size rules: whole steps of `10^-size_decimals`, at
/// least `min_base_amount`, and worth at least `min_quote_amount`, as the
/// venue checks them before an order rests. A simulation reads the same
/// limits from the recording's market definition.
pub fn lighter_order_rules(definition: &MarketDefinition) -> OrderSizeRules {
    let number = |text: &Option<String>| {
        text.as_deref()
            .and_then(|text| text.parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value >= 0.0)
            .unwrap_or(0.0)
    };
    OrderSizeRules {
        size_units: Some(10f64.powi(definition.size_decimals as i32)),
        min_notional: number(&definition.min_quote_amount),
        min_quantity: number(&definition.min_base_amount),
    }
}

/// Connect to Lighter and start the venue. Startup checks the market, tick
/// and API key, cancels the orders the account already rests, and subscribes
/// to the account's orders, trades and transactions; it places no order.
pub fn build_lighter_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = lighter_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let market_index = venue
        .market_index
        .ok_or(RuntimeBuildError::MissingField("venue.market_index"))?;
    let account_index = venue
        .account_index
        .ok_or(RuntimeBuildError::MissingField("venue.account_index"))?;
    let api_key_index = lighter_api_key_index(venue)?;
    let network = lighter_network(venue);
    let api_private_key_hex =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    // The API key's nonces and the account's balance are each one strategy's.
    crate::wallet_lock::claim_lighter_api_key(account_index, api_key_index)?;
    crate::wallet_lock::claim_lighter_account(account_index)?;
    let key_mode = if let Some(key) = venue.taker_key() {
        crate::wallet_lock::claim_lighter_api_key(account_index, key.api_key_index)?;
        let secret = strategy_key::from_env_named(&key.private_key_env).map_err(venue_error)?;
        LighterKeyMode::SplitMakerTaker {
            taker_index: key.api_key_index,
            taker_secret: secret,
        }
    } else if venue.api_keys.is_some() {
        LighterKeyMode::Generic
    } else {
        LighterKeyMode::Legacy
    };
    let definition = fetch_definition(network.rest_url, market_index)?;
    let order_rules = lighter_order_rules(&definition);
    let live = connect_lighter_live_venue(LighterLiveConfig {
        key_mode,
        instrument,
        definition,
        tick_size,
        rest_url: network.rest_url.to_owned(),
        websocket_url: network.websocket_url.to_owned(),
        chain_id: network.chain_id,
        api_private_key_hex,
        account_index,
        api_key_index,
    })
    .map_err(|error| venue_error(error.to_string()))?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

/// The market's definition, read once from `orderBooks`.
fn fetch_definition(
    rest_url: &str,
    market_index: i64,
) -> Result<MarketDefinition, RuntimeBuildError> {
    fetch_definition_blocking(rest_url, market_index).map_err(venue_error)
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Lighter: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_venues::lighter::MarketKind;

    #[test]
    fn order_rules_come_from_the_market_definition() {
        let definition = MarketDefinition {
            schema_version: 2,
            instrument: "LIGHTER.MONUSDCP".to_owned(),
            market_index: 91,
            kind: MarketKind::Perp,
            venue_symbol: "MON".to_owned(),
            base: "MON".to_owned(),
            quote: "USDC".to_owned(),
            size_decimals: 1,
            price_decimals: 5,
            min_base_amount: Some("250.0".to_owned()),
            min_quote_amount: Some("10.000000".to_owned()),
        };
        let rules = lighter_order_rules(&definition);
        assert_eq!(rules.size_units, Some(10.0));
        assert_eq!(rules.min_quantity, 250.0);
        assert_eq!(rules.min_notional, 10.0);
        assert!(!rules.meets_minimum(249.9, 0.05));
        assert!(rules.meets_minimum(1100.0, 0.0098));
    }
}
