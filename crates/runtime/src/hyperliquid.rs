//! Assembling the Hyperliquid live venue from runtime config and the
//! environment.
//!
//! The market's asset index and size decimals come from Hyperliquid; the config
//! names the instrument, its coin (`native_id`), its tick, and either
//! `leverage` (main-dex perps) or `target_base_quantity` (HIP-4 outcomes). The
//! only secret is `STRATEGY_PRIVATE_KEY`, from the `--secrets-env` file: it
//! signs every action. It is the account's own key, or an API wallet the
//! account approved, with the account in `account_address`; a sub-account or
//! vault, which has no key of its own, is named in `vault_address` and traded
//! with the master's key or API wallet. Startup refuses a
//! key or an account another live strategy holds. Perps need USDC in the perp
//! balance (cross margin, leverage set at startup); HIP-4 outcomes are fully
//! collateralized in spot USDC (`spotClearinghouseState`).

use crate::RuntimeBuildError;
use crate::order_rules::hyperliquid_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{HyperliquidNetworkConfig, HyperliquidVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::hyperliquid::{
    HyperliquidLiveConfig, HyperliquidNetwork, connect_hyperliquid_live_venue,
};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn hyperliquid_venue_config(
    venue: &VenueConfig,
) -> Result<&HyperliquidVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Hyperliquid(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn hyperliquid_shutdown_grace(venue: &HyperliquidVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn hyperliquid_network(venue: &HyperliquidVenueConfig) -> HyperliquidNetwork {
    match venue.network.unwrap_or_default() {
        HyperliquidNetworkConfig::Mainnet => HyperliquidNetwork::Mainnet,
        HyperliquidNetworkConfig::Testnet => HyperliquidNetwork::Testnet,
    }
}

/// The account the strategy trades, lowercase: `vault_address`, else
/// `account_address`, else the signing key's own address.
pub fn hyperliquid_account(venue: &HyperliquidVenueConfig, key_address: &str) -> String {
    venue
        .vault_address
        .as_deref()
        .or(venue.account_address.as_deref())
        .unwrap_or(key_address)
        .to_ascii_lowercase()
}

/// Connect to Hyperliquid and start the venue. Startup checks the market and
/// tick, cancels the orders the account already rests on the coin, sets
/// leverage for perps, and subscribes to the account's orders and fills; it
/// places no order.
pub fn build_hyperliquid_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = hyperliquid_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let coin = venue
        .native_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.native_id"))?;
    let is_outcome = venue.is_outcome();
    // Validation keeps leverage a whole number for perps and unset for outcomes.
    let leverage = if is_outcome {
        None
    } else {
        Some(
            venue
                .leverage
                .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32,
        )
    };
    let network = hyperliquid_network(venue);
    let private_key_hex =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    let key_address = strategy_key::address(&private_key_hex).map_err(venue_error)?;
    let account = hyperliquid_account(venue, &key_address);
    // The key's nonces and the account's balance are each one strategy's.
    crate::wallet_lock::claim(&key_address)?;
    crate::wallet_lock::claim_hyperliquid_account(&account)?;

    let (live, sz_decimals) = connect_hyperliquid_live_venue(HyperliquidLiveConfig {
        instrument,
        coin,
        tick_size,
        api_url: network.api_url().to_owned(),
        websocket_url: network.websocket_url().to_owned(),
        mainnet: network == HyperliquidNetwork::Mainnet,
        private_key_hex,
        account: Some(account),
        vault_address: venue.vault_address.clone(),
        leverage,
        skip_dead_man_arm: false,
        dms_refusal_policy: None,
    })
    .map_err(|error| venue_error(error.to_string()))?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        hyperliquid_order_rules(sz_decimals, is_outcome),
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Hyperliquid: {message}"))
}
