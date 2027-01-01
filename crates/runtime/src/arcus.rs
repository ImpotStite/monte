//! Assembling the Arcus live venue from runtime config and the environment.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard, offchain_shutdown_grace};
use monte_config::{ArcusVenueConfig, NetworkConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::arcus::{ArcusAccount, ArcusKey, ArcusLiveConfig, connect_arcus_live_venue};
use monte_venues::strategy_key;
use std::time::Duration;

pub(crate) fn urls(venue: &ArcusVenueConfig) -> (&'static str, &'static str) {
    ArcusLiveConfig::urls(venue.network.unwrap_or_default() == NetworkConfig::Testnet)
}

pub(crate) fn account(venue: &ArcusVenueConfig) -> Result<ArcusAccount, String> {
    let address = venue
        .account_address
        .as_deref()
        .ok_or("missing Arcus account_address")?;
    ArcusAccount::new(address, venue.account_index)
}

pub(crate) fn key(config: &VenueConfig) -> Result<ArcusKey, String> {
    ArcusKey::from_hex(&strategy_key::from_env_named(config.private_key_env())?)
}

/// Names the account in locks and telemetry. The same address and index are
/// different accounts on mainnet and testnet.
pub(crate) fn account_label(venue: &ArcusVenueConfig) -> Result<String, String> {
    let account = account(venue)?;
    let network = match venue.network.unwrap_or_default() {
        NetworkConfig::Mainnet => "arcus",
        NetworkConfig::Testnet => "arcus-testnet",
    };
    Ok(format!("{network}-{}-{}", account.address(), account.index))
}

/// Names the API key in locks, without revealing it.
pub(crate) fn key_label(key: &ArcusKey) -> String {
    format!(
        "arcus-key-{}",
        strategy_key::api_key_fingerprint(key.api_key())
    )
}

pub(crate) fn build(
    config: &VenueConfig,
    venue: &ArcusVenueConfig,
) -> Result<(WorkerLiveExecutionVenue, Duration, OrderSizeRules), RuntimeBuildError> {
    let error = |message: String| RuntimeBuildError::Venue(format!("Arcus: {message}"));
    let (instrument, tick_size) = crate::instrument_and_tick_size(config)?;
    let market = venue
        .market
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.market"))?;
    let key = key(config).map_err(error)?;
    // Before startup cancels another strategy's orders.
    crate::wallet_lock::claim_account(&key_label(&key))?;
    crate::wallet_lock::claim_account(&account_label(venue).map_err(error)?)?;
    let (rest_url, websocket_url) = urls(venue);
    let (live, startup) = connect_arcus_live_venue(ArcusLiveConfig {
        instrument,
        market,
        tick_size,
        rest_url: rest_url.into(),
        websocket_url: websocket_url.into(),
        account: account(venue).map_err(error)?,
        key,
    })
    .map_err(|failure| error(failure.to_string()))?;
    let rules = crate::order_rules::arcus_order_rules(&startup.definition).map_err(error)?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        offchain_shutdown_grace(venue.shutdown_grace_secs),
        rules,
    ))
}
