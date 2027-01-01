//! Assembling the Binance live venue (Spot or USD-M perpetual) from runtime
//! config and the environment.
//!
//! Market filters (`PRICE_FILTER`, `LOT_SIZE`, `NOTIONAL` / `MIN_NOTIONAL`)
//! are read from Binance's `exchangeInfo` at startup. Secrets come from
//! `api_key_env` (default `BINANCE_API_KEY`) and `api_secret_env` (default
//! `BINANCE_API_SECRET`) in `--secrets-env`; both HMAC-SHA256 secrets and
//! Ed25519 PKCS#8 PEM keys are supported. Startup claims a process lock on the
//! API key's fingerprint so two live strategies cannot share one key.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{BinanceCategoryConfig, BinanceNetworkConfig, BinanceVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::binance::{
    BinanceLiveConfig, BinanceNetwork, Category, connect_binance_live_venue,
};
use monte_venues::{signing::api_key_fingerprint, strategy_key};
use std::time::Duration;

pub fn binance_venue_config(venue: &VenueConfig) -> Result<&BinanceVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Binance(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn binance_shutdown_grace(venue: &BinanceVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn binance_network(venue: &BinanceVenueConfig) -> BinanceNetwork {
    match venue.network.unwrap_or_default() {
        BinanceNetworkConfig::Mainnet => BinanceNetwork::Mainnet,
        BinanceNetworkConfig::Testnet => BinanceNetwork::Testnet,
    }
}

pub fn binance_category(venue: &BinanceVenueConfig) -> Result<Category, String> {
    match venue.resolved_category() {
        Some(BinanceCategoryConfig::Spot) => Ok(Category::Spot),
        Some(BinanceCategoryConfig::Perp) => Ok(Category::Perp),
        None => Err("venue.category or a valid BINANCE.<symbol> instrument is required".to_owned()),
    }
}

/// Safe non-secret account label for wallet telemetry (`binance:<category>:<fingerprint>`),
/// after confirming both API key and secret env vars are set.
pub fn binance_account_label(venue: &BinanceVenueConfig) -> Result<String, String> {
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    let _api_secret = strategy_key::from_env_named(venue.api_secret_env())?;
    let category = binance_category(venue)?;
    Ok(format!(
        "binance:{}:{}",
        category.as_str(),
        api_key_fingerprint(&api_key)
    ))
}

/// Connect to Binance (Spot or USD-M perpetual) and start the worker venue.
pub fn build_binance_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = binance_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let symbol = venue
        .symbol
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.symbol"))?;
    let category = binance_category(venue).map_err(venue_error)?;
    let leverage = match category {
        Category::Perp => Some(
            venue
                .leverage
                .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32,
        ),
        Category::Spot => None,
    };
    let network = binance_network(venue);
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let api_secret = strategy_key::from_env_named(venue.api_secret_env()).map_err(venue_error)?;

    // Claim an exclusive lock on this API key so two strategies cannot share it.
    crate::wallet_lock::claim_binance_api_key(&api_key)?;
    let rest_url = network.rest_url(category).to_owned();
    // Claim the account too, so two keys on one account cannot both trade it.
    // Only Spot's `/api/v3/account` names the account (`uid`); USD-M's account
    // endpoint does not, so a perp reads the same `uid` there with its key.
    // Spot and USD-M wallets are separate, so each category has its own lock.
    match category {
        Category::Spot => {
            if let Some(uid) =
                monte_venues::binance::fetch_spot_account_uid(&rest_url, &api_key, &api_secret)
                    .map_err(venue_error)?
            {
                crate::wallet_lock::claim_binance_account("spot", uid)?;
            }
        }
        Category::Perp => match monte_venues::binance::fetch_spot_account_uid(
            network.rest_url(Category::Spot),
            &api_key,
            &api_secret,
        ) {
            Ok(Some(uid)) => crate::wallet_lock::claim_binance_account("perp", uid)?,
            // A futures-only key (such as a USD-M testnet key) cannot read
            // the Spot account; the API key lock still holds.
            Ok(None) | Err(_) => eprintln!(
                "Binance: cannot read the account uid with this key, so only the API key \
                 is locked; do not run another key on this account"
            ),
        },
    }

    let (live, definition) = connect_binance_live_venue(BinanceLiveConfig {
        instrument,
        category,
        symbol,
        tick_size,
        leverage,
        rest_url,
        ws_api_url: network.ws_api_url(category).to_owned(),
        usdm_user_stream_url: (category == Category::Perp)
            .then(|| network.usdm_user_stream_url().to_owned()),
        api_key,
        api_secret,
    })
    .map_err(|error| venue_error(error.to_string()))?;

    let order_rules = crate::order_rules::binance_order_rules(&definition).map_err(venue_error)?;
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
    RuntimeBuildError::Venue(format!("Binance: {message}"))
}
