//! Assembling the Polymarket CLOB live venue from runtime config and the environment.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{
    PolymarketNetworkConfig, PolymarketSignatureTypeConfig, PolymarketVenueConfig, VenueConfig,
};
use monte_strategy::OrderSizeRules;
use monte_venues::polymarket::{
    PolymarketApiCredentials, PolymarketLiveConfig, PolymarketNetwork, PolymarketSignatureType,
    PolymarketSigner, connect_polymarket_live_venue,
};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn polymarket_network(venue: &PolymarketVenueConfig) -> PolymarketNetwork {
    match venue.network.unwrap_or_default() {
        PolymarketNetworkConfig::Mainnet => PolymarketNetwork::Mainnet,
        PolymarketNetworkConfig::Amoy => PolymarketNetwork::Amoy,
    }
}

pub fn polymarket_signature_type(venue: &PolymarketVenueConfig) -> PolymarketSignatureType {
    match venue.signature_type.unwrap_or_default() {
        PolymarketSignatureTypeConfig::Eoa => PolymarketSignatureType::Eoa,
        PolymarketSignatureTypeConfig::Proxy => PolymarketSignatureType::Proxy,
        PolymarketSignatureTypeConfig::GnosisSafe => PolymarketSignatureType::GnosisSafe,
        PolymarketSignatureTypeConfig::Poly1271 => PolymarketSignatureType::Poly1271,
    }
}

pub fn polymarket_venue_config(
    venue: &VenueConfig,
) -> Result<&PolymarketVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Polymarket(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn polymarket_shutdown_grace(venue: &PolymarketVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn polymarket_credentials(
    venue: &PolymarketVenueConfig,
) -> Result<PolymarketApiCredentials, String> {
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    let api_secret = strategy_key::from_env_named(venue.api_secret_env())?;
    let passphrase = strategy_key::from_env_named(venue.api_passphrase_env())?;
    PolymarketApiCredentials::new(api_key, api_secret, passphrase)
}

/// Account identifier for Polymarket: the funder address when using a smart
/// wallet (`proxy` / `gnosis_safe` / `poly1271`), else the EOA signer address.
pub fn polymarket_account_address(
    venue: &PolymarketVenueConfig,
    private_key_env: &str,
) -> Result<String, String> {
    let key = strategy_key::from_env_named(private_key_env)?;
    let sig_type = polymarket_signature_type(venue);
    let signer = PolymarketSigner::new(
        &key,
        venue.funder_address.as_deref(),
        sig_type,
        polymarket_network(venue).chain_id(),
    )?;
    Ok(
        monte_venues::polymarket::signing::checksum_address(&signer.funder_address())
            .to_ascii_lowercase(),
    )
}

pub fn build_polymarket_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = polymarket_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let token_id = venue
        .token_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or(RuntimeBuildError::MissingField("venue.token_id"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let network = polymarket_network(venue);
    let signature_type = polymarket_signature_type(venue);
    let private_key_hex =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    let credentials = polymarket_credentials(venue).map_err(venue_error)?;

    // Claim signing key, funder account (if distinct), and API key BEFORE startup cancels.
    let signer = PolymarketSigner::new(
        &private_key_hex,
        venue.funder_address.as_deref(),
        signature_type,
        network.chain_id(),
    )
    .map_err(venue_error)?;
    let signer_addr = monte_venues::polymarket::signing::checksum_address(&signer.signer_address())
        .to_ascii_lowercase();
    let funder_addr = monte_venues::polymarket::signing::checksum_address(&signer.funder_address())
        .to_ascii_lowercase();
    crate::wallet_lock::claim(&signer_addr)?;
    crate::wallet_lock::claim_polymarket_key(&strategy_key::api_key_fingerprint(
        &credentials.api_key,
    ))?;
    crate::wallet_lock::claim_polymarket_account(&signer_addr)?;
    if funder_addr != signer_addr {
        crate::wallet_lock::claim_polymarket_account(&funder_addr)?;
    }

    let enable_heartbeats = venue.enable_heartbeats.unwrap_or(true);
    if !enable_heartbeats {
        monte_venues::events::dead_man_switch_off(
            "polymarket",
            "heartbeats disabled in the config",
        );
    }
    let (live, info) = connect_polymarket_live_venue(PolymarketLiveConfig {
        instrument,
        token_id,
        tick_size,
        network,
        signature_type,
        funder_address: venue.funder_address.clone(),
        private_key_hex,
        credentials,
        use_exchange_v3: venue.use_exchange_v3.unwrap_or(false),
        enable_heartbeats,
        builder_code: venue.builder_code.clone(),
        rest_url_override: None,
        ws_url_override: None,
    })
    .map_err(|err| venue_error(err.to_string()))?;

    let order_rules = crate::order_rules::polymarket_order_rules(&info);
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
    RuntimeBuildError::Venue(format!("Polymarket: {message}"))
}
