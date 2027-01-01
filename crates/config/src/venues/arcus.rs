use super::NetworkConfig;
use crate::ValidationError;
use crate::validation::{
    validate_nonzero_options, validate_order_caps, validate_positive_option,
    validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;

/// An Arcus perpetual. Its key (`private_key_env`) is the Ed25519 private key
/// of an Arcus API key, in hex, not a wallet's.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArcusVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Arcus's name for the market, e.g. `BTC-USD`. Required.
    #[serde(default)]
    pub market: Option<String>,
    /// Price tick the strategy rounds to: a whole number of the market's
    /// `tickSize`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub network: Option<NetworkConfig>,
    /// The wallet address that owns the account. Required.
    #[serde(default)]
    pub account_address: Option<String>,
    /// Which of the wallet's subaccounts to trade, 0 (the default) to 9.
    #[serde(default)]
    pub account_index: u8,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the API key's private key; defaults to
    /// `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

pub(crate) fn validate_arcus_venue(venue: &ArcusVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "ARCUS.", "Arcus", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    if venue
        .market
        .as_deref()
        .is_none_or(|market| market.trim().is_empty())
    {
        errors.push(ValidationError::new(
            "venue.market",
            "missing the Arcus market name, e.g. BTC-USD",
        ));
    }
    let address = venue.account_address.as_deref().unwrap_or_default();
    if !address
        .strip_prefix("0x")
        .is_some_and(|hex| hex.len() == 40 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        errors.push(ValidationError::new(
            "venue.account_address",
            "expected the account's 0x-prefixed wallet address",
        ));
    }
    if venue.account_index > 9 {
        errors.push(ValidationError::new(
            "venue.account_index",
            "must be 0 to 9",
        ));
    }
    validate_nonzero_options(
        &[(venue.shutdown_grace_secs, "venue.shutdown_grace_secs")],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}
