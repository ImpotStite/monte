use crate::validation::{
    ValidationError, is_address, validate_nonzero_options, validate_order_caps,
    validate_positive_option, validate_required_string_option, validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;

/// `venue.gas`: gas limits of the venue's transactions, each defaulting to
/// `monte_venues::crystal::CrystalGas`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrystalGasConfig {
    #[serde(default)]
    pub place: Option<u64>,
    #[serde(default)]
    pub replace: Option<u64>,
    #[serde(default)]
    pub cancel: Option<u64>,
    #[serde(default)]
    pub ioc: Option<u64>,
}

/// A Crystal market traded through Crystal's router. Market parameters (scale
/// factor, tick, minimum size, token decimals) are read from chain at startup,
/// so only what the chain cannot say is configured here.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrystalVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must be a multiple of the chain tick.
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub market_address: Option<String>,
    /// Defaults to Crystal's mainnet router.
    #[serde(default)]
    pub router_address: Option<String>,
    /// Which Monad network the router is deployed on; defaults to mainnet.
    /// The default router is the mainnet deployment, so `testnet` needs
    /// `router_address`.
    #[serde(default)]
    pub network: Option<CrystalNetworkConfig>,
    /// Settle from Crystal deposited balances (true) or the wallet through a
    /// router approval (false). Required: the two need different funding.
    #[serde(default)]
    pub deposited_balances: Option<bool>,
    #[serde(default)]
    pub gas: Option<CrystalGasConfig>,
    /// How long a sent transaction may go unconfirmed before the venue stops.
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    /// How long graceful shutdown waits for cancels to confirm.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The base balance the account holds when flat. A live run starts at the
    /// account's base balance minus this, so a restart keeps the inventory
    /// the last run left, and quote deposits or price moves do not move it.
    /// Required to trade live: a spot account's balances are not a position
    /// without it.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`crate::KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
}

pub type CrystalNetworkConfig = super::NetworkConfig;

pub(crate) fn validate_crystal_venue(
    venue: &CrystalVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    validate_venue_instrument(venue.instrument.as_ref(), "CRYSTAL.", "Crystal", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(
        venue.market_address.as_deref(),
        "venue.market_address",
        errors,
    );
    match venue.router_address.as_deref() {
        Some(router) if !is_address(router) => errors.push(ValidationError::new(
            "venue.router_address",
            "must be a 0x-prefixed 20-byte address",
        )),
        Some(_) => {}
        None if venue.network == Some(CrystalNetworkConfig::Testnet) => errors.push(
            ValidationError::new(
                "venue.router_address",
                "required with network testnet: the default router is Crystal's mainnet deployment",
            ),
        ),
        None => {}
    }
    if venue.deposited_balances.is_none() {
        errors.push(ValidationError::new(
            "venue.deposited_balances",
            "required: true settles from Crystal deposits, false from the wallet",
        ));
    }
    let gas = venue.gas.unwrap_or_default();
    validate_nonzero_options(
        &[
            (gas.place, "venue.gas.place"),
            (gas.replace, "venue.gas.replace"),
            (gas.cancel, "venue.gas.cancel"),
            (gas.ioc, "venue.gas.ioc"),
            (venue.pending_timeout_secs, "venue.pending_timeout_secs"),
            (venue.shutdown_grace_secs, "venue.shutdown_grace_secs"),
        ],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}
