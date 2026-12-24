//! Assembling the Phoenix Eternal live venue from runtime config and the
//! environment.

use crate::RuntimeBuildError;
use crate::order_rules::phoenix_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{PhoenixCommitmentConfig, PhoenixVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::phoenix::order_entry::{
    PROD_PROGRAM_ID, PhoenixBalanceParams, PhoenixLiveConfig, connect_phoenix_live_venue,
    fetch_definition_blocking,
};
use monte_venues::phoenix::{DEFAULT_REST_URL, DEFAULT_WS_URL};
use monte_venues::solana::{Commitment, Pubkey, SolanaSigner};
use std::cell::Cell;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

/// A shutdown's cancels land in a transaction and then show on the stream.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(20);

pub fn phoenix_venue_config(venue: &VenueConfig) -> Result<&PhoenixVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Phoenix(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn phoenix_shutdown_grace(venue: &PhoenixVenueConfig) -> Duration {
    venue
        .shutdown_grace_secs
        .map_or(DEFAULT_SHUTDOWN_GRACE, Duration::from_secs)
}

pub fn phoenix_rest_url(venue: &PhoenixVenueConfig) -> String {
    venue
        .rest_url
        .clone()
        .unwrap_or_else(|| DEFAULT_REST_URL.to_owned())
}

/// The wallet that signs: `keypair_path`'s keypair file, or the secret key
/// in `private_key_env` (base58, or a JSON byte array).
pub fn phoenix_signer(venue_config: &VenueConfig) -> Result<SolanaSigner, String> {
    let venue = venue_config
        .as_phoenix()
        .ok_or_else(|| "not a Phoenix venue".to_string())?;
    if let Some(path) = venue.keypair_path.as_deref() {
        return SolanaSigner::from_file(Path::new(path.trim()))
            .map_err(|error| format!("cannot read the Phoenix keypair file: {error}"));
    }
    let env = venue_config.private_key_env();
    let secret =
        std::env::var(env).map_err(|_| format!("missing Phoenix signing key env var {env}"))?;
    let secret = secret.trim();
    if secret.is_empty() {
        return Err(format!("Phoenix signing key env var {env} is empty"));
    }
    if secret.starts_with('[') {
        SolanaSigner::from_json_bytes(secret)
    } else {
        SolanaSigner::from_base58(secret)
    }
    .map_err(|error| format!("Phoenix signing key in {env}: {error}"))
}

/// The signing wallet's address, base58.
pub fn phoenix_authority(venue_config: &VenueConfig) -> Result<String, String> {
    phoenix_signer(venue_config).map(|signer| signer.pubkey().to_string())
}

fn program_id(venue: &PhoenixVenueConfig) -> Result<Pubkey, String> {
    let text = venue
        .program_id
        .as_deref()
        .unwrap_or(PROD_PROGRAM_ID)
        .trim();
    Pubkey::from_str(text).map_err(|error| format!("venue.program_id {text:?}: {error}"))
}

fn commitment(config: PhoenixCommitmentConfig) -> Commitment {
    match config {
        PhoenixCommitmentConfig::Processed => Commitment::Processed,
        PhoenixCommitmentConfig::Confirmed => Commitment::Confirmed,
        PhoenixCommitmentConfig::Finalized => Commitment::Finalized,
    }
}

/// What wallet telemetry reads for `venue_config`'s trader.
pub fn phoenix_balance_params(
    venue_config: &VenueConfig,
    authority: String,
) -> Result<PhoenixBalanceParams, String> {
    let venue = venue_config
        .as_phoenix()
        .ok_or_else(|| "not a Phoenix venue".to_string())?;
    let instrument = venue
        .instrument
        .as_ref()
        .ok_or_else(|| "venue.instrument is missing".to_string())?;
    let rest_url = phoenix_rest_url(venue);
    let definition = fetch_definition_blocking(&rest_url, instrument, venue.asset_id)?;
    Ok(PhoenixBalanceParams {
        rest_url,
        rpc_url: venue
            .rpc_url
            .clone()
            .ok_or_else(|| "venue.rpc_url is missing".to_string())?,
        authority,
        trader_pda_index: venue.trader_pda_index,
        subaccount_index: venue.subaccount_index,
        venue_symbol: definition.venue_symbol,
        instrument: instrument.to_string(),
        quantity_step: definition.quantity_step,
    })
}

// Live runtime builds one venue and immediately requests its starting
// position on the same thread. Pass the tracker snapshot once, scoped to
// this exact configuration, so a lagging REST read cannot replace it.
thread_local! {
    static STARTING_POSITION: Cell<Option<(PhoenixVenueConfig, f64)>> = const { Cell::new(None) };
}

pub(crate) fn record_starting_position(venue: &PhoenixVenueConfig, position: f64) {
    STARTING_POSITION.set(Some((venue.clone(), position)));
}

pub(crate) fn take_starting_position(venue: &PhoenixVenueConfig) -> Result<f64, String> {
    STARTING_POSITION
        .take()
        .filter(|(source, _)| source == venue)
        .map(|(_, position)| position)
        .ok_or_else(|| "no matching Phoenix order-entry startup position".to_string())
}

/// Connect to Phoenix and start the order-entry worker thread.
pub fn build_phoenix_live_venue(
    venue_config: &VenueConfig,
    remaining: &[VenueConfig],
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = phoenix_venue_config(venue_config)?;
    STARTING_POSITION.set(None);
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let rpc_url = venue
        .rpc_url
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.rpc_url"))?;
    let signer = phoenix_signer(venue_config).map_err(venue_error)?;
    // Only defer another market's sweep to a later worker on this trader.
    let mut pending_markets = Vec::new();
    let program = program_id(venue).map_err(venue_error)?;
    for config in remaining {
        let Some(other) = config.as_phoenix() else {
            continue;
        };
        if other.trader_pda_index == venue.trader_pda_index
            && other.subaccount_index == venue.subaccount_index
            && program_id(other).map_err(venue_error)? == program
            && phoenix_rest_url(other) == phoenix_rest_url(venue)
            && phoenix_signer(config).map_err(venue_error)?.pubkey() == signer.pubkey()
            && let Some(id) = &other.instrument
        {
            pending_markets.push((id.clone(), other.asset_id));
        }
    }
    crate::wallet_lock::claim_solana_wallet(&signer.pubkey().to_string())?;

    let (live, info) = connect_phoenix_live_venue(PhoenixLiveConfig {
        rpc_url,
        send_urls: venue.send_urls.clone(),
        rest_url: phoenix_rest_url(venue),
        ws_url: venue
            .websocket_url
            .clone()
            .unwrap_or_else(|| DEFAULT_WS_URL.to_owned()),
        signer,
        instrument,
        asset_id: venue.asset_id,
        program_id: program,
        pending_markets,
        trader_pda_index: venue.trader_pda_index,
        subaccount_index: venue.subaccount_index,
        compute_unit_limit: venue.compute_unit_limit(),
        priority_fee_lamports: venue.priority_fee_lamports,
        max_priority_fee_lamports: venue.max_priority_fee_lamports(),
        skip_preflight: venue.skip_preflight,
        commitment: commitment(venue.commitment),
        expected_tick_size: Some(tick_size),
        maker_fee_bps: venue.maker_fee_bps,
        taker_fee_bps: venue.taker_fee_bps,
        shutdown_grace: phoenix_shutdown_grace(venue),
    })
    .map_err(|error| venue_error(error.to_string()))?;
    eprintln!(
        "Phoenix trader {} (wallet {}): position {}, cancelled {} resting at startup, \
         fees {} / {} bps maker / taker",
        info.trader_account,
        info.authority,
        info.starting_position,
        info.cancelled_at_startup,
        info.maker_fee_bps,
        info.taker_fee_bps
    );

    let order_rules = phoenix_order_rules(&info.definition).map_err(venue_error)?;
    record_starting_position(venue, info.starting_position);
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
    RuntimeBuildError::Venue(format!("Phoenix: {message}"))
}
