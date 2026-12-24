//! A Phoenix Eternal perpetual on Solana, traded by signing Phoenix program
//! instructions with a Solana wallet.

use crate::validation::{
    validate_env_names, validate_nonzero_options, validate_order_caps, validate_positive_option,
    validate_venue_instrument,
};
use crate::{ValidationError, VenueConfig};
use monte_core::InstrumentId;
use monte_core::fees::{MAX_FEE_BPS, valid_fee_bps};
use serde::Deserialize;

/// Compute units each transaction may use. Measured on mainnet: ~212k CU for
/// a 10-order `PlaceMultiLimitOrder` and ~101k CU for a 10-order
/// `CancelOrdersById`. Raise if transactions fail with
/// `ComputationalBudgetExceeded`.
pub const DEFAULT_PHOENIX_COMPUTE_UNIT_LIMIT: u32 = 400_000;
/// Default ceiling on dynamically polled v1 priority fees (0.0001 SOL).
pub const DEFAULT_PHOENIX_MAX_PRIORITY_FEE_LAMPORTS: u64 = 100_000;
/// Solana's per-transaction compute cap.
const MAX_COMPUTE_UNIT_LIMIT: u32 = 1_400_000;
/// Above the 1,024 distinct limits order entry lowers a cancel-all's by, so
/// every cancel-all keeps a nonzero compute budget.
const MIN_COMPUTE_UNIT_LIMIT: u32 = 2_048;

/// How final a Solana read or preflight must be.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PhoenixCommitmentConfig {
    Processed,
    #[default]
    Confirmed,
    Finalized,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhoenixVenueConfig {
    /// `PHOENIX.<BASE>USDCP`, e.g. `PHOENIX.SOLUSDCP`.
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; checked against the market's at
    /// startup.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Pins the market listing when its symbol was relisted.
    #[serde(default)]
    pub asset_id: Option<u32>,
    /// Solana JSON-RPC endpoint for reads, status polls, and sends.
    #[serde(default)]
    pub rpc_url: Option<String>,
    /// Extra JSON-RPC endpoints each transaction is also sent to.
    #[serde(default)]
    pub send_urls: Vec<String>,
    /// Phoenix API base URL (defaults to `https://perp-api.phoenix.trade`).
    #[serde(default)]
    pub rest_url: Option<String>,
    /// Phoenix API WebSocket (defaults to `wss://perp-api.phoenix.trade/v1/ws`).
    #[serde(default)]
    pub websocket_url: Option<String>,
    /// The Phoenix Eternal program (defaults to the mainnet program).
    #[serde(default)]
    pub program_id: Option<String>,
    /// The trader PDA's index for the wallet (0 unless the wallet has more
    /// than one trader account).
    #[serde(default)]
    pub trader_pda_index: u8,
    /// 0 is the cross-margin subaccount; others are isolated. Order entry
    /// trades the cross-margin subaccount only, so this must be 0.
    #[serde(default)]
    pub subaccount_index: u8,
    #[serde(default)]
    pub compute_unit_limit: Option<u32>,
    /// Fixed SIMD-0385 v1 priority fee, in total lamports. When unset, order
    /// entry polls `getRecentPrioritizationFees` in the background, clamped to
    /// `max_priority_fee_lamports`.
    #[serde(default)]
    pub priority_fee_lamports: Option<u64>,
    /// Ceiling on dynamically polled priority fees, in total lamports
    /// (default 100,000 lamports = 0.0001 SOL).
    #[serde(default)]
    pub max_priority_fee_lamports: Option<u64>,
    /// Send without the node's simulation. Faster, but a failing order is
    /// only known once its transaction lands, and a stale blockhash only
    /// once the chain passes its last valid block height.
    #[serde(default)]
    pub skip_preflight: bool,
    #[serde(default)]
    pub commitment: PhoenixCommitmentConfig,
    /// Fees charged to each fill, in bps. Set, they replace the fee a fill
    /// reports; unset, a fill is charged the fee its `tradeHistory` row
    /// reports, or, for a fill without one, the market's fees from the
    /// exchange view times the trader's fee override multiplier.
    #[serde(default)]
    pub maker_fee_bps: Option<f64>,
    #[serde(default)]
    pub taker_fee_bps: Option<f64>,
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the wallet's secret key, base58 (as
    /// Phantom exports it) or a JSON byte array (as `solana-keygen` writes
    /// it); defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
    /// A `solana-keygen` keypair file to sign with instead of
    /// `private_key_env`.
    #[serde(default)]
    pub keypair_path: Option<String>,
}

impl PhoenixVenueConfig {
    pub fn compute_unit_limit(&self) -> u32 {
        self.compute_unit_limit
            .unwrap_or(DEFAULT_PHOENIX_COMPUTE_UNIT_LIMIT)
    }

    pub fn max_priority_fee_lamports(&self) -> u64 {
        self.max_priority_fee_lamports
            .unwrap_or(DEFAULT_PHOENIX_MAX_PRIORITY_FEE_LAMPORTS)
    }
}

impl VenueConfig {
    pub fn as_phoenix(&self) -> Option<&PhoenixVenueConfig> {
        match self {
            Self::Phoenix(config) => Some(config),
            _ => None,
        }
    }
}

fn validate_url(
    value: Option<&str>,
    path: &str,
    schemes: &[&str],
    required: bool,
    errors: &mut Vec<ValidationError>,
) {
    match value.map(str::trim) {
        None if required => errors.push(ValidationError::new(path, "missing string field")),
        None => {}
        Some("") => errors.push(ValidationError::new(path, "must be non-empty")),
        Some(url) if !schemes.iter().any(|scheme| url.starts_with(scheme)) => {
            errors.push(ValidationError::new(
                path,
                format!("must start with {}", schemes.join(" or ")),
            ));
        }
        Some(_) => {}
    }
}

/// A base58 string as long as a 32-byte key.
fn is_base58_key(value: &str) -> bool {
    (32..=44).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'O' | b'I' | b'l'))
}

pub(crate) fn validate_phoenix_venue(
    venue: &PhoenixVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    validate_venue_instrument(venue.instrument.as_ref(), "PHOENIX.", "Phoenix", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    if venue.subaccount_index != 0 {
        errors.push(ValidationError::new(
            "venue.subaccount_index",
            "must be 0: Phoenix order entry trades the cross-margin subaccount only, not \
             isolated subaccounts",
        ));
    }
    const HTTP: &[&str] = &["http://", "https://"];
    validate_url(
        venue.rpc_url.as_deref(),
        "venue.rpc_url",
        HTTP,
        true,
        errors,
    );
    for (index, url) in venue.send_urls.iter().enumerate() {
        validate_url(
            Some(url),
            &format!("venue.send_urls[{index}]"),
            HTTP,
            true,
            errors,
        );
    }
    validate_url(
        venue.rest_url.as_deref(),
        "venue.rest_url",
        HTTP,
        false,
        errors,
    );
    validate_url(
        venue.websocket_url.as_deref(),
        "venue.websocket_url",
        &["ws://", "wss://"],
        false,
        errors,
    );
    if let Some(program) = venue.program_id.as_deref()
        && !is_base58_key(program.trim())
    {
        errors.push(ValidationError::new(
            "venue.program_id",
            "must be a base58 Solana program ID",
        ));
    }
    if let Some(limit) = venue.compute_unit_limit
        && !(MIN_COMPUTE_UNIT_LIMIT..=MAX_COMPUTE_UNIT_LIMIT).contains(&limit)
    {
        errors.push(ValidationError::new(
            "venue.compute_unit_limit",
            format!("must be between {MIN_COMPUTE_UNIT_LIMIT} and {MAX_COMPUTE_UNIT_LIMIT}"),
        ));
    }
    for (value, path) in [
        (venue.maker_fee_bps, "venue.maker_fee_bps"),
        (venue.taker_fee_bps, "venue.taker_fee_bps"),
    ] {
        if value.is_some_and(|bps| !valid_fee_bps(bps)) {
            errors.push(ValidationError::new(
                path,
                format!("must be in bps, below {MAX_FEE_BPS} in magnitude (2 is 0.02%)"),
            ));
        }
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
    validate_env_names(
        &[(venue.private_key_env.as_deref(), "venue.private_key_env")],
        errors,
    );
    if venue.private_key_env.is_some() && venue.keypair_path.is_some() {
        errors.push(ValidationError::new(
            "venue.keypair_path",
            "set private_key_env or keypair_path, not both",
        ));
    }
    if venue
        .keypair_path
        .as_deref()
        .is_some_and(|path| path.trim().is_empty())
    {
        errors.push(ValidationError::new(
            "venue.keypair_path",
            "must be non-empty",
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn venue(json: serde_json::Value) -> VenueConfig {
        serde_json::from_value(json).unwrap()
    }

    fn errors(config: &VenueConfig) -> Vec<String> {
        let mut errors = Vec::new();
        crate::validation::validate_venue(config, &mut errors);
        errors.into_iter().map(|error| error.to_string()).collect()
    }

    #[test]
    fn a_minimal_venue_validates_and_defaults() {
        let config = venue(serde_json::json!({
            "type": "Phoenix",
            "instrument": "PHOENIX.SOLUSDCP",
            "tick_size": 0.001,
            "rpc_url": "https://rpc.example",
            "maker_fee_bps": -0.5
        }));
        assert_eq!(errors(&config), Vec::<String>::new());
        let phoenix = config.as_phoenix().unwrap();
        assert_eq!(
            phoenix.compute_unit_limit(),
            DEFAULT_PHOENIX_COMPUTE_UNIT_LIMIT
        );
        assert_eq!(phoenix.commitment, PhoenixCommitmentConfig::Confirmed);
        assert_eq!(config.venue_type(), "Phoenix");
        assert_eq!(config.private_key_env(), "STRATEGY_PRIVATE_KEY");
    }

    #[test]
    fn refuses_bad_fields() {
        let config = venue(serde_json::json!({
            "type": "Phoenix",
            "instrument": "QFEX.SOLUSDCP",
            "tick_size": 0.001,
            "send_urls": ["wss://not-http"],
            "websocket_url": "https://not-ws",
            "program_id": "not a key",
            "compute_unit_limit": 2_000_000,
            "taker_fee_bps": 0.0005e9,
            "private_key_env": "KEY",
            "keypair_path": "/tmp/key.json",
            "subaccount_index": 1
        }));
        let errors = errors(&config).join("\n");
        for field in [
            "venue.instrument",
            "venue.rpc_url",
            "venue.send_urls[0]",
            "venue.websocket_url",
            "venue.program_id",
            "venue.compute_unit_limit",
            "venue.taker_fee_bps",
            "venue.keypair_path",
            "venue.subaccount_index",
        ] {
            assert!(errors.contains(field), "{field} not refused:\n{errors}");
        }
    }

    /// An isolated subaccount would trade collateral order entry does not
    /// fund or read.
    #[test]
    fn refuses_an_isolated_subaccount() {
        let with_subaccount = |index: u8| {
            venue(serde_json::json!({
                "type": "Phoenix",
                "instrument": "PHOENIX.SOLUSDCP",
                "tick_size": 0.001,
                "rpc_url": "https://rpc.example",
                "subaccount_index": index
            }))
        };
        assert_eq!(errors(&with_subaccount(0)), Vec::<String>::new());
        let errors = errors(&with_subaccount(3));
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(
            errors[0].contains("venue.subaccount_index") && errors[0].contains("cross-margin"),
            "{errors:?}"
        );
    }

    /// Multiple Phoenix (Solana) venues in one strategy can share a single
    /// cross-margin wallet via `keypair_path` or `private_key_env` because
    /// Solana uses recent blockhashes rather than sequential account nonces.
    #[test]
    fn multiple_phoenix_venues_may_share_a_solana_wallet() {
        let with_file = |instrument: &str, path: &str| {
            venue(serde_json::json!({
                "type": "Phoenix",
                "instrument": instrument,
                "tick_size": 0.001,
                "rpc_url": "https://rpc.example",
                "keypair_path": path
            }))
        };
        let with_env = |instrument: &str, env: &str| {
            venue(serde_json::json!({
                "type": "Phoenix",
                "instrument": instrument,
                "tick_size": 0.001,
                "rpc_url": "https://rpc.example",
                "private_key_env": env
            }))
        };
        let shared = |venues: &[VenueConfig]| {
            let mut errors = Vec::new();
            crate::validation::validate_separate_signing_keys(venues, true, &mut errors);
            errors
                .into_iter()
                .map(|error| error.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            shared(&[
                with_file("PHOENIX.SOLUSDCP", "/keys/a.json"),
                with_file("PHOENIX.BTCUSDCP", " /keys/a.json")
            ]),
            Vec::<String>::new()
        );
        assert_eq!(
            shared(&[
                with_env("PHOENIX.SOLUSDCP", "SOLANA_KEY"),
                with_env("PHOENIX.BTCUSDCP", "SOLANA_KEY")
            ]),
            Vec::<String>::new()
        );
    }
}
