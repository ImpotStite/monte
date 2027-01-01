use crate::validation::{
    validate_nonzero_options, validate_order_caps, validate_positive_option,
    validate_venue_instrument,
};
use crate::{ValidationError, VenueConfig};
use monte_core::InstrumentId;
use serde::Deserialize;

/// Default maximum Sui gas budget per Aftermath Perpetuals transaction
/// (0.025 SUI = 25,000,000 MIST, covering upfront storage deposits; unused
/// budget is never burned).
pub const DEFAULT_AFPERPS_MAX_GAS_BUDGET_MIST: u64 = 25_000_000;

/// Optional Aftermath v3 global builder code configuration.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AftermathBuilderCodeConfig {
    /// Numeric integrator ID assigned by `registry::register_integrator`.
    pub integrator_id: u32,
    /// Taker fee charged in basis points (e.g. `5.0` = 5 bps = 0.05%).
    pub integrator_fee_bps: f64,
}

/// Optional capability role constraint for Aftermath Perpetuals `AuthorityCap`.
///
/// When omitted, both owner (`admin`) and agent (`assistant`) wallets are
/// accepted automatically based on the on-chain `AuthorityCap` Move type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AftermathCapabilityRole {
    /// Owner capability (`AuthorityCap<ACCOUNT, ADMIN>`).
    Admin,
    /// Agent capability (`AuthorityCap<ACCOUNT, ASSISTANT>`): can place/cancel
    /// orders and manage margin, cannot withdraw collateral.
    Assistant,
}

/// How Monte `OrderType::Ioc` requests map onto Aftermath Perpetuals taking
/// order types.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AftermathIocOrderType {
    /// Limit order with `order_type = 3` (Immediate-or-Cancel): fills what
    /// crosses up to the limit price and drops any remainder.
    #[default]
    Ioc,
    /// Limit order with `order_type = 1` (Fill-or-Kill): fills completely at
    /// or better than the limit price or aborts atomically.
    Fok,
    /// Market order (`clearing_house::place_market_order`): crosses the book
    /// immediately without a limit price. Refused by validation: nothing
    /// bounds its fills, and the order manager refuses one past the
    /// strategy's IOC limit price.
    Market,
}

/// Sui passive-fill stream transport mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AftermathFeedMode {
    /// Finalized Sui gRPC v2 checkpoints (`SubscribeCheckpoints`, active today).
    #[default]
    Finalized,
    /// Pre-checkpoint executed-finality streaming via Aftermath's upcoming
    /// streaming API (`AftermathExecutedFeed`, coming soon).
    Executed,
}

fn default_max_gas_budget_mist() -> u64 {
    DEFAULT_AFPERPS_MAX_GAS_BUDGET_MIST
}

fn default_true() -> bool {
    true
}

/// An Aftermath Perpetuals market on Sui, executed via native Move PTBs over
/// Sui gRPC v2 (`sui.rpc.v2`) and GraphQL.
///
/// Supports both `ADMIN` (owner) and `ASSISTANT` (agent) `AuthorityCap`
/// wallets, classical Ed25519, post-quantum ML-DSA-65, 2-of-2 Hybrid
/// Ed25519+ML-DSA-65 multisig, and Sui Address Alias accounts, plus all
/// Aftermath order types (Post-Only GTC, Standard GTC, IOC, FOK, and Market).
/// Set `submit_enabled: false` to dry-run PTB assembly without broadcasting.
/// Low-latency pre-checkpoint streaming (`feed_mode: "executed"`) is wired
/// end-to-end and ready once Aftermath releases its streaming API.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AftermathPerpsVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must land on the market's price grid.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Sui fullnode gRPC endpoint (e.g. `https://fullnode.mainnet.sui.io:443`).
    #[serde(default)]
    pub grpc_url: Option<String>,
    /// Sui GraphQL endpoint for startup object/price-feed/position reads
    /// (defaults to `https://graphql.mainnet.sui.io/graphql`).
    #[serde(default)]
    pub graphql_url: Option<String>,
    /// Aftermath HTTP API base URL for market discovery/metadata (defaults to
    /// `https://aftermath.finance`).
    #[serde(default)]
    pub api_url: Option<String>,
    /// ClearingHouse shared object ID (`0x...`).
    #[serde(default)]
    pub market_id: Option<String>,
    /// Aftermath Perpetuals shared `Account<C>` object ID (`0x...`).
    #[serde(default)]
    pub account_id: Option<String>,
    /// `AuthorityCap<ACCOUNT, ASSISTANT|ADMIN>` party object ID (`0x...`).
    /// Both `ADMIN` (owner) and `ASSISTANT` (agent) wallets are supported.
    #[serde(default)]
    pub capability_id: Option<String>,
    /// Optional role pin (`"admin"` or `"assistant"`). Leave unset to accept
    /// either capability role automatically from the on-chain object.
    #[serde(default)]
    pub capability_role: Option<AftermathCapabilityRole>,
    /// Broadcast signed Sui transactions when running `--live`. Defaults to
    /// `true`; set `false` for a dry-run that builds PTBs without broadcasting.
    #[serde(default = "default_true")]
    pub submit_enabled: bool,
    /// How `OrderType::Ioc` requests execute on Aftermath (`"ioc"` or
    /// `"fok"`; defaults to `"ioc"`). Validation refuses `"market"`.
    #[serde(default)]
    pub ioc_order_type: AftermathIocOrderType,
    /// Optional target leverage (e.g. `5.0` for 5x), applied at startup via
    /// `clearing_house::set_position_initial_margin_ratio`.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Order expiration TTL in milliseconds (`expiration_timestamp_ms`).
    /// Recommended because Aftermath has no built-in dead-man switch.
    #[serde(default)]
    pub order_ttl_ms: Option<u64>,
    /// Move collateral from the account to the position when a session needs
    /// initial margin (default `true`).
    #[serde(default = "default_true")]
    pub allocate_missing_margin: bool,
    /// Return free collateral from the position to the account at session end
    /// (default `false`).
    #[serde(default)]
    pub deallocate_free_collateral: bool,
    /// Optional fixed gas price in MIST. Leave unset to pin to the epoch
    /// reference gas price (`epoch_RGP`) and avoid Aftermath's
    /// `priorityTakerFee` surcharge.
    #[serde(default)]
    pub gas_price_mist: Option<u64>,
    /// Maximum gas budget per transaction in MIST (must be > 0).
    #[serde(default = "default_max_gas_budget_mist")]
    pub max_gas_budget_mist: u64,
    /// Optional base `PriceFeedStorage` shared object ID (`0x...`). Auto-resolved
    /// via Sui GraphQL from `base_storage_id` if omitted.
    #[serde(default)]
    pub base_price_feed_id: Option<String>,
    /// Optional collateral `PriceFeedStorage` shared object ID (`0x...`).
    /// Auto-resolved via Sui GraphQL from `collateral_storage_id` if omitted.
    #[serde(default)]
    pub collateral_price_feed_id: Option<String>,
    /// Optional Move package override (`published-at`) for package upgrades
    /// ahead of a Monte release. Must be paired with `package_version_override`.
    #[serde(default)]
    pub call_package_override: Option<String>,
    #[serde(default)]
    pub package_version_override: Option<u64>,
    /// Optional Aftermath v3 builder code (`account::IntegratorInfo`).
    #[serde(default)]
    pub builder_code: Option<AftermathBuilderCodeConfig>,
    /// Sui passive-fill event stream mode (`"finalized"` default, or
    /// `"executed"` once Aftermath's streaming API is released).
    #[serde(default)]
    pub feed_mode: AftermathFeedMode,
    /// Optional Aftermath executed-finality stream URL (required when
    /// `feed_mode` is `"executed"`).
    #[serde(default)]
    pub stream_url: Option<String>,
    /// Optional environment variable holding the API key for `stream_url`.
    #[serde(default)]
    pub stream_api_key_env: Option<String>,
    /// How long an ambiguous submit waits to reconcile by digest before halting.
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    /// How long graceful shutdown waits for cancels to confirm.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the primary Sui signing key
    /// (`suiprivkey1...` Ed25519 or ML-DSA-65, Base64 `sui.keystore` key, or
    /// 32-byte hex Ed25519 key); defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
    /// Optional environment variable holding an ML-DSA-65 co-signing key for a
    /// 2-of-2 Hybrid Ed25519 + ML-DSA-65 multisig account.
    #[serde(default)]
    pub pq_private_key_env: Option<String>,
    /// Optional Sui Address Alias sender address (`0x...`) when the signer
    /// key(s) act as an on-chain alias for an existing account address.
    #[serde(default)]
    pub sender_address: Option<String>,
}

impl VenueConfig {
    pub fn as_aftermath_perps(&self) -> Option<&AftermathPerpsVenueConfig> {
        match self {
            Self::AftermathPerps(config) => Some(config),
            _ => None,
        }
    }
}

pub(crate) fn is_sui_object_id(value: &str) -> bool {
    value.strip_prefix("0x").is_some_and(|hex| {
        !hex.is_empty() && hex.len() <= 64 && hex.bytes().all(|b| b.is_ascii_hexdigit())
    })
}

fn validate_url(
    value: Option<&str>,
    path: &str,
    required: bool,
    errors: &mut Vec<ValidationError>,
) {
    match value.map(str::trim) {
        None if required => errors.push(ValidationError::new(path, "missing string field")),
        None => {}
        Some("") => errors.push(ValidationError::new(path, "must be non-empty")),
        Some(url) if !(url.starts_with("http://") || url.starts_with("https://")) => {
            errors.push(ValidationError::new(
                path,
                "must be an http:// or https:// URL",
            ));
        }
        Some(_) => {}
    }
}

fn validate_sui_id(
    value: Option<&str>,
    path: &str,
    required: bool,
    errors: &mut Vec<ValidationError>,
) {
    match value.map(str::trim) {
        None if required => errors.push(ValidationError::new(path, "missing string field")),
        None => {}
        Some("") => errors.push(ValidationError::new(path, "must be non-empty")),
        Some(id) if !is_sui_object_id(id) => {
            errors.push(ValidationError::new(
                path,
                "must be a 0x-prefixed Sui object ID (1..=64 hex digits)",
            ));
        }
        Some(_) => {}
    }
}

pub(crate) fn validate_aftermath_perps_venue(
    venue: &AftermathPerpsVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    validate_venue_instrument(
        venue.instrument.as_ref(),
        "AFPERPS.",
        "AftermathPerps",
        errors,
    );
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    if venue.leverage.is_some() {
        validate_positive_option(venue.leverage, "venue.leverage", errors);
    }
    validate_url(venue.grpc_url.as_deref(), "venue.grpc_url", true, errors);
    validate_url(
        venue.graphql_url.as_deref(),
        "venue.graphql_url",
        false,
        errors,
    );
    validate_url(venue.api_url.as_deref(), "venue.api_url", false, errors);
    if let Some(stream_url) = venue.stream_url.as_deref().map(str::trim) {
        if stream_url.is_empty() {
            errors.push(ValidationError::new(
                "venue.stream_url",
                "must be non-empty",
            ));
        } else if !(stream_url.starts_with("http://")
            || stream_url.starts_with("https://")
            || stream_url.starts_with("ws://")
            || stream_url.starts_with("wss://"))
        {
            errors.push(ValidationError::new(
                "venue.stream_url",
                "must be an http(s):// or ws(s):// URL",
            ));
        }
    } else if venue.feed_mode == AftermathFeedMode::Executed {
        errors.push(ValidationError::new(
            "venue.stream_url",
            "required when venue.feed_mode is \"executed\"",
        ));
    }
    validate_sui_id(venue.market_id.as_deref(), "venue.market_id", true, errors);
    validate_sui_id(
        venue.account_id.as_deref(),
        "venue.account_id",
        true,
        errors,
    );
    validate_sui_id(
        venue.capability_id.as_deref(),
        "venue.capability_id",
        true,
        errors,
    );
    validate_sui_id(
        venue.sender_address.as_deref(),
        "venue.sender_address",
        false,
        errors,
    );
    validate_sui_id(
        venue.base_price_feed_id.as_deref(),
        "venue.base_price_feed_id",
        false,
        errors,
    );
    validate_sui_id(
        venue.collateral_price_feed_id.as_deref(),
        "venue.collateral_price_feed_id",
        false,
        errors,
    );
    validate_sui_id(
        venue.call_package_override.as_deref(),
        "venue.call_package_override",
        false,
        errors,
    );
    if venue.call_package_override.is_some() != venue.package_version_override.is_some() {
        errors.push(ValidationError::new(
            "venue.call_package_override",
            "call_package_override and package_version_override must be set together",
        ));
    }
    if venue.package_version_override == Some(0) {
        errors.push(ValidationError::new(
            "venue.package_version_override",
            "must be positive",
        ));
    }
    if let Some(code) = &venue.builder_code
        && (!code.integrator_fee_bps.is_finite() || code.integrator_fee_bps < 0.0)
    {
        errors.push(ValidationError::new(
            "venue.builder_code.integrator_fee_bps",
            "must be a non-negative finite number",
        ));
    }
    if venue.gas_price_mist == Some(0) {
        errors.push(ValidationError::new(
            "venue.gas_price_mist",
            "must be positive",
        ));
    }
    if venue.max_gas_budget_mist == 0 {
        errors.push(ValidationError::new(
            "venue.max_gas_budget_mist",
            "must be positive",
        ));
    }
    if venue.ioc_order_type == AftermathIocOrderType::Market {
        // A market order carries no price, so nothing bounds its fills, while
        // the order manager still checks each fill against the strategy's
        // IOC limit price and refuses one past it: the position Monte tracks
        // would then drift from the chain's.
        errors.push(ValidationError::new(
            "venue.ioc_order_type",
            "\"market\" is not supported: it sends no limit price; use \"ioc\" or \"fok\"",
        ));
    }
    validate_nonzero_options(
        &[
            (venue.order_ttl_ms, "venue.order_ttl_ms"),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_validates_aftermath_perps_venue_config() {
        let json = serde_json::json!({
            "type": "AftermathPerps",
            "instrument": "AFPERPS.BTCUSDCP",
            "tick_size": 0.001,
            "grpc_url": "https://fullnode.mainnet.sui.io:443",
            "market_id": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1",
            "account_id": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "capability_id": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "order_ttl_ms": 60000,
            "leverage": 5.0,
            "builder_code": { "integrator_id": 7, "integrator_fee_bps": 2.5 }
        });
        let venue: VenueConfig = serde_json::from_value(json).unwrap();
        assert_eq!(venue.venue_type(), "AftermathPerps");
        let af = venue.as_aftermath_perps().unwrap();
        assert!(af.submit_enabled);
        assert_eq!(af.ioc_order_type, AftermathIocOrderType::Ioc);
        assert_eq!(af.feed_mode, AftermathFeedMode::Finalized);
        assert_eq!(af.capability_role, None);
        assert_eq!(af.max_gas_budget_mist, DEFAULT_AFPERPS_MAX_GAS_BUDGET_MIST);
        let mut errors = Vec::new();
        validate_aftermath_perps_venue(af, &mut errors);
        assert!(errors.is_empty(), "unexpected errors: {errors:?}");
    }

    #[test]
    fn rejects_invalid_ids_and_unpaired_package_override() {
        let json = serde_json::json!({
            "type": "AftermathPerps",
            "instrument": "HYPERLIQUID.BTCUSDCP",
            "grpc_url": "ws://bad-scheme",
            "market_id": "not-an-id",
            "account_id": "0x1",
            "capability_id": "0x2",
            "call_package_override": "0x3"
        });
        let venue: VenueConfig = serde_json::from_value(json).unwrap();
        let mut errors = Vec::new();
        validate_aftermath_perps_venue(venue.as_aftermath_perps().unwrap(), &mut errors);
        assert!(errors.iter().any(|e| e.path == "venue.instrument"));
        assert!(errors.iter().any(|e| e.path == "venue.grpc_url"));
        assert!(errors.iter().any(|e| e.path == "venue.market_id"));
        assert!(
            errors
                .iter()
                .any(|e| e.path == "venue.call_package_override")
        );
    }

    #[test]
    fn validates_wallet_roles_order_modes_and_executed_stream_config() {
        let json = serde_json::json!({
            "type": "AftermathPerps",
            "instrument": "AFPERPS.BTCUSDCP",
            "tick_size": 0.001,
            "grpc_url": "https://fullnode.mainnet.sui.io:443",
            "market_id": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1",
            "account_id": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "capability_id": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "capability_role": "admin",
            "ioc_order_type": "fok",
            "feed_mode": "executed",
            "stream_url": "https://stream.aftermath.finance",
            "pq_private_key_env": "SUI_PQ_PRIVATE_KEY",
            "sender_address": "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
        });
        let venue: VenueConfig = serde_json::from_value(json).unwrap();
        let af = venue.as_aftermath_perps().unwrap();
        assert_eq!(af.capability_role, Some(AftermathCapabilityRole::Admin));
        assert_eq!(af.ioc_order_type, AftermathIocOrderType::Fok);
        assert_eq!(af.feed_mode, AftermathFeedMode::Executed);
        let mut errors = Vec::new();
        validate_aftermath_perps_venue(af, &mut errors);
        assert!(errors.is_empty(), "unexpected errors: {errors:?}");

        // Executed mode without stream_url fails validation.
        let mut missing_stream = af.clone();
        missing_stream.stream_url = None;
        validate_aftermath_perps_venue(&missing_stream, &mut errors);
        assert!(errors.iter().any(|e| e.path == "venue.stream_url"));
    }

    #[test]
    fn refuses_market_ioc_orders_that_carry_no_limit_price() {
        let json = serde_json::json!({
            "type": "AftermathPerps",
            "instrument": "AFPERPS.BTCUSDCP",
            "tick_size": 0.001,
            "grpc_url": "https://fullnode.mainnet.sui.io:443",
            "market_id": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1",
            "account_id": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "capability_id": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "ioc_order_type": "market"
        });
        let venue: VenueConfig = serde_json::from_value(json).unwrap();
        let af = venue.as_aftermath_perps().unwrap();
        assert_eq!(af.ioc_order_type, AftermathIocOrderType::Market);
        let mut errors = Vec::new();
        validate_aftermath_perps_venue(af, &mut errors);
        assert_eq!(
            errors.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            ["venue.ioc_order_type"]
        );
    }
}
