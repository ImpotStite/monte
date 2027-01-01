use crate::validation::{ValidationError, validate_env_names, validate_order_caps};
use monte_core::InstrumentId;
use serde::Deserialize;

/// Default environment variable holding Polymarket's L2 API key UUID (`POLY_API_KEY`).
pub const DEFAULT_POLYMARKET_API_KEY_ENV: &str = "POLYMARKET_API_KEY";
/// Default environment variable holding Polymarket's L2 API secret (`POLY_SIGNATURE` HMAC key).
pub const DEFAULT_POLYMARKET_API_SECRET_ENV: &str = "POLYMARKET_API_SECRET";
/// Default environment variable holding Polymarket's L2 API passphrase (`POLY_PASSPHRASE`).
pub const DEFAULT_POLYMARKET_API_PASSPHRASE_ENV: &str = "POLYMARKET_API_PASSPHRASE";

/// A Polymarket CLOB prediction-market outcome token, traded over Polymarket's
/// CLOB V2/V3 REST + authenticated User WebSocket API using an EVM signing key
/// (`private_key_env`, EIP-712 order signing) and L2 HMAC API credentials
/// (`api_key_env`, `api_secret_env`, `api_passphrase_env`).
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolymarketVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Native Polymarket CLOB ERC-1155 outcome token ID (`asset_id`, decimal digits).
    #[serde(default)]
    pub token_id: Option<String>,
    /// Price tick the strategy rounds to; startup checks it against Polymarket's
    /// live `/book` `tick_size`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Polygon network (`mainnet` default, or `amoy` testnet).
    #[serde(default)]
    pub network: Option<PolymarketNetworkConfig>,
    /// Wallet signature type (`eoa` default, `proxy`, `gnosis_safe`, or `poly1271`).
    #[serde(default)]
    pub signature_type: Option<PolymarketSignatureTypeConfig>,
    /// Smart-wallet / deposit-wallet funder address (`0x...`), required when
    /// `signature_type` is `proxy`, `gnosis_safe`, or `poly1271`.
    #[serde(default)]
    pub funder_address: Option<String>,
    /// Optional `0x`-prefixed 32-byte (`bytes32`) Polymarket builder attribution
    /// code included in signed V2/V3 orders (`Order.builder`); defaults to `None`
    /// (`0x00..00`, unattributed).
    #[serde(default)]
    pub builder_code: Option<String>,
    /// Sign against Protocol V2 `ExchangeV3` (EIP-712 domain version `"3"`);
    /// defaults to `false` (CTF Exchange V2 / NegRisk V2, domain version `"2"`).
    #[serde(default)]
    pub use_exchange_v3: Option<bool>,
    /// Enable automatic `POST /v1/heartbeats` every 5 s (Polymarket's server-side
    /// dead-man's switch). Defaults to `true`.
    #[serde(default)]
    pub enable_heartbeats: Option<bool>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Neutral outcome-share balance held when flat (required for live trading).
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Environment variable holding `POLY_API_KEY`; defaults to `POLYMARKET_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the L2 HMAC secret; defaults to `POLYMARKET_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
    /// Environment variable holding `POLY_PASSPHRASE`; defaults to `POLYMARKET_API_PASSPHRASE`.
    #[serde(default)]
    pub api_passphrase_env: Option<String>,
    /// Environment variable holding the EVM signing private key; defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl PolymarketVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_POLYMARKET_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_POLYMARKET_API_SECRET_ENV)
    }

    pub fn api_passphrase_env(&self) -> &str {
        self.api_passphrase_env
            .as_deref()
            .unwrap_or(DEFAULT_POLYMARKET_API_PASSPHRASE_ENV)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PolymarketNetworkConfig {
    #[default]
    Mainnet,
    Amoy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolymarketSignatureTypeConfig {
    #[default]
    Eoa,
    Proxy,
    GnosisSafe,
    Poly1271,
}

pub(crate) fn validate_polymarket_venue(
    venue: &PolymarketVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    match venue.instrument.as_ref() {
        None => errors.push(ValidationError::new(
            "venue.instrument",
            "missing string field",
        )),
        Some(instrument) if !instrument.as_str().starts_with("POLYMARKET.") => {
            errors.push(ValidationError::new(
                "venue.instrument",
                "Polymarket instruments start with POLYMARKET.",
            ));
        }
        Some(_) => {}
    }
    match venue.token_id.as_deref().map(str::trim) {
        None | Some("") => errors.push(ValidationError::new(
            "venue.token_id",
            "missing string field",
        )),
        Some(id) if id.len() > 80 || !id.bytes().all(|b| b.is_ascii_digit()) => {
            errors.push(ValidationError::new(
                "venue.token_id",
                "must be 1..=80 ASCII decimal digits",
            ));
        }
        Some(_) => {}
    }
    match venue.tick_size {
        None => errors.push(ValidationError::new(
            "venue.tick_size",
            "missing numeric field",
        )),
        Some(v) if !v.is_finite() || v <= 0.0 || v >= 1.0 => {
            errors.push(ValidationError::new(
                "venue.tick_size",
                "must be strictly between 0 and 1",
            ));
        }
        Some(_) => {}
    }
    let sig_type = venue.signature_type.unwrap_or_default();
    let has_funder = venue
        .funder_address
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    if sig_type != PolymarketSignatureTypeConfig::Eoa && !has_funder {
        errors.push(ValidationError::new(
            "venue.funder_address",
            "required when signature_type is proxy, gnosis_safe, or poly1271",
        ));
    }
    if let Some(addr) = venue.funder_address.as_deref().map(str::trim)
        && !addr.is_empty()
        && (!addr.starts_with("0x")
            || addr.len() != 42
            || !addr[2..].bytes().all(|b| b.is_ascii_hexdigit()))
    {
        errors.push(ValidationError::new(
            "venue.funder_address",
            "must be a 0x-prefixed 40-hex-char EVM address",
        ));
    }
    if let Some(code) = venue.builder_code.as_deref().map(str::trim)
        && !code
            .strip_prefix("0x")
            .or_else(|| code.strip_prefix("0X"))
            .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        errors.push(ValidationError::new(
            "venue.builder_code",
            "must be a 0x-prefixed 64-hex-char bytes32 builder code",
        ));
    }
    validate_env_names(
        &[
            (venue.api_key_env.as_deref(), "venue.api_key_env"),
            (venue.api_secret_env.as_deref(), "venue.api_secret_env"),
            (
                venue.api_passphrase_env.as_deref(),
                "venue.api_passphrase_env",
            ),
        ],
        errors,
    );
    if let Some(0) = venue.shutdown_grace_secs {
        errors.push(ValidationError::new(
            "venue.shutdown_grace_secs",
            "must be positive",
        ));
    }
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}
