use crate::validation::{
    ValidationError, is_address, validate_nonzero_options, validate_order_caps,
    validate_positive_option, validate_required_string_option, validate_venue_instrument,
    validate_whole_leverage,
};
use monte_core::InstrumentId;
use serde::Deserialize;

/// A Hyperliquid main-dex perp or HIP-4 outcome market, traded over
/// Hyperliquid's websocket with actions the strategy key signs. The asset ID
/// and size decimals are read from Hyperliquid at startup, so only what it
/// cannot say is configured here.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HyperliquidVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; startup checks that its multiples
    /// near the market fit Hyperliquid's price grid.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// The coin as Hyperliquid spells it: a main-dex perp (`BTC`) or a HIP-4
    /// outcome side (`#713380`, where `encoding = 10 * outcome + side`).
    #[serde(default)]
    pub native_id: Option<String>,
    /// Cross-margin leverage for a main-dex perp, a whole number such as 5 for
    /// 5x. Startup sets it on the account. Required for perps; refused for
    /// fully-collateralized HIP-4 outcomes.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Neutral outcome-share balance held when flat (`>= 0`) for HIP-4
    /// outcomes. Required for outcomes; refused for perps.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<HyperliquidNetworkConfig>,
    /// The account traded when `STRATEGY_PRIVATE_KEY` is an API wallet the
    /// account approved; unset when the key is the account's own.
    #[serde(default)]
    pub account_address: Option<String>,
    /// The sub-account or vault traded, when the strategy trades one:
    /// Hyperliquid's `vaultAddress`, attached to every signed action. The key
    /// is then the master account's own key or an API wallet the master
    /// approved. Not with `account_address`.
    #[serde(default)]
    pub vault_address: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`crate::KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl HyperliquidVenueConfig {
    /// Whether this config targets a HIP-4 outcome market (`#<encoding>` or
    /// `HYPERLIQUID.OUTCOME.*`).
    pub fn is_outcome(&self) -> bool {
        self.native_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|coin| coin.starts_with('#'))
            || self
                .instrument
                .as_ref()
                .is_some_and(|inst| inst.as_str().starts_with("HYPERLIQUID.OUTCOME."))
    }
}

pub type HyperliquidNetworkConfig = super::NetworkConfig;

fn is_valid_outcome_coin(coin: &str) -> bool {
    const OUTCOME_ASSET_ID_OFFSET: u32 = 100_000_000;
    let Some(digits) = coin.strip_prefix('#') else {
        return false;
    };
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return false;
    }
    digits.parse::<u32>().is_ok_and(|encoding| {
        encoding % 10 <= 1 && OUTCOME_ASSET_ID_OFFSET.checked_add(encoding).is_some()
    })
}

pub(crate) fn validate_hyperliquid_venue(
    venue: &HyperliquidVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    validate_venue_instrument(
        venue.instrument.as_ref(),
        "HYPERLIQUID.",
        "Hyperliquid",
        errors,
    );
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(venue.native_id.as_deref(), "venue.native_id", errors);
    if let Some(raw) = venue.native_id.as_deref()
        && !raw.trim().is_empty()
        && raw != raw.trim()
    {
        errors.push(ValidationError::new(
            "venue.native_id",
            "must not have leading or trailing whitespace",
        ));
    }
    let trimmed_coin = venue.native_id.as_deref().map(str::trim);
    let coin_is_outcome = trimmed_coin.is_some_and(|coin| coin.starts_with('#'));
    let inst_is_outcome = venue
        .instrument
        .as_ref()
        .is_some_and(|inst| inst.as_str().starts_with("HYPERLIQUID.OUTCOME."));

    // Order entry trades main-dex perps (`BTC`) and HIP-4 outcomes (`#713380`).
    // Spot pairs (`@107`, `PURR/USDC`) and builder-dex perps (`xyz:TSLA`) are
    // refused.
    if let Some(coin) = trimmed_coin {
        if coin_is_outcome {
            if !is_valid_outcome_coin(coin) {
                errors.push(ValidationError::new(
                    "venue.native_id",
                    "HIP-4 outcome coin must be canonical '#<encoding>' with side 0 or 1",
                ));
            }
            if venue.instrument.is_some() && !inst_is_outcome {
                errors.push(ValidationError::new(
                    "venue.instrument",
                    "HIP-4 outcome coin requires a HYPERLIQUID.OUTCOME.* instrument",
                ));
            }
        } else if coin.starts_with('@') || coin.contains('/') || coin.contains(':') {
            errors.push(ValidationError::new(
                "venue.native_id",
                "must be a perp on Hyperliquid's main dex (such as BTC) or a HIP-4 outcome (#<encoding>)",
            ));
        } else if inst_is_outcome {
            errors.push(ValidationError::new(
                "venue.native_id",
                "HYPERLIQUID.OUTCOME.* instrument requires a HIP-4 '#<encoding>' native_id",
            ));
        }
    }

    if coin_is_outcome || inst_is_outcome {
        if let Some(tick) = venue.tick_size
            && tick.is_finite()
            && tick >= 1.0
        {
            errors.push(ValidationError::new(
                "venue.tick_size",
                "must be less than 1 for Hyperliquid HIP-4 outcome markets",
            ));
        }
        if venue.leverage.is_some() {
            errors.push(ValidationError::new(
                "venue.leverage",
                "Hyperliquid HIP-4 outcomes are fully collateralized and do not take leverage",
            ));
        }
        if venue.target_base_quantity.is_none() {
            errors.push(ValidationError::new(
                "venue.target_base_quantity",
                "required for Hyperliquid HIP-4 outcome markets",
            ));
        }
    } else {
        // Hyperliquid perps take whole leverage; its cap is checked at startup.
        validate_whole_leverage(venue.leverage, errors);
        if venue.target_base_quantity.is_some() {
            errors.push(ValidationError::new(
                "venue.target_base_quantity",
                "not used for Hyperliquid perps",
            ));
        }
    }

    if let Some(account) = venue.account_address.as_deref()
        && !is_address(account)
    {
        errors.push(ValidationError::new(
            "venue.account_address",
            "must be a 0x-prefixed 20-byte hex address",
        ));
    }
    if let Some(vault) = venue.vault_address.as_deref() {
        if !is_address(vault) {
            errors.push(ValidationError::new(
                "venue.vault_address",
                "must be a 0x-prefixed 20-byte hex address",
            ));
        }
        if venue.account_address.is_some() {
            errors.push(ValidationError::new(
                "venue.account_address",
                "not used with vault_address: the sub-account or vault is the account traded",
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
}
