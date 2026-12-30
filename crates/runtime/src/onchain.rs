//! What the on-chain worker venues (Crystal, Univ3, Univ4) take from the environment
//! (the `--secrets-env` file):
//!
//! - `RPC_URL`
//! - `STRATEGY_PRIVATE_KEY`, or the venue's `private_key_env`: this
//!   strategy's own key. The venue stops if the
//!   account's nonce moves under it, and startup refuses a wallet another live
//!   strategy holds.
//! - Optional `MAX_FEE_PER_GAS_WEI` and `MAX_PRIORITY_FEE_PER_GAS_WEI`; an unset
//!   max-fee cap follows `eth_gasPrice` up to the default 500 gwei ceiling, and
//!   an unset priority fee defaults to 2 gwei (see `monte_venues::evm::fees`).

use crate::RuntimeBuildError;
use monte_config::{ClmmGasConfig, CrystalGasConfig};
use monte_venues::clmm::venue::ClmmGas;
use monte_venues::crystal::CrystalGas;
use monte_venues::evm::fees::{self, FeeCaps};
use monte_venues::strategy_key;
use std::time::Duration;

/// How long a sent transaction may go unconfirmed before the venue stops.
pub(crate) const DEFAULT_PENDING_TIMEOUT: Duration = Duration::from_secs(30);
/// A cancel whose send got no receipt can take up to the pending timeout to
/// resolve, so graceful shutdown waits that long.
pub(crate) const DEFAULT_SHUTDOWN_GRACE: Duration = DEFAULT_PENDING_TIMEOUT;

/// Deliberately no `Debug`: it holds the signing key.
pub(crate) struct OnchainSecrets {
    pub(crate) rpc_url: String,
    pub(crate) private_key_hex: String,
    pub(crate) fees: FeeCaps,
}

impl OnchainSecrets {
    /// Read the secrets, with the key from `key_env`, and claim the key's
    /// wallet for this strategy. `venue` names the venue in errors.
    pub(crate) fn claim(venue: &str, key_env: &str) -> Result<Self, RuntimeBuildError> {
        Self::claim_with_rpc(
            venue,
            key_env,
            fees::rpc_url_from_env().map_err(|error| {
                RuntimeBuildError::Venue(format!("{venue}: {error}"))
            })?,
        )
    }

    /// Read the secrets for a multi-chain EVM venue on `chain_id`.
    pub(crate) fn claim_for_chain(
        venue: &str,
        chain_id: u64,
        key_env: &str,
    ) -> Result<Self, RuntimeBuildError> {
        let rpc_url = fees::rpc_url_for_chain_from_env(chain_id)
            .map_err(|error| RuntimeBuildError::Venue(format!("{venue}: {error}")))?;
        Self::claim_with_rpc(venue, key_env, rpc_url)
    }

    fn claim_with_rpc(
        venue: &str,
        key_env: &str,
        rpc_url: String,
    ) -> Result<Self, RuntimeBuildError> {
        let secret_error = |error: String| RuntimeBuildError::Venue(format!("{venue}: {error}"));
        let secrets = Self {
            rpc_url,
            private_key_hex: strategy_key::from_env_named(key_env).map_err(secret_error)?,
            fees: FeeCaps::from_env().map_err(|error| secret_error(error.to_string()))?,
        };
        let address = strategy_key::address(&secrets.private_key_hex).map_err(secret_error)?;
        crate::wallet_lock::claim(&address)?;
        Ok(secrets)
    }
}

/// `venue.gas` of a Uniswap venue, with unset limits at their defaults.
pub(crate) fn clmm_gas(gas: Option<ClmmGasConfig>) -> ClmmGas {
    let gas = gas.unwrap_or_default();
    let default = ClmmGas::default();
    ClmmGas {
        place: gas.place.unwrap_or(default.place),
        replace: gas.replace.unwrap_or(default.replace),
        cancel: gas.cancel.unwrap_or(default.cancel),
        ioc: gas.ioc.unwrap_or(default.ioc),
        cancel_all_base: gas.cancel_all_base.unwrap_or(default.cancel_all_base),
        cancel_all_per_order: gas
            .cancel_all_per_order
            .unwrap_or(default.cancel_all_per_order),
    }
}

/// `venue.gas` of a Crystal venue, with unset limits at their defaults.
pub(crate) fn crystal_gas(gas: Option<CrystalGasConfig>) -> CrystalGas {
    let gas = gas.unwrap_or_default();
    let default = CrystalGas::default();
    CrystalGas {
        place: gas.place.unwrap_or(default.place),
        replace: gas.replace.unwrap_or(default.replace),
        cancel: gas.cancel.unwrap_or(default.cancel),
        ioc: gas.ioc.unwrap_or(default.ioc),
    }
}

pub(crate) fn pending_timeout(secs: Option<u64>) -> Duration {
    secs.map_or(DEFAULT_PENDING_TIMEOUT, Duration::from_secs)
}

pub(crate) fn shutdown_grace(secs: Option<u64>) -> Duration {
    secs.map_or(DEFAULT_SHUTDOWN_GRACE, Duration::from_secs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configured_gas_limits_replace_only_their_own_default() {
        assert_eq!(clmm_gas(None), ClmmGas::default());
        assert_eq!(
            clmm_gas(Some(ClmmGasConfig {
                place: Some(700_000),
                ..ClmmGasConfig::default()
            })),
            ClmmGas {
                place: 700_000,
                ..ClmmGas::default()
            }
        );
        assert_eq!(crystal_gas(None), CrystalGas::default());
        assert_eq!(
            crystal_gas(Some(CrystalGasConfig {
                ioc: Some(1_200_000),
                ..CrystalGasConfig::default()
            })),
            CrystalGas {
                ioc: 1_200_000,
                ..CrystalGas::default()
            }
        );
    }
}
