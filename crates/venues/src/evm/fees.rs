//! EIP-1559 fees and the RPC endpoint, as the on-chain venues read them from a
//! strategy's `--secrets-env` file.
//!
//! The names are the same on every venue because the file is already scoped
//! to one strategy on one venue.
//!
//! Monad charges `gas_limit * min(max_fee, base_fee + priority_fee)`. Either
//! cap may be fixed. An unset max-fee cap follows `eth_gasPrice` (refreshed on
//! a background thread so sends never wait on it) plus a quarter, clamped to
//! [`DEFAULT_MAX_FEE_PER_GAS_WEI`]. An unset priority fee defaults to
//! [`DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI`] (clamped to `max_fee_per_gas`),
//! never the full `eth_gasPrice`.

use super::EvmError;
use super::rpc::JsonRpc;
use serde_json::json;
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::thread;
use std::time::Duration;

pub const RPC_URL: &str = "RPC_URL";
pub const RECONCILE_RPC_URL: &str = "RECONCILE_RPC_URL";
pub const MAX_FEE_PER_GAS_WEI: &str = "MAX_FEE_PER_GAS_WEI";
pub const MAX_PRIORITY_FEE_PER_GAS_WEI: &str = "MAX_PRIORITY_FEE_PER_GAS_WEI";

/// Default absolute ceiling on `max_fee_per_gas` (500 gwei) when neither
/// `MAX_FEE_PER_GAS_WEI` nor a venue fee cap is configured.
pub const DEFAULT_MAX_FEE_PER_GAS_WEI: u128 = 500_000_000_000;

/// Default `max_priority_fee_per_gas` (2 gwei) when
/// `MAX_PRIORITY_FEE_PER_GAS_WEI` (and any venue priority-fee cap) is unset.
/// Clamped to `max_fee_per_gas` so EIP-1559's `priority_fee <= max_fee`
/// invariant always holds.
pub const DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI: u128 = 2_000_000_000;

const GAS_PRICE_REFRESH: Duration = Duration::from_secs(1);

/// The RPC endpoint from `RPC_URL`. Refuses non-`https://` URLs so a
/// plaintext endpoint cannot be MITM'd.
pub fn rpc_url_from_env() -> Result<String, EvmError> {
    rpc_url(&process_env)
}

/// The RPC endpoint from a named environment variable (`https://` required).
pub fn rpc_url_from_env_named(env_name: &str) -> Result<String, EvmError> {
    rpc_url_named(&process_env, env_name)
}

/// The RPC endpoint for `chain_id`, resolved via its chain registry env var.
pub fn rpc_url_for_chain_from_env(chain_id: u64) -> Result<String, EvmError> {
    let chain = super::chains::require_chain("EVM", chain_id).map_err(EvmError::new)?;
    rpc_url_from_env_named(chain.http_rpc_env)
}

/// An independent second RPC endpoint from `RECONCILE_RPC_URL` for in-run
/// reconciliation. Must use `https://` and have a different origin from
/// `primary_rpc_url`.
pub fn reconcile_rpc_url_from_env(primary_rpc_url: &str) -> Result<String, EvmError> {
    reconcile_rpc_url(&process_env, primary_rpc_url)
}

/// Validate that `raw` is a well-formed `https://` URL with a host. Never
/// quotes the input in errors, since RPC URLs often embed API keys.
pub fn validate_https_rpc_url(env_name: &str, raw: &str) -> Result<String, EvmError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(EvmError::new(format!("{env_name} is empty")));
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|_| {
        EvmError::new(format!(
            "{env_name} is not a valid URL; expected an https:// endpoint"
        ))
    })?;
    if parsed.scheme() != "https" {
        return Err(EvmError::new(format!(
            "unsupported {env_name} scheme {}://: use https://",
            printable_scheme(parsed.scheme())
        )));
    }
    if parsed.host_str().is_none() {
        return Err(EvmError::new(format!("{env_name} has no host")));
    }
    Ok(trimmed.to_owned())
}

fn printable_scheme(scheme: &str) -> String {
    scheme
        .chars()
        .filter(|c| c.is_ascii_graphic())
        .take(16)
        .collect()
}

fn rpc_url(lookup: &Lookup) -> Result<String, EvmError> {
    rpc_url_named(lookup, RPC_URL)
}

fn rpc_url_named(lookup: &Lookup, env_name: &str) -> Result<String, EvmError> {
    let value = lookup(env_name)?.ok_or_else(|| {
        EvmError::new(format!(
            "{env_name} is not set; add it to the --secrets-env file"
        ))
    })?;
    validate_https_rpc_url(env_name, &value)
}

fn reconcile_rpc_url(lookup: &Lookup, primary_rpc_url: &str) -> Result<String, EvmError> {
    let primary_validated = validate_https_rpc_url(RPC_URL, primary_rpc_url)?;
    let value = lookup(RECONCILE_RPC_URL)?.ok_or_else(|| {
        EvmError::new(format!(
            "{RECONCILE_RPC_URL} is not set; add an independent https:// RPC endpoint to the \
             --secrets-env file"
        ))
    })?;
    let validated = validate_https_rpc_url(RECONCILE_RPC_URL, &value)?;
    let primary = reqwest::Url::parse(&primary_validated)
        .map_err(|_| EvmError::new(format!("{RPC_URL} is not a valid URL")))?;
    let reconcile = reqwest::Url::parse(&validated)
        .map_err(|_| EvmError::new(format!("{RECONCILE_RPC_URL} is not a valid URL")))?;
    if primary.host() == reconcile.host() {
        return Err(EvmError::new(format!(
            "{RECONCILE_RPC_URL} must point to an independent host from {RPC_URL} (both use \
             host {})",
            reconcile.host_str().unwrap_or("<unknown>")
        )));
    }
    Ok(validated)
}

/// Fee caps a strategy fixes; an unset max-fee cap follows the network gas
/// price up to [`DEFAULT_MAX_FEE_PER_GAS_WEI`], and an unset priority fee
/// defaults to [`DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeeCaps {
    pub max_fee_per_gas_wei: Option<u128>,
    pub max_priority_fee_per_gas_wei: Option<u128>,
}

impl FeeCaps {
    pub fn fixed(max_fee_per_gas_wei: u128, max_priority_fee_per_gas_wei: u128) -> Self {
        Self {
            max_fee_per_gas_wei: Some(max_fee_per_gas_wei),
            max_priority_fee_per_gas_wei: Some(max_priority_fee_per_gas_wei),
        }
    }

    /// The absolute ceiling on `max_fee_per_gas`: the configured cap, or
    /// [`DEFAULT_MAX_FEE_PER_GAS_WEI`] when unset.
    pub fn effective_max_fee_per_gas_wei(&self) -> u128 {
        self.max_fee_per_gas_wei
            .unwrap_or(DEFAULT_MAX_FEE_PER_GAS_WEI)
    }

    /// `MAX_FEE_PER_GAS_WEI` and `MAX_PRIORITY_FEE_PER_GAS_WEI`.
    pub fn from_env() -> Result<Self, EvmError> {
        Self::from_env_over(Self::default())
    }

    /// `MAX_FEE_PER_GAS_WEI` and `MAX_PRIORITY_FEE_PER_GAS_WEI`, filling any
    /// unset cap from `defaults` before validating the merged caps.
    pub fn from_env_over(defaults: Self) -> Result<Self, EvmError> {
        Self::from_lookup_over(&process_env, defaults)
    }

    #[cfg(test)]
    fn from_lookup(lookup: &Lookup) -> Result<Self, EvmError> {
        Self::from_lookup_over(lookup, Self::default())
    }

    fn from_lookup_over(lookup: &Lookup, defaults: Self) -> Result<Self, EvmError> {
        let caps = Self {
            max_fee_per_gas_wei: wei(MAX_FEE_PER_GAS_WEI, lookup)?.or(defaults.max_fee_per_gas_wei),
            max_priority_fee_per_gas_wei: wei(MAX_PRIORITY_FEE_PER_GAS_WEI, lookup)?
                .or(defaults.max_priority_fee_per_gas_wei),
        };
        caps.validate()?;
        Ok(caps)
    }

    pub fn validate(&self) -> Result<(), EvmError> {
        if self.max_fee_per_gas_wei == Some(0) {
            return Err(EvmError::new(format!(
                "{MAX_FEE_PER_GAS_WEI} must be above 0"
            )));
        }
        if let Some(priority_fee) = self.max_priority_fee_per_gas_wei {
            let max_fee = self.effective_max_fee_per_gas_wei();
            if priority_fee > max_fee {
                return match self.max_fee_per_gas_wei {
                    Some(_) => Err(EvmError::new(format!(
                        "{MAX_PRIORITY_FEE_PER_GAS_WEI} {priority_fee} is above \
                         {MAX_FEE_PER_GAS_WEI} {max_fee}"
                    ))),
                    None => Err(EvmError::new(format!(
                        "{MAX_PRIORITY_FEE_PER_GAS_WEI} {priority_fee} is above the default \
                         max fee ceiling {max_fee}; set {MAX_FEE_PER_GAS_WEI} explicitly"
                    ))),
                };
            }
        }
        Ok(())
    }

    fn is_fixed(&self) -> bool {
        self.max_fee_per_gas_wei.is_some() && self.max_priority_fee_per_gas_wei.is_some()
    }
}

/// The fees each transaction is signed with: the fixed caps, filled in from a
/// cached gas price where a cap is unset, always bounded by the absolute
/// max-fee ceiling.
pub(crate) struct GasFees {
    caps: FeeCaps,
    /// Latest `eth_gasPrice` (clamped to the max-fee ceiling); `None` when
    /// both caps are fixed.
    gas_price_wei: Option<Arc<AtomicU64>>,
}

impl GasFees {
    /// Fetches the gas price once, then refreshes it in the background until
    /// this is dropped. No RPC when both caps are fixed.
    pub(crate) fn start(caps: FeeCaps, rpc: &JsonRpc) -> Result<Self, EvmError> {
        caps.validate()?;
        let gas_price_wei = if caps.is_fixed() {
            None
        } else {
            Some(gas_price_cache(rpc, caps.effective_max_fee_per_gas_wei())?)
        };
        Ok(Self {
            caps,
            gas_price_wei,
        })
    }

    /// The absolute ceiling on `max_fee_per_gas` for this transport.
    pub(crate) fn max_fee_ceiling(&self) -> u128 {
        self.caps.effective_max_fee_per_gas_wei()
    }

    /// The absolute ceiling on `max_priority_fee_per_gas` for this transport.
    pub(crate) fn priority_fee_ceiling(&self) -> u128 {
        self.caps
            .max_priority_fee_per_gas_wei
            .unwrap_or(DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI)
            .min(self.max_fee_ceiling())
    }

    /// `(max_fee_per_gas, max_priority_fee_per_gas)` in wei.
    ///
    /// `max_fee_per_gas` never exceeds [`Self::max_fee_ceiling`], and
    /// `max_priority_fee_per_gas` never exceeds `max_fee_per_gas` (defaulting
    /// to [`DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI`] when unset).
    pub(crate) fn current(&self) -> (u128, u128) {
        // The base fee can rise by an eighth a block before the send lands, and
        // Arbitrum refuses a cap that is under it.
        let gas_price = || {
            self.gas_price_wei.as_ref().map_or(0, |wei| {
                let wei = u128::from(wei.load(Ordering::Relaxed));
                wei + wei / 4
            })
        };
        let ceiling = self.max_fee_ceiling();
        match (
            self.caps.max_fee_per_gas_wei,
            self.caps.max_priority_fee_per_gas_wei,
        ) {
            (Some(max_fee), Some(priority_fee)) => (max_fee, priority_fee),
            (_, Some(priority_fee)) => (gas_price().clamp(priority_fee, ceiling), priority_fee),
            (_, None) => {
                let max_fee = gas_price().min(ceiling);
                let priority_fee = DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI.min(max_fee);
                (max_fee, priority_fee)
            }
        }
    }
}

struct ClampedGasPrice {
    wei: u64,
    raw: u128,
    clamped: bool,
}

fn gas_price_cache(rpc: &JsonRpc, max_fee_ceiling: u128) -> Result<Arc<AtomicU64>, EvmError> {
    let initial = fetch_clamped_gas_price(rpc, max_fee_ceiling)?;
    if initial.clamped {
        eprintln!(
            "eth_gasPrice {} wei exceeded max_fee ceiling {max_fee_ceiling} wei; clamping to {} wei",
            initial.raw, initial.wei
        );
    }
    let wei = Arc::new(AtomicU64::new(initial.wei));
    let (rpc, cache) = (rpc.clone(), Arc::downgrade(&wei));
    thread::spawn(move || refresh_gas_price(&rpc, cache, max_fee_ceiling, initial.clamped));
    Ok(wei)
}

fn refresh_gas_price(
    rpc: &JsonRpc,
    cache: Weak<AtomicU64>,
    max_fee_ceiling: u128,
    mut was_clamped: bool,
) {
    loop {
        thread::sleep(GAS_PRICE_REFRESH);
        let Some(cache) = cache.upgrade() else {
            return;
        };
        was_clamped = refresh_gas_price_once(rpc, &cache, max_fee_ceiling, was_clamped);
    }
}

fn refresh_gas_price_once(
    rpc: &JsonRpc,
    cache: &AtomicU64,
    max_fee_ceiling: u128,
    was_clamped: bool,
) -> bool {
    match fetch_clamped_gas_price(rpc, max_fee_ceiling) {
        Ok(fetched) => {
            if fetched.clamped && !was_clamped {
                eprintln!(
                    "eth_gasPrice {} wei exceeded max_fee ceiling {max_fee_ceiling} wei; \
                     clamping to {} wei",
                    fetched.raw, fetched.wei
                );
            } else if !fetched.clamped && was_clamped {
                eprintln!(
                    "eth_gasPrice returned within max_fee ceiling {max_fee_ceiling} wei \
                     ({} wei)",
                    fetched.wei
                );
            }
            cache.store(fetched.wei, Ordering::Relaxed);
            fetched.clamped
        }
        Err(error) => {
            eprintln!("gas price refresh failed; keeping last value: {error}");
            was_clamped
        }
    }
}

fn fetch_clamped_gas_price(
    rpc: &JsonRpc,
    max_fee_ceiling: u128,
) -> Result<ClampedGasPrice, EvmError> {
    let raw = rpc.hex_u128("eth_gasPrice", json!([]))?;
    if raw == 0 {
        return Err(EvmError::new("eth_gasPrice returned 0"));
    }
    let clamped = raw > max_fee_ceiling;
    let bounded = raw.min(max_fee_ceiling);
    let wei = u64::try_from(bounded)
        .map_err(|_| EvmError::new(format!("gas price {bounded} exceeds u64")))?;
    Ok(ClampedGasPrice { wei, raw, clamped })
}

/// Reads one variable: `Ok(None)` when unset or blank.
type Lookup = dyn Fn(&str) -> Result<Option<String>, EvmError>;

fn wei(name: &str, lookup: &Lookup) -> Result<Option<u128>, EvmError> {
    lookup(name)?
        .map(|value| {
            value.trim().parse::<u128>().map_err(|_| {
                EvmError::new(format!(
                    "{name} must be an integer number of wei, got {value}"
                ))
            })
        })
        .transpose()
}

fn process_env(name: &str) -> Result<Option<String>, EvmError> {
    match env::var(name) {
        Ok(value) if value.trim().is_empty() => Ok(None),
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(EvmError::new(format!("{name} is not valid UTF-8: {error}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;

    fn fees(caps: FeeCaps, gas_price: u64) -> GasFees {
        GasFees {
            caps,
            gas_price_wei: Some(Arc::new(AtomicU64::new(gas_price))),
        }
    }

    fn caps(max_fee: Option<u128>, priority_fee: Option<u128>) -> FeeCaps {
        FeeCaps {
            max_fee_per_gas_wei: max_fee,
            max_priority_fee_per_gas_wei: priority_fee,
        }
    }

    #[test]
    fn unset_caps_follow_gas_price_within_default_ceiling_and_default_tip() {
        let gwei = 1_000_000_000_u64;
        assert_eq!(fees(caps(Some(100), Some(2)), 50).current(), (100, 2));
        // Below default tip (2 gwei): priority fee is clamped to max_fee.
        assert_eq!(fees(caps(None, None), 40).current(), (50, 50));
        // Normal Monad gas price (100 gwei): max_fee follows gas price, tip stays at 2 gwei.
        assert_eq!(
            fees(caps(None, None), 100 * gwei).current(),
            (125 * u128::from(gwei), DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI)
        );
        // Inflated gas price above default ceiling (500 gwei): clamped to ceiling, tip stays at 2 gwei.
        assert_eq!(
            fees(caps(None, None), 2_000 * gwei).current(),
            (
                DEFAULT_MAX_FEE_PER_GAS_WEI,
                DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI
            )
        );
        // Priority fee only: max_fee clamped between priority_fee and default ceiling.
        assert_eq!(fees(caps(None, Some(2)), 40).current(), (50, 2));
        assert_eq!(fees(caps(None, Some(80)), 40).current(), (80, 80));
        assert_eq!(
            fees(caps(None, Some(5 * u128::from(gwei))), 2_000 * gwei).current(),
            (DEFAULT_MAX_FEE_PER_GAS_WEI, 5 * u128::from(gwei))
        );
    }

    #[test]
    fn an_unset_max_fee_leaves_room_for_the_base_fee_to_rise() {
        let gwei = 1_000_000_000_u64;
        // A full block raises the base fee by an eighth.
        let next_base_fee = u128::from(100 * gwei + 100 * gwei / 8);
        assert!(fees(caps(None, None), 100 * gwei).current().0 >= next_base_fee);
        assert!(fees(caps(None, Some(2)), 100 * gwei).current().0 >= next_base_fee);
        assert_eq!(
            fees(caps(None, None), 450 * gwei).current().0,
            DEFAULT_MAX_FEE_PER_GAS_WEI
        );
    }

    #[test]
    fn a_max_fee_alone_caps_the_gas_price_and_uses_default_tip() {
        let gwei = 1_000_000_000_u64;
        assert_eq!(fees(caps(Some(100), None), 40).current(), (50, 50));
        assert_eq!(fees(caps(Some(100), None), 300).current(), (100, 100));
        assert_eq!(
            fees(caps(Some(250 * u128::from(gwei)), None), 100 * gwei).current(),
            (125 * u128::from(gwei), DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI)
        );
        assert_eq!(
            fees(caps(Some(250 * u128::from(gwei)), None), 600 * gwei).current(),
            (250 * u128::from(gwei), DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI)
        );
    }

    #[test]
    fn caps_are_validated() {
        assert!(caps(Some(0), None).validate().is_err());
        assert!(caps(Some(1), Some(2)).validate().is_err());
        assert!(caps(Some(2), Some(2)).validate().is_ok());
        assert!(caps(None, Some(2)).validate().is_ok());
        assert!(
            caps(None, Some(DEFAULT_MAX_FEE_PER_GAS_WEI))
                .validate()
                .is_ok()
        );
        assert!(
            caps(None, Some(DEFAULT_MAX_FEE_PER_GAS_WEI + 1))
                .validate()
                .is_err()
        );
        assert!(
            caps(
                Some(DEFAULT_MAX_FEE_PER_GAS_WEI + 1),
                Some(DEFAULT_MAX_FEE_PER_GAS_WEI + 1)
            )
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn fixed_caps_never_query_the_gas_price() {
        let rpc = JsonRpc::new("http://127.0.0.1:0", None).unwrap();
        let fees = GasFees::start(FeeCaps::fixed(100, 2), &rpc).unwrap();
        assert_eq!(fees.current(), (100, 2));
    }

    #[test]
    fn start_caches_the_gas_price() {
        let (url, server) = mock_rpc(vec![("eth_gasPrice", json!({"result": "0x64"}))]);
        let fees = GasFees::start(FeeCaps::default(), &JsonRpc::new(url, None).unwrap()).unwrap();
        server.join().unwrap();

        // The server is gone, so any further RPC would fail.
        assert_eq!(fees.current(), (125, 125));
        assert_eq!(fees.current(), (125, 125));
    }

    #[test]
    fn start_clamps_inflated_gas_price_and_rejects_invalid_values() {
        // Huge u128 gas price (> u64::MAX) is clamped to DEFAULT_MAX_FEE_PER_GAS_WEI.
        let (url, server) = mock_rpc(vec![(
            "eth_gasPrice",
            json!({"result": "0xffffffffffffffffffffffff"}),
        )]);
        let fees = GasFees::start(FeeCaps::default(), &JsonRpc::new(url, None).unwrap()).unwrap();
        server.join().unwrap();
        assert_eq!(
            fees.current(),
            (
                DEFAULT_MAX_FEE_PER_GAS_WEI,
                DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI
            )
        );

        // Unprefixed decimal string (100 gwei in decimal) is rejected instead of misparsed as hex.
        let (url, server) = mock_rpc(vec![("eth_gasPrice", json!({"result": "100000000000"}))]);
        let err = GasFees::start(FeeCaps::default(), &JsonRpc::new(url, None).unwrap())
            .err()
            .expect("unprefixed decimal eth_gasPrice must fail");
        server.join().unwrap();
        assert!(err.to_string().contains("missing 0x prefix"), "{err}");

        // Zero gas price is rejected so it cannot poison the cache.
        let (url, server) = mock_rpc(vec![("eth_gasPrice", json!({"result": "0x0"}))]);
        let err = GasFees::start(FeeCaps::default(), &JsonRpc::new(url, None).unwrap())
            .err()
            .expect("zero eth_gasPrice must fail");
        server.join().unwrap();
        assert!(err.to_string().contains("returned 0"), "{err}");
    }

    #[test]
    fn refresh_clamps_transitions_and_keeps_last_value_on_error() {
        let gwei = 1_000_000_000_u64;
        let (url, server) = mock_rpc(vec![
            // Normal -> clamped (above 500 gwei default ceiling).
            (
                "eth_gasPrice",
                json!({"result": "0xffffffffffffffffffffffff"}),
            ),
            // Malformed (unprefixed decimal) -> keeps clamped value and clamped state.
            ("eth_gasPrice", json!({"result": "100000000000"})),
            // Zero -> keeps clamped value and clamped state.
            ("eth_gasPrice", json!({"result": "0x0"})),
            // Clamped -> normal (100 gwei = 0x174876e800).
            ("eth_gasPrice", json!({"result": "0x174876e800"})),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();
        let cache = AtomicU64::new(50 * gwei);

        let clamped = refresh_gas_price_once(&rpc, &cache, DEFAULT_MAX_FEE_PER_GAS_WEI, false);
        assert!(clamped);
        assert_eq!(
            u128::from(cache.load(Ordering::Relaxed)),
            DEFAULT_MAX_FEE_PER_GAS_WEI
        );

        let clamped = refresh_gas_price_once(&rpc, &cache, DEFAULT_MAX_FEE_PER_GAS_WEI, clamped);
        assert!(clamped);
        assert_eq!(
            u128::from(cache.load(Ordering::Relaxed)),
            DEFAULT_MAX_FEE_PER_GAS_WEI
        );

        let clamped = refresh_gas_price_once(&rpc, &cache, DEFAULT_MAX_FEE_PER_GAS_WEI, clamped);
        assert!(clamped);
        assert_eq!(
            u128::from(cache.load(Ordering::Relaxed)),
            DEFAULT_MAX_FEE_PER_GAS_WEI
        );

        let clamped = refresh_gas_price_once(&rpc, &cache, DEFAULT_MAX_FEE_PER_GAS_WEI, clamped);
        assert!(!clamped);
        assert_eq!(cache.load(Ordering::Relaxed), 100 * gwei);
        server.join().unwrap();
    }

    #[test]
    fn explicit_max_fee_above_default_ceiling_and_zero_priority_fee_work() {
        let gwei = 1_000_000_000_u64;
        let explicit_max = 800 * u128::from(gwei);
        assert_eq!(
            fees(caps(Some(explicit_max), None), 600 * gwei).current(),
            (750 * u128::from(gwei), DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI)
        );
        assert_eq!(
            fees(caps(Some(explicit_max), None), 1_000 * gwei).current(),
            (explicit_max, DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI)
        );
        assert_eq!(
            fees(caps(None, Some(0)), 100 * gwei).current(),
            (125 * u128::from(gwei), 0)
        );
    }

    #[test]
    fn from_lookup_over_merges_defaults_before_validating() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                Ok(pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| (*value).to_owned()))
            }
        };
        let env_priority_600 = env(&[("MAX_PRIORITY_FEE_PER_GAS_WEI", "600000000000")]);
        // Without a higher default max_fee, 600 gwei exceeds the 500 gwei default ceiling.
        assert!(FeeCaps::from_lookup(&env_priority_600).is_err());
        // With a venue default max_fee of 800 gwei, the merged caps are valid.
        let merged = FeeCaps::from_lookup_over(
            &env_priority_600,
            caps(Some(800_000_000_000), Some(2_000_000_000)),
        )
        .unwrap();
        assert_eq!(merged, FeeCaps::fixed(800_000_000_000, 600_000_000_000));
    }

    #[test]
    fn reads_the_rpc_url_and_fee_caps_from_the_secrets_env() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                Ok(pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| (*value).to_owned()))
            }
        };

        assert!(rpc_url(&env(&[])).is_err());
        assert_eq!(
            rpc_url(&env(&[("RPC_URL", "https://rpc.example.com/key")])).unwrap(),
            "https://rpc.example.com/key"
        );
        assert_eq!(FeeCaps::from_lookup(&env(&[])).unwrap(), FeeCaps::default());
        let both = env(&[
            ("MAX_FEE_PER_GAS_WEI", "100"),
            ("MAX_PRIORITY_FEE_PER_GAS_WEI", "2"),
        ]);
        assert_eq!(FeeCaps::from_lookup(&both).unwrap(), FeeCaps::fixed(100, 2));
        let inverted = env(&[
            ("MAX_FEE_PER_GAS_WEI", "1"),
            ("MAX_PRIORITY_FEE_PER_GAS_WEI", "2"),
        ]);
        assert!(FeeCaps::from_lookup(&inverted).is_err());
        let garbled = env(&[("MAX_FEE_PER_GAS_WEI", "lots")]);
        assert!(FeeCaps::from_lookup(&garbled).is_err());
    }

    #[test]
    fn refuses_non_https_rpc_urls_without_leaking_secrets() {
        for bad in [
            "http://rpc.example.com/secret-api-key",
            "HTTP://rpc.example.com/secret-api-key",
            "ws://rpc.example.com/secret-api-key",
            "wss://rpc.example.com/secret-api-key",
            "rpc.example.com/secret-api-key",
            "   ",
        ] {
            let lookup = |name: &str| Ok((name == "RPC_URL").then(|| bad.to_owned()));
            let error = rpc_url(&lookup).unwrap_err().to_string();
            assert!(
                !error.contains("secret-api-key"),
                "error leaked secret: {error}"
            );
        }
        let http_lookup =
            |name: &str| Ok((name == "RPC_URL").then(|| "http://rpc.example.com".to_owned()));
        let http_err = rpc_url(&http_lookup).unwrap_err().to_string();
        assert!(
            http_err.contains("https://"),
            "unexpected error: {http_err}"
        );
    }

    #[test]
    fn reconcile_rpc_url_requires_https_and_independent_origin() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                Ok(pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| (*value).to_owned()))
            }
        };

        let primary = "https://primary.example.com/v1/key-a";
        // Missing.
        assert!(reconcile_rpc_url(&env(&[]), primary).is_err());
        // Plain HTTP refused.
        assert!(
            reconcile_rpc_url(
                &env(&[("RECONCILE_RPC_URL", "http://backup.example.com")]),
                primary
            )
            .is_err()
        );
        // Same host as primary refused (even with a different path or port).
        for same_host in [
            "https://primary.example.com/v2/key-b",
            "https://PRIMARY.example.com:443/v2/key-b",
            "https://primary.example.com:8443/v2/key-b",
        ] {
            let lookup =
                |name: &str| Ok((name == "RECONCILE_RPC_URL").then(|| same_host.to_owned()));
            let err = reconcile_rpc_url(&lookup, primary).unwrap_err().to_string();
            assert!(
                err.contains("independent") && !err.contains("key-b"),
                "unexpected error for {same_host}: {err}"
            );
        }
        // Unparseable or non-https primary URL fails closed.
        assert!(
            reconcile_rpc_url(
                &env(&[("RECONCILE_RPC_URL", "https://backup.example.com/rpc")]),
                "not-a-url"
            )
            .is_err()
        );
        assert!(
            reconcile_rpc_url(
                &env(&[("RECONCILE_RPC_URL", "https://backup.example.com/rpc")]),
                "http://primary.example.com/rpc"
            )
            .is_err()
        );
        // Distinct https:// host accepted.
        assert_eq!(
            reconcile_rpc_url(
                &env(&[("RECONCILE_RPC_URL", "https://backup.example.com/rpc")]),
                primary
            )
            .unwrap(),
            "https://backup.example.com/rpc"
        );
    }
}
