use crate::validation::{
    ValidationError, is_address, validate_nonzero_options, validate_order_caps,
    validate_positive_option, validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;

/// `venue.gas`: gas limits of the venue's transactions, each defaulting to
/// `monte_venues::clmm::venue::ClmmGas`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClmmGasConfig {
    #[serde(default)]
    pub place: Option<u64>,
    #[serde(default)]
    pub replace: Option<u64>,
    #[serde(default)]
    pub cancel: Option<u64>,
    #[serde(default)]
    pub ioc: Option<u64>,
    #[serde(default)]
    pub cancel_all_base: Option<u64>,
    /// Added to `cancel_all_base` for each order the cancel-all burns.
    #[serde(default)]
    pub cancel_all_per_order: Option<u64>,
}

fn validate_clmm_gas(gas: Option<ClmmGasConfig>, errors: &mut Vec<ValidationError>) {
    let gas = gas.unwrap_or_default();
    validate_nonzero_options(
        &[
            (gas.place, "venue.gas.place"),
            (gas.replace, "venue.gas.replace"),
            (gas.cancel, "venue.gas.cancel"),
            (gas.ioc, "venue.gas.ioc"),
            (gas.cancel_all_base, "venue.gas.cancel_all_base"),
            (gas.cancel_all_per_order, "venue.gas.cancel_all_per_order"),
        ],
        errors,
    );
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Univ3VenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// EVM chain ID; defaults to the instrument's chain segment (or Monad 143).
    #[serde(default)]
    pub chain_id: Option<u64>,
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Optional Uniswap v3 / CLMM factory override; defaults to the chain's factory.
    #[serde(default)]
    pub factory_address: Option<String>,
    #[serde(default)]
    pub pool_address: Option<String>,
    /// Deployed owner-only `MonteClmmExecutor` contract holding trading funds.
    #[serde(default)]
    pub executor_address: Option<String>,
    /// Width of each GTC limit range order in multiples of the pool's
    /// `tick_spacing` (defaults to `1`).
    #[serde(default)]
    pub range_tick_spacings: Option<u32>,
    #[serde(default)]
    pub gas: Option<ClmmGasConfig>,
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl Univ3VenueConfig {
    /// Resolve the venue's EVM chain ID, inferring from `instrument` if `chain_id` is unset.
    pub fn resolved_chain_id(&self) -> u64 {
        resolve_clmm_chain_id(self.chain_id, self.instrument.as_ref())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Univ4VenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// EVM chain ID; defaults to the instrument's chain segment (or Monad 143).
    #[serde(default)]
    pub chain_id: Option<u64>,
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Optional override; defaults to the configured chain's Uniswap v4 `PoolManager`.
    #[serde(default)]
    pub pool_manager_address: Option<String>,
    #[serde(default)]
    pub currency0: Option<String>,
    #[serde(default)]
    pub currency1: Option<String>,
    #[serde(default)]
    pub fee: Option<u32>,
    #[serde(default)]
    pub tick_spacing: Option<i32>,
    /// Defaults to the zero address (pools with hooks are refused).
    #[serde(default)]
    pub hooks: Option<String>,
    /// Deployed owner-only `MonteClmmExecutor` contract holding trading funds.
    #[serde(default)]
    pub executor_address: Option<String>,
    /// Width of each GTC limit range order in multiples of the pool's
    /// `tick_spacing` (defaults to `1`).
    #[serde(default)]
    pub range_tick_spacings: Option<u32>,
    #[serde(default)]
    pub gas: Option<ClmmGasConfig>,
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl Univ4VenueConfig {
    /// Resolve the venue's EVM chain ID, inferring from `instrument` if `chain_id` is unset.
    pub fn resolved_chain_id(&self) -> u64 {
        resolve_clmm_chain_id(self.chain_id, self.instrument.as_ref())
    }
}

pub(crate) fn parse_clmm_instrument_chain_id(instrument: &str) -> Option<u64> {
    let mut parts = instrument.split('.');
    let _venue = parts.next()?;
    let chain = parts.next()?;
    let symbol = parts.next()?;
    if symbol.is_empty() || parts.next().is_some() {
        return None;
    }
    chain.parse::<u64>().ok()
}

fn resolve_clmm_chain_id(explicit: Option<u64>, instrument: Option<&InstrumentId>) -> u64 {
    explicit
        .or_else(|| instrument.and_then(|id| parse_clmm_instrument_chain_id(id.as_str())))
        .unwrap_or(143)
}

const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";

fn validate_required_address(
    value: Option<&str>,
    path: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<String> {
    match value {
        None => {
            errors.push(ValidationError::new(path, "missing 20-byte hex address"));
            None
        }
        Some(raw) if !is_address(raw) => {
            errors.push(ValidationError::new(
                path,
                "must be a 20-byte 0x-prefixed hex address",
            ));
            None
        }
        Some(raw) => Some(raw.to_ascii_lowercase()),
    }
}

fn validate_contract_address(
    value: Option<&str>,
    path: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<String> {
    let address = validate_required_address(value, path, errors)?;
    if address == ZERO_ADDRESS {
        errors.push(ValidationError::new(path, "must not be the zero address"));
        return None;
    }
    Some(address)
}

fn validate_clmm_chain_id(
    chain_id: Option<u64>,
    instrument: Option<&InstrumentId>,
    errors: &mut Vec<ValidationError>,
) {
    if chain_id == Some(0) {
        errors.push(ValidationError::new("venue.chain_id", "must be positive"));
    }
    let inst_chain = instrument.and_then(|id| parse_clmm_instrument_chain_id(id.as_str()));
    if inst_chain == Some(0) {
        errors.push(ValidationError::new(
            "venue.instrument",
            "chain_id in instrument must be positive",
        ));
    }
    if let (Some(explicit), Some(inst_chain)) = (chain_id, inst_chain)
        && explicit != inst_chain
    {
        errors.push(ValidationError::new(
            "venue.chain_id",
            format!("chain_id {explicit} disagrees with instrument chain {inst_chain}"),
        ));
    }
}

pub(crate) fn validate_univ3_venue(venue: &Univ3VenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "UNIV3.", "Univ3", errors);
    validate_clmm_chain_id(venue.chain_id, venue.instrument.as_ref(), errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    if let Some(factory) = venue.factory_address.as_deref() {
        validate_contract_address(Some(factory), "venue.factory_address", errors);
    }
    validate_contract_address(venue.pool_address.as_deref(), "venue.pool_address", errors);
    validate_contract_address(
        venue.executor_address.as_deref(),
        "venue.executor_address",
        errors,
    );
    if venue.range_tick_spacings == Some(0) {
        errors.push(ValidationError::new(
            "venue.range_tick_spacings",
            "must be positive",
        ));
    }
    validate_clmm_gas(venue.gas, errors);
    validate_nonzero_options(
        &[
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

pub(crate) fn validate_univ4_venue(venue: &Univ4VenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "UNIV4.", "Univ4", errors);
    validate_clmm_chain_id(venue.chain_id, venue.instrument.as_ref(), errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    if let Some(manager) = venue.pool_manager_address.as_deref() {
        validate_contract_address(Some(manager), "venue.pool_manager_address", errors);
    }
    let c0 = validate_required_address(venue.currency0.as_deref(), "venue.currency0", errors);
    let c1 = validate_required_address(venue.currency1.as_deref(), "venue.currency1", errors);
    if let (Some(c0), Some(c1)) = (c0, c1)
        && c0 >= c1
    {
        errors.push(ValidationError::new(
            "venue.currency0",
            "must be strictly less than venue.currency1",
        ));
    }
    if let Some(hooks) = venue.hooks.as_deref() {
        if !is_address(hooks) {
            errors.push(ValidationError::new(
                "venue.hooks",
                "must be a 20-byte 0x-prefixed hex address",
            ));
        } else if !hooks.eq_ignore_ascii_case(ZERO_ADDRESS) {
            errors.push(ValidationError::new(
                "venue.hooks",
                "pools with hooks are not supported",
            ));
        }
    }
    match venue.fee {
        None => errors.push(ValidationError::new(
            "venue.fee",
            "missing pool fee in pips",
        )),
        Some(fee) if fee >= 1_000_000 => {
            errors.push(ValidationError::new(
                "venue.fee",
                "must be < 1_000_000 pips",
            ));
        }
        Some(_) => {}
    }
    match venue.tick_spacing {
        None => errors.push(ValidationError::new(
            "venue.tick_spacing",
            "missing pool tick spacing",
        )),
        Some(ts) if ts <= 0 => {
            errors.push(ValidationError::new(
                "venue.tick_spacing",
                "must be positive",
            ));
        }
        Some(_) => {}
    }
    validate_contract_address(
        venue.executor_address.as_deref(),
        "venue.executor_address",
        errors,
    );
    if venue.range_tick_spacings == Some(0) {
        errors.push(ValidationError::new(
            "venue.range_tick_spacings",
            "must be positive",
        ));
    }
    validate_clmm_gas(venue.gas, errors);
    validate_nonzero_options(
        &[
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
    use monte_core::InstrumentId;

    fn valid_v4() -> Univ4VenueConfig {
        Univ4VenueConfig {
            instrument: Some(InstrumentId::from("UNIV4.143.MONUSDC_500")),
            chain_id: None,
            tick_size: Some(0.00001),
            pool_manager_address: None,
            currency0: Some("0x0000000000000000000000000000000000000000".to_owned()),
            currency1: Some("0x754704bc059f8c67012fed69bc8a327a5aafb603".to_owned()),
            fee: Some(500),
            tick_spacing: Some(10),
            hooks: None,
            executor_address: Some("0x1111111111111111111111111111111111111111".to_owned()),
            range_tick_spacings: Some(2),
            gas: None,
            pending_timeout_secs: None,
            shutdown_grace_secs: None,
            max_order_quantity: None,
            max_order_quote_notional: None,
            target_base_quantity: Some(100.0),
            private_key_env: None,
        }
    }

    #[test]
    fn validates_univ4_addresses_hooks_and_ordering() {
        let mut errors = Vec::new();
        validate_univ4_venue(&valid_v4(), &mut errors);
        assert!(errors.is_empty(), "{errors:?}");

        let mut bad = valid_v4();
        bad.hooks = Some("0x2222222222222222222222222222222222222222".to_owned());
        bad.currency0 = Some("0x9999999999999999999999999999999999999999".to_owned());
        bad.executor_address = Some("not-an-address".to_owned());
        bad.range_tick_spacings = Some(0);
        validate_univ4_venue(&bad, &mut errors);
        let paths: Vec<_> = errors.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"venue.hooks"), "{paths:?}");
        assert!(paths.contains(&"venue.currency0"), "{paths:?}");
        assert!(paths.contains(&"venue.executor_address"), "{paths:?}");
        assert!(paths.contains(&"venue.range_tick_spacings"), "{paths:?}");
    }

    #[test]
    fn gas_limits_are_optional_named_and_positive() {
        let mut venue = valid_v4();
        venue.gas = Some(serde_json::from_str(r#"{"place": 700000}"#).unwrap());
        assert_eq!(venue.gas.unwrap().place, Some(700_000));
        assert_eq!(venue.gas.unwrap().replace, None);
        let mut errors = Vec::new();
        validate_univ4_venue(&venue, &mut errors);
        assert!(errors.is_empty(), "{errors:?}");

        venue.gas = Some(serde_json::from_str(r#"{"cancel_all_per_order": 0}"#).unwrap());
        validate_univ4_venue(&venue, &mut errors);
        assert_eq!(errors[0].path, "venue.gas.cancel_all_per_order");
        assert!(serde_json::from_str::<ClmmGasConfig>(r#"{"swap": 1}"#).is_err());
    }

    #[test]
    fn resolves_and_validates_clmm_chain_id_and_univ3_factory() {
        let mut elysium_v4 = valid_v4();
        elysium_v4.instrument = Some(InstrumentId::from("UNIV4.99901.HYPEUSDC_3000"));
        assert_eq!(elysium_v4.resolved_chain_id(), 99901);
        let mut errors = Vec::new();
        validate_univ4_venue(&elysium_v4, &mut errors);
        assert!(errors.is_empty(), "{errors:?}");

        elysium_v4.chain_id = Some(143);
        validate_univ4_venue(&elysium_v4, &mut errors);
        assert!(
            errors.iter().any(|e| e.path == "venue.chain_id"),
            "{errors:?}"
        );

        let v3 = Univ3VenueConfig {
            instrument: Some(InstrumentId::from("UNIV3.999.HYPEUSDC_500")),
            chain_id: Some(999),
            tick_size: Some(0.001),
            factory_address: Some("0xff7b3e8c00e57ea31477c32a5b52a58eea47b072".to_owned()),
            pool_address: Some("0x6c9a33e3b592c0d65b3ba59355d5be0d38259285".to_owned()),
            executor_address: Some("0x1111111111111111111111111111111111111111".to_owned()),
            range_tick_spacings: Some(1),
            gas: None,
            pending_timeout_secs: None,
            shutdown_grace_secs: None,
            max_order_quantity: None,
            max_order_quote_notional: None,
            target_base_quantity: Some(10.0),
            private_key_env: None,
        };
        assert_eq!(v3.resolved_chain_id(), 999);
        let mut v3_errors = Vec::new();
        validate_univ3_venue(&v3, &mut v3_errors);
        assert!(v3_errors.is_empty(), "{v3_errors:?}");
    }

    #[test]
    fn rejects_zero_contract_addresses_and_zero_inferred_chain_id() {
        assert_eq!(parse_clmm_instrument_chain_id("UNIV3.143"), None);
        assert_eq!(parse_clmm_instrument_chain_id("UNIV3.143."), None);
        assert_eq!(
            parse_clmm_instrument_chain_id("UNIV3.143.MONUSDC_3000.EXTRA"),
            None
        );
        assert_eq!(
            parse_clmm_instrument_chain_id("UNIV3.143.MONUSDC_3000"),
            Some(143)
        );

        let mut v4 = valid_v4();
        v4.instrument = Some(InstrumentId::from("UNIV4.0.MONUSDC_500"));
        v4.pool_manager_address = Some(ZERO_ADDRESS.to_owned());
        v4.executor_address = Some(ZERO_ADDRESS.to_owned());
        let mut errors = Vec::new();
        validate_univ4_venue(&v4, &mut errors);
        let paths: Vec<_> = errors.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"venue.instrument"), "{errors:?}");
        assert!(paths.contains(&"venue.pool_manager_address"), "{errors:?}");
        assert!(paths.contains(&"venue.executor_address"), "{errors:?}");

        let v3 = Univ3VenueConfig {
            instrument: Some(InstrumentId::from("UNIV3.0.MONUSDC_3000")),
            chain_id: None,
            tick_size: Some(0.001),
            factory_address: Some(ZERO_ADDRESS.to_owned()),
            pool_address: Some(ZERO_ADDRESS.to_owned()),
            executor_address: Some(ZERO_ADDRESS.to_owned()),
            range_tick_spacings: Some(1),
            gas: None,
            pending_timeout_secs: None,
            shutdown_grace_secs: None,
            max_order_quantity: None,
            max_order_quote_notional: None,
            target_base_quantity: Some(10.0),
            private_key_env: None,
        };
        let mut v3_errors = Vec::new();
        validate_univ3_venue(&v3, &mut v3_errors);
        let v3_paths: Vec<_> = v3_errors.iter().map(|e| e.path.as_str()).collect();
        assert!(v3_paths.contains(&"venue.instrument"), "{v3_errors:?}");
        assert!(v3_paths.contains(&"venue.factory_address"), "{v3_errors:?}");
        assert!(v3_paths.contains(&"venue.pool_address"), "{v3_errors:?}");
        assert!(
            v3_paths.contains(&"venue.executor_address"),
            "{v3_errors:?}"
        );
    }
}
