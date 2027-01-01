//! Slipstream market definitions: `SLIPSTREAM.<chain ID>.<BASE><QUOTE>_<tick_spacing>`.
//!
//! Because Slipstream pools on Elysium use a dynamic `swapFeeManager`, the
//! immutable pool key `(token0, token1, tickSpacing)` rather than instantaneous
//! `fee()` forms the instrument suffix. Both `fee()` and `unstakedFee()` are
//! still captured in the definition and on every snapshot.

use crate::clmm::orient_pair;
use crate::evm::abi::{address_word, int_word};
use crate::evm::hex::{address_hex, parse_contract_address};
use crate::evm::market_definition::{
    MarketKind, Token, ViewCall, fetch_token, view, word_address, word_u128,
};
use crate::univ3::definition::{MAX_INT24, fetch_v3_pool_views};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "SLIPSTREAM";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Resolved metadata for one Slipstream pool, written into Avro segment headers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `SLIPSTREAM.<symbol>`.
    pub instrument: String,
    /// The chain's EIP-155 ID (`8453` Base, `99901` Elysium).
    pub chain_id: u64,
    /// The `CLFactory` that deployed the pool, lowercase hex.
    pub factory: String,
    /// The pool contract address, lowercase hex.
    pub pool_address: String,
    pub kind: MarketKind,
    /// The named base's symbol (`token0`'s, or `token1`'s when `inverted`).
    pub base: String,
    /// `token0` address, kept in pool order whatever `inverted` says.
    pub base_token: String,
    /// The named quote's symbol (`token1`'s, or `token0`'s when `inverted`).
    pub quote: String,
    /// `token1` address, kept in pool order whatever `inverted` says.
    pub quote_token: String,
    /// `base_token` (`token0`) and `quote_token` (`token1`) decimals, in pool order.
    pub base_decimals: u32,
    pub quote_decimals: u32,
    /// Pool `fee()` in pips observed when resolving the market definition.
    pub fee: u32,
    /// Pool `unstakedFee()` in pips (portion skimmed from unstaked LPs; 0 means LPs keep 100%, 1_000_000 means 100% skim).
    pub unstaked_fee: u32,
    /// Immutable tick spacing (`int24`, `1..=8_388_607`) forming the instrument suffix.
    pub tick_spacing: i32,
    /// `token0` has strictly higher quote priority than `token1`.
    /// `base_token`/`quote_token` and decimals stay in pool order, while the
    /// drawn book inverts prices so `token1` is the named base. Omitted when false.
    #[serde(default, skip_serializing_if = "is_false")]
    pub inverted: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// What a Slipstream pool reports about itself at resolution time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainPool {
    pub factory: String,
    pub token0: Token,
    pub token1: Token,
    pub fee: u32,
    pub unstaked_fee: u32,
    pub tick_spacing: i32,
}

/// Resolve a [`ChainPool`] into a canonical [`MarketDefinition`].
pub fn resolve(
    chain_id: u64,
    factory: &str,
    pool_address: &str,
    chain: &ChainPool,
) -> Result<MarketDefinition, String> {
    crate::slipstream::storage(chain_id)?;
    let parsed_factory = parse_contract_address(factory)
        .map_err(|error| format!("SLIPSTREAM factory address {factory:?}: {error}"))?;
    let factory_hex = address_hex(&parsed_factory);
    let pool = address_hex(
        &parse_contract_address(pool_address)
            .map_err(|error| format!("SLIPSTREAM pool address {pool_address:?}: {error}"))?,
    );
    let chain_factory = parse_contract_address(&chain.factory).map_err(|error| {
        format!(
            "SLIPSTREAM pool {pool} factory {:?}: {error}",
            chain.factory
        )
    })?;
    if chain_factory != parsed_factory {
        return Err(format!(
            "SLIPSTREAM pool {pool} was deployed by {}, not factory {factory_hex}",
            address_hex(&chain_factory)
        ));
    }
    let token0 = parse_contract_address(&chain.token0.address).map_err(|error| {
        format!(
            "SLIPSTREAM pool {pool} token0 {:?}: {error}",
            chain.token0.address
        )
    })?;
    let token1 = parse_contract_address(&chain.token1.address).map_err(|error| {
        format!(
            "SLIPSTREAM pool {pool} token1 {:?}: {error}",
            chain.token1.address
        )
    })?;
    if token0 == token1 {
        return Err(format!(
            "SLIPSTREAM pool {pool} has identical token0 and token1 {}",
            address_hex(&token0)
        ));
    }
    if chain.tick_spacing <= 0
        || chain.tick_spacing > MAX_INT24
        || chain.fee >= 1_000_000
        || chain.unstaked_fee > 1_000_000
    {
        return Err(format!(
            "SLIPSTREAM pool {pool} has fee {}, unstakedFee {}, and tick spacing {}",
            chain.fee, chain.unstaked_fee, chain.tick_spacing
        ));
    }
    let suffix = u32::try_from(chain.tick_spacing).map_err(|_| {
        format!(
            "SLIPSTREAM pool {pool} invalid tick spacing {}",
            chain.tick_spacing
        )
    })?;
    let name = orient_pair(VENUE, chain_id, &chain.token0, &chain.token1, suffix)?;
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: name.instrument,
        chain_id,
        factory: factory_hex,
        pool_address: pool,
        kind: MarketKind::Spot,
        base: name.base,
        base_token: chain.token0.address.clone(),
        quote: name.quote,
        quote_token: chain.token1.address.clone(),
        base_decimals: chain.token0.decimals,
        quote_decimals: chain.token1.decimals,
        fee: chain.fee,
        unstaked_fee: chain.unstaked_fee,
        tick_spacing: chain.tick_spacing,
        inverted: name.inverted,
    })
}

/// Read pool metadata and verify `CLFactory.getPool(token0, token1, int24 tickSpacing)`.
pub async fn fetch_chain_pool(
    call: &impl ViewCall,
    factory: &str,
    pool_address: &str,
) -> Result<ChainPool, String> {
    let parsed_factory = parse_contract_address(factory)
        .map_err(|error| format!("SLIPSTREAM factory address {factory:?}: {error}"))?;
    let factory_hex = address_hex(&parsed_factory);
    let views = fetch_v3_pool_views(call, VENUE, pool_address).await?;
    if views.deployer != parsed_factory {
        return Err(format!(
            "SLIPSTREAM pool {} was deployed by {}, not factory {factory_hex}",
            views.pool_hex,
            address_hex(&views.deployer)
        ));
    }
    if views.tick_spacing <= 0 || views.tick_spacing > MAX_INT24 || views.fee >= 1_000_000 {
        return Err(format!(
            "SLIPSTREAM pool {} has fee {} and tick spacing {}",
            views.pool_hex, views.fee, views.tick_spacing
        ));
    }
    let unstaked_raw = view(call, &views.pool_hex, "unstakedFee()", &[]).await?;
    let unstaked = word_u128(&unstaked_raw, 0, "unstakedFee()")?;
    let unstaked_fee = u32::try_from(unstaked)
        .ok()
        .filter(|value| *value <= 1_000_000)
        .ok_or_else(|| format!("unstakedFee() on {} is {unstaked}", views.pool_hex))?;
    let listed = word_address(
        &view(
            call,
            &factory_hex,
            "getPool(address,address,int24)",
            &[
                address_word(&views.token0),
                address_word(&views.token1),
                int_word(i128::from(views.tick_spacing)),
            ],
        )
        .await?,
        0,
        "getPool",
    )?;
    if listed != views.pool {
        return Err(format!(
            "SLIPSTREAM factory {factory_hex} lists {} for ({}, {}, ts={}), not {}",
            address_hex(&listed),
            address_hex(&views.token0),
            address_hex(&views.token1),
            views.tick_spacing,
            views.pool_hex,
        ));
    }
    Ok(ChainPool {
        factory: address_hex(&views.deployer),
        token0: fetch_token(call, views.token0).await?,
        token1: fetch_token(call, views.token1).await?,
        fee: views.fee,
        unstaked_fee,
        tick_spacing: views.tick_spacing,
    })
}

/// Look up and resolve the Slipstream pool at `pool_address` on `chain_id`.
pub async fn fetch_definition(
    call: &impl ViewCall,
    chain_id: u64,
    factory: &str,
    pool_address: &str,
) -> Result<MarketDefinition, String> {
    crate::slipstream::storage(chain_id)?;
    resolve(
        chain_id,
        factory,
        pool_address,
        &fetch_chain_pool(call, factory, pool_address).await?,
    )
}

#[cfg(test)]
#[path = "definition_tests.rs"]
mod tests;
