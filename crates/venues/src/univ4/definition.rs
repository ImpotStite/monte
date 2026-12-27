//! Uniswap v4 market definitions: what a pool trades, read from its key and
//! its tokens, and the instrument ID every installation gives it.
//!
//! A host names a pool by its pool ID. The recorder finds the pool's key (the
//! manager's `Initialize` event carries it), and this module checks the pool
//! exists, reads the tokens' `symbol()` and `decimals()`, and names it.
//!
//! The naming rule is `crate::clmm`'s, shared with Uniswap v3:
//! `UNIV4.<chain ID>.<BASE><QUOTE>_<fee>`, so the MON/USDC pool charging
//! 0.05% on Monad is `UNIV4.143.MONUSDC_500`.
//!
//! Some pools are refused rather than named, so a name never has to change
//! when they are supported:
//!
//! - a pool with hooks, whose hooks can change what a swap does, and so make
//!   its curve a poor picture of what it trades;
//! - a pool with a dynamic fee, which only hooks can set.
//!
//! A pool whose `currency0` has strictly higher quote priority than
//! `currency1` (USD stables above `MON`, above other tokens) is named with
//! `currency1` as the base. The pool key stays in address order, and both the
//! book and order entry invert the price.

use super::{DYNAMIC_FEE_FLAG, PIPS_DENOMINATOR, PoolKey, Slot0, address_string, state_slot};
use crate::clmm::orient_pair;
use crate::evm::hex::hash_hex;
use crate::evm::market_definition::{MarketKind, Token, ViewCall, view};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "UNIV4";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one pool's recording, as it was when the pool
/// was resolved. Recorders write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `UNIV4.<symbol>`.
    pub instrument: String,
    /// The chain's EIP-155 ID: `143` for Monad.
    pub chain_id: u64,
    /// The pool manager, lowercase hex.
    pub pool_manager: String,
    /// The pool ID, lowercase hex.
    pub pool_id: String,
    pub kind: MarketKind,
    /// The named base's symbol, or `MON` for the native token or WMON:
    /// `currency0`'s, or `currency1`'s when `inverted`.
    pub base: String,
    /// `currency0`, in key order whatever `inverted` says: the zero address
    /// for the native token.
    pub base_token: String,
    /// The named quote's symbol: `currency1`'s, or `currency0`'s when
    /// `inverted`.
    pub quote: String,
    /// `currency1`, in key order whatever `inverted` says.
    pub quote_token: String,
    /// `base_token`'s and `quote_token`'s decimals, in key order.
    pub base_decimals: u32,
    pub quote_decimals: u32,
    /// The LP fee, in pips.
    pub fee: u32,
    /// Liquidity can start or end only on ticks that are multiples of this.
    pub tick_spacing: i32,
    /// Always the zero address: a pool with hooks is refused.
    pub hooks: String,
    /// `currency0` has strictly higher quote priority than `currency1`.
    /// `base_token` is still `currency0`, so the pool key hashes, and both
    /// the book and order entry invert the price. Omitted when false, so a
    /// straight pool's header still reads in older readers, which deny
    /// unknown fields.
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

    /// The pool's key, from the definition.
    pub fn key(&self) -> Result<PoolKey, String> {
        let address = |value: &str| {
            crate::evm::hex::parse_address(value)
                .map_err(|error| format!("UNIV4 definition address {value:?}: {error}"))
        };
        Ok(PoolKey {
            currency0: address(&self.base_token)?,
            currency1: address(&self.quote_token)?,
            fee: self.fee,
            tick_spacing: self.tick_spacing,
            hooks: address(&self.hooks)?,
        })
    }
}

/// The definition of the pool `key` on `pool_manager` on chain `chain_id`,
/// whose currencies are `currency0` and `currency1`.
pub fn resolve(
    chain_id: u64,
    pool_manager: &str,
    key: &PoolKey,
    currency0: &Token,
    currency1: &Token,
) -> Result<MarketDefinition, String> {
    let id = key.id_hex();
    if key.hooks != [0; 20] {
        return Err(format!(
            "UNIV4 pool {id} has hooks {}; a pool with hooks is not recorded",
            address_string(&key.hooks)
        ));
    }
    if key.fee & DYNAMIC_FEE_FLAG != 0 || key.fee >= PIPS_DENOMINATOR {
        return Err(format!(
            "UNIV4 pool {id} has fee {:#x}, not a static fee",
            key.fee
        ));
    }
    if key.tick_spacing <= 0 {
        return Err(format!(
            "UNIV4 pool {id} has tick spacing {}",
            key.tick_spacing
        ));
    }
    let name = orient_pair(VENUE, chain_id, currency0, currency1, key.fee)?;
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: name.instrument,
        chain_id,
        pool_manager: pool_manager.to_ascii_lowercase(),
        pool_id: id,
        kind: MarketKind::Spot,
        base: name.base,
        base_token: currency0.address.clone(),
        quote: name.quote,
        quote_token: currency1.address.clone(),
        base_decimals: currency0.decimals,
        quote_decimals: currency1.decimals,
        fee: key.fee,
        tick_spacing: key.tick_spacing,
        hooks: address_string(&key.hooks),
        inverted: name.inverted,
    })
}

/// The pool's `Slot0` on `pool_manager`, read through `extsload`.
pub async fn fetch_slot0(
    call: &impl ViewCall,
    pool_manager: &str,
    pool: &[u8; 32],
) -> Result<Slot0, String> {
    let data = view(call, pool_manager, "extsload(bytes32)", &[state_slot(pool)]).await?;
    let word: [u8; 32] = data
        .get(..32)
        .and_then(|word| word.try_into().ok())
        .ok_or_else(|| format!("UNIV4 pool manager {pool_manager} returned no Slot0"))?;
    Ok(Slot0::decode(&word))
}

/// Check the pool `key` names exists on `pool_manager` on chain `chain_id`,
/// and resolve it.
pub async fn fetch_definition(
    call: &impl ViewCall,
    chain_id: u64,
    pool_manager: &str,
    key: &PoolKey,
) -> Result<MarketDefinition, String> {
    fetch_definition_with_slot0(call, chain_id, pool_manager, key)
        .await
        .map(|(definition, _)| definition)
}

/// Order entry also needs the directional fees from the initialization check.
pub(super) async fn fetch_definition_with_slot0(
    call: &impl ViewCall,
    chain_id: u64,
    pool_manager: &str,
    key: &PoolKey,
) -> Result<(MarketDefinition, Slot0), String> {
    let chain = crate::clmm::require_chain(VENUE, chain_id)?;
    let slot0 = fetch_slot0(call, pool_manager, &key.id()).await?;
    if !slot0.is_initialized() {
        return Err(format!(
            "UNIV4 pool manager {pool_manager} has no pool {}",
            hash_hex(&key.id())
        ));
    }
    let currency0 = crate::evm::market_definition::fetch_token_with_native(
        call,
        key.currency0,
        chain.native_symbol,
        chain.native_decimals,
    )
    .await?;
    let currency1 = crate::evm::market_definition::fetch_token_with_native(
        call,
        key.currency1,
        chain.native_symbol,
        chain.native_decimals,
    )
    .await?;
    let definition = resolve(chain_id, pool_manager, key, &currency0, &currency1)?;
    Ok((definition, slot0))
}

#[cfg(test)]
#[path = "definition_tests.rs"]
mod tests;
