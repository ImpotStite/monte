//! Uniswap v3 market definitions: what a pool trades, read from the pool and
//! its tokens, and the instrument ID every installation gives it.
//!
//! A host names a pool by its address. The pool reports its factory, tokens,
//! fee, and tick spacing; the factory must be Uniswap's and must list the
//! pool under those tokens and that fee, so a fork's pool listed by mistake
//! is refused rather than recorded as Uniswap's.
//!
//! The naming rule is `crate::clmm`'s, shared with Uniswap v4:
//! `UNIV3.<chain ID>.<BASE><QUOTE>_<fee>`, so the WMON/USDC pool charging
//! 0.3% on Monad is `UNIV3.143.MONUSDC_3000`.

use crate::clmm::orient_pair;
use crate::evm::abi::{address_word, uint_word};
use crate::evm::hex::{address_hex, parse_contract_address};
use crate::evm::market_definition::{
    MarketKind, Token, ViewCall, fetch_token, view, word_address, word_u128,
};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "UNIV3";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one pool's recording, as it was when the pool
/// was resolved. Recorders write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `UNIV3.<symbol>`.
    pub instrument: String,
    /// The chain's EIP-155 ID: `143` for Monad.
    pub chain_id: u64,
    /// The factory that deployed the pool, lowercase hex.
    pub factory: String,
    /// The pool, lowercase hex.
    pub pool_address: String,
    pub kind: MarketKind,
    /// The named base's symbol, or the chain's wrapped native display symbol:
    /// `token0`'s, or `token1`'s when `inverted`.
    pub base: String,
    /// `token0`, in pool order whatever `inverted` says.
    pub base_token: String,
    /// The named quote's symbol: `token1`'s, or `token0`'s when `inverted`.
    pub quote: String,
    /// `token1`, in pool order whatever `inverted` says.
    pub quote_token: String,
    /// `base_token`'s and `quote_token`'s decimals, in pool order.
    pub base_decimals: u32,
    pub quote_decimals: u32,
    /// The pool's fee, in pips.
    pub fee: u32,
    /// Liquidity can start or end only on ticks that are multiples of this.
    pub tick_spacing: i32,
    /// `token0` has strictly higher quote priority than `token1`.
    /// `base_token` is still `token0`, and both the book and order entry invert
    /// the price. Omitted when false, so a straight pool's header still reads
    /// in older readers, which deny unknown fields.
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

/// What a pool reports about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainPool {
    pub factory: String,
    pub token0: Token,
    pub token1: Token,
    pub fee: u32,
    pub tick_spacing: i32,
}

pub(crate) const MAX_INT24: i32 = 8_388_607;

/// Decode a 32-byte ABI-encoded `int24`, verifying canonical sign extension across bytes `0..29`.
pub(crate) fn decode_int24(bytes: &[u8]) -> Option<i32> {
    if bytes.len() != 32 {
        return None;
    }
    let negative = bytes[29] & 0x80 != 0;
    let sign_byte = if negative { 0xff } else { 0x00 };
    if bytes[..29].iter().any(|&b| b != sign_byte) {
        return None;
    }
    Some(i32::from_be_bytes([
        sign_byte, bytes[29], bytes[30], bytes[31],
    ]))
}

/// The definition of the pool at `pool_address` on chain `chain_id`, which
/// `factory` lists under what `chain` reports.
pub fn resolve(
    chain_id: u64,
    factory: &str,
    pool_address: &str,
    chain: &ChainPool,
) -> Result<MarketDefinition, String> {
    let pool = address_hex(
        &parse_contract_address(pool_address)
            .map_err(|error| format!("UNIV3 pool address {pool_address:?}: {error}"))?,
    );
    let chain_factory = parse_contract_address(&chain.factory)
        .map_err(|error| format!("UNIV3 pool {pool} factory {:?}: {error}", chain.factory))?;
    if !address_hex(&chain_factory).eq_ignore_ascii_case(factory) {
        return Err(format!(
            "UNIV3 pool {pool} was deployed by {}, not Uniswap's factory {factory}",
            chain.factory
        ));
    }
    let token0 = parse_contract_address(&chain.token0.address).map_err(|error| {
        format!(
            "UNIV3 pool {pool} token0 {:?}: {error}",
            chain.token0.address
        )
    })?;
    let token1 = parse_contract_address(&chain.token1.address).map_err(|error| {
        format!(
            "UNIV3 pool {pool} token1 {:?}: {error}",
            chain.token1.address
        )
    })?;
    if token0 == token1 {
        return Err(format!(
            "UNIV3 pool {pool} has identical token0 and token1 {}",
            address_hex(&token0)
        ));
    }
    if chain.tick_spacing <= 0 || chain.tick_spacing > MAX_INT24 || chain.fee >= 1_000_000 {
        return Err(format!(
            "UNIV3 pool {pool} has fee {} and tick spacing {}",
            chain.fee, chain.tick_spacing
        ));
    }
    let name = orient_pair(VENUE, chain_id, &chain.token0, &chain.token1, chain.fee)?;
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: name.instrument,
        chain_id,
        factory: factory.to_ascii_lowercase(),
        pool_address: pool,
        kind: MarketKind::Spot,
        base: name.base,
        base_token: chain.token0.address.clone(),
        quote: name.quote,
        quote_token: chain.token1.address.clone(),
        base_decimals: chain.token0.decimals,
        quote_decimals: chain.token1.decimals,
        fee: chain.fee,
        tick_spacing: chain.tick_spacing,
        inverted: name.inverted,
    })
}

/// Shared on-chain metadata common to Uniswap v3 and Slipstream pools.
pub(crate) struct V3PoolViews {
    pub pool: [u8; 20],
    pub pool_hex: String,
    pub deployer: [u8; 20],
    pub token0: [u8; 20],
    pub token1: [u8; 20],
    pub fee: u32,
    pub tick_spacing: i32,
}

/// Read `(factory, token0, token1, fee, tickSpacing)` from a v3-style pool.
pub(crate) async fn fetch_v3_pool_views(
    call: &impl ViewCall,
    venue: &str,
    pool_address: &str,
) -> Result<V3PoolViews, String> {
    let pool = parse_contract_address(pool_address)
        .map_err(|error| format!("{venue} pool address {pool_address:?}: {error}"))?;
    let to = address_hex(&pool);
    let address = |signature: &'static str| {
        let to = to.clone();
        async move {
            let bytes = view(call, &to, signature, &[]).await?;
            if bytes.is_empty() {
                return Err(format!(
                    "{to} is not a {venue} pool: {signature} answers nothing"
                ));
            }
            let addr = word_address(&bytes, 0, signature)
                .map_err(|error| format!("{to} {signature}: {error}"))?;
            if addr == [0; 20] {
                return Err(format!(
                    "{to} is not a {venue} pool: {signature} returned the zero address"
                ));
            }
            Ok(addr)
        }
    };
    let deployer = address("factory()").await?;
    let token0 = address("token0()").await?;
    let token1 = address("token1()").await?;
    if token0 == token1 {
        return Err(format!(
            "{to} is not a {venue} pool: token0 equals token1 ({})",
            address_hex(&token0)
        ));
    }
    let fee = word_u128(&view(call, &to, "fee()", &[]).await?, 0, "fee()")?;
    let spacing = view(call, &to, "tickSpacing()", &[]).await?;
    let tick_spacing =
        decode_int24(&spacing).ok_or_else(|| format!("tickSpacing() on {to} is not an int24"))?;
    let fee = u32::try_from(fee).map_err(|_| format!("fee() on {to} is {fee}"))?;
    Ok(V3PoolViews {
        pool,
        pool_hex: to,
        deployer,
        token0,
        token1,
        fee,
        tick_spacing,
    })
}

/// Read what the pool at `pool_address` reports, and check `factory` lists
/// it: `getPool(token0, token1, fee)` must name this pool. An address that
/// is no pool answers with nothing, which is refused.
pub async fn fetch_chain_pool(
    call: &impl ViewCall,
    factory: &str,
    pool_address: &str,
) -> Result<ChainPool, String> {
    let views = fetch_v3_pool_views(call, VENUE, pool_address).await?;
    let listed = word_address(
        &view(
            call,
            factory,
            "getPool(address,address,uint24)",
            &[
                address_word(&views.token0),
                address_word(&views.token1),
                uint_word(u128::from(views.fee)),
            ],
        )
        .await?,
        0,
        "getPool",
    )?;
    if listed != views.pool && address_hex(&views.deployer).eq_ignore_ascii_case(factory) {
        return Err(format!(
            "UNIV3 factory {factory} lists {} for this pool's tokens and fee, not {}",
            address_hex(&listed),
            views.pool_hex,
        ));
    }
    Ok(ChainPool {
        factory: address_hex(&views.deployer),
        token0: fetch_token(call, views.token0).await?,
        token1: fetch_token(call, views.token1).await?,
        fee: views.fee,
        tick_spacing: views.tick_spacing,
    })
}

/// Look the pool at `pool_address` on chain `chain_id` up and resolve it.
pub async fn fetch_definition(
    call: &impl ViewCall,
    chain_id: u64,
    factory: &str,
    pool_address: &str,
) -> Result<MarketDefinition, String> {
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
