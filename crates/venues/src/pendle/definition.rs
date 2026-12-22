//! Pendle AMM market definitions:
//! `PENDLE.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`.
//!
//! Each Pendle pool pairs `PT` and `SY` and yields two coupled books (one for
//! `PT` and one for `YT`), both quoted in the SY's `accountingAsset`
//! (`SY.assetInfo().assetAddress`) so `P_PT, P_YT ∈ (0, 1)` and
//! `P_PT + P_YT = 1`. Dynamic market fields (`lnFeeRateRoot`,
//! `reserveFeePercent`, `pyIndex`, `lastLnImpliedRate`) are stored on every
//! minute snapshot rather than frozen in this definition.

use crate::evm::abi::address_word;
use crate::evm::chains::require_chain;
use crate::evm::hex::{address_hex, parse_contract_address};
use crate::evm::market_definition::{
    ViewCall, decode_string, symbol_part, view, word_address, word_u128,
};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix for Pendle AMM markets.
pub const VENUE: &str = "PENDLE";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

const MONTHS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];

/// Which half of a Pendle PT/YT market an instrument represents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendleTokenKind {
    Pt,
    Yt,
}

impl PendleTokenKind {
    /// Instrument name prefix (`"PT"` or `"YT"`).
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Pt => "PT",
            Self::Yt => "YT",
        }
    }

    /// Archive directory suffix (`"pt"` or `"yt"`).
    pub const fn dir_suffix(self) -> &'static str {
        match self {
            Self::Pt => "pt",
            Self::Yt => "yt",
        }
    }
}

/// Resolved metadata for one Pendle PT or YT instrument, written into Avro
/// segment headers as `market_definition`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `PENDLE.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`.
    pub instrument: String,
    /// The chain's EIP-155 ID (`143` Monad, etc.).
    pub chain_id: u64,
    /// Whether this instrument tracks the pool's `PT` or `YT` book.
    pub token_kind: PendleTokenKind,
    /// PendleMarket contract address, lowercase `0x` hex.
    pub market_address: String,
    /// `PendleMarketFactory` that deployed the market, lowercase `0x` hex.
    pub factory_address: String,
    /// `PendleRouterV4` address passed to `market.readState(router)`, lowercase `0x` hex.
    pub router_address: String,
    /// Standardized Yield (`SY`) contract address, lowercase `0x` hex.
    pub sy_address: String,
    /// Principal Token (`PT`) contract address, lowercase `0x` hex.
    pub pt_address: String,
    /// Yield Token (`YT`) contract address, lowercase `0x` hex.
    pub yt_address: String,
    /// `SY.yieldToken()` address, lowercase `0x` hex.
    pub yield_token_address: String,
    /// `SY.assetInfo().assetAddress`, lowercase `0x` hex (zero address for native asset).
    pub accounting_asset_address: String,
    /// `SY.assetInfo().assetType` (`0 = TOKEN`, `1 = LIQUIDITY`).
    pub accounting_asset_type: u8,
    /// Raw `PT.symbol()` string (e.g. `"PT-sUSDE-28JAN2027"`).
    pub pt_symbol: String,
    /// Raw `SY.symbol()` string (e.g. `"SY-sUSDE"`).
    pub sy_symbol: String,
    /// Best-effort `accountingAsset` symbol (`symbol()` on chain, native symbol
    /// for `0x0`, or stripped `SY` name when `assetInfo()` points to a
    /// cross-chain token with no local contract).
    pub accounting_asset_symbol: String,
    /// `PT.decimals()` (always equal to `YT.decimals()`).
    pub pt_decimals: u8,
    /// `SY.decimals()`.
    pub sy_decimals: u8,
    /// `SY.assetInfo().assetDecimals`.
    pub accounting_asset_decimals: u8,
    /// Whether the SY is a Pendle `Scaled18` wrapper (`-scaled18` suffix or
    /// 18-decimal PT/SY wrapping a sub-18-decimal accounting asset).
    pub is_scaled18: bool,
    /// Market maturity timestamp in Unix seconds.
    pub expiry: u64,
    /// Immutable market `scalarRoot` (`int256`) as a decimal string.
    pub scalar_root: String,
    /// Contract `VERSION()` (`7` for `PendleMarketV7`, `0` if pre-`VERSION()`).
    pub market_version: u64,
}

impl MarketDefinition {
    /// The part of the instrument ID after the venue prefix.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// Archive directory name (`<market_address>_pt` or `<market_address>_yt`).
    pub fn archive_dir(&self) -> String {
        format!("{}_{}", self.market_address, self.token_kind.dir_suffix())
    }
}

/// On-chain views read from a Pendle market and its SY/PT/YT contracts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainMarket {
    pub factory_address: String,
    pub is_valid_market: bool,
    pub sy_address: String,
    pub pt_address: String,
    pub yt_address: String,
    pub yield_token_address: String,
    pub accounting_asset_address: String,
    pub accounting_asset_type: u8,
    pub accounting_asset_decimals: u8,
    pub accounting_asset_symbol: Option<String>,
    pub sy_symbol: String,
    pub sy_decimals: u8,
    pub pt_symbol: String,
    pub pt_decimals: u8,
    pub yt_decimals: u8,
    pub expiry: u64,
    pub scalar_root: i128,
    pub market_version: u64,
}

/// Format a Unix timestamp in seconds as `DDMMMYYYY` in UTC (e.g. `28JAN2027`).
pub fn format_expiry_date(expiry_secs: u64) -> String {
    let days = (expiry_secs / 86_400) as i64;
    // Howard Hinnant's Euclidean civil-from-days algorithm (UTC, proleptic Gregorian).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let month = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = y + i64::from(month <= 2);
    format!("{day:02}{}{year:04}", MONTHS[(month - 1) as usize])
}

/// Extract the canonical uppercase asset token from a Pendle SY symbol
/// (stripping leading `SY-` and trailing `-scaled18`), falling back to `pt_symbol`.
pub fn canonical_asset_part_for_venue(
    venue: &str,
    sy_symbol: &str,
    pt_symbol: &str,
) -> Result<String, String> {
    let symbol = sy_symbol.trim().to_ascii_uppercase();
    let trimmed = symbol.strip_prefix("SY-").unwrap_or(&symbol);
    let trimmed = trimmed.strip_suffix("-SCALED18").unwrap_or(trimmed);
    // Removing the affixes can expose internal separators in a valid SY symbol.
    let trimmed = trimmed.trim_matches(['.', '-', '_', ' ']);
    symbol_part(venue, trimmed).or_else(|_| symbol_part(venue, pt_symbol))
}

fn canonical_asset_part(sy_symbol: &str, pt_symbol: &str) -> Result<String, String> {
    canonical_asset_part_for_venue(VENUE, sy_symbol, pt_symbol)
}

/// Decode a signed two's-complement 32-byte `int256` word into `i128`.
pub fn word_i128(data: &[u8], index: usize, field: &str) -> Result<i128, String> {
    let word = data
        .get(index * 32..index * 32 + 32)
        .ok_or_else(|| format!("{field} is missing"))?;
    let negative = word[0] & 0x80 != 0;
    let sign_fill = if negative { 0xff } else { 0x00 };
    if word[..16].iter().any(|byte| *byte != sign_fill) || ((word[16] & 0x80 != 0) != negative) {
        return Err(format!("{field} overflows i128"));
    }
    Ok(i128::from_be_bytes(word[16..32].try_into().unwrap()))
}

fn word_u8(data: &[u8], index: usize, field: &str) -> Result<u8, String> {
    let raw = word_u128(data, index, field)?;
    u8::try_from(raw).map_err(|_| format!("{field} value {raw} overflows u8"))
}

fn word_u64(data: &[u8], index: usize, field: &str) -> Result<u64, String> {
    let raw = word_u128(data, index, field)?;
    u64::try_from(raw).map_err(|_| format!("{field} value {raw} overflows u64"))
}

/// Resolve [`ChainMarket`] views into a canonical [`MarketDefinition`].
pub fn resolve(
    chain_id: u64,
    factory_address: &str,
    router_address: &str,
    market_address: &str,
    token_kind: PendleTokenKind,
    chain: &ChainMarket,
) -> Result<MarketDefinition, String> {
    let chain_spec = require_chain(VENUE, chain_id)?;
    let parsed_factory = parse_contract_address(factory_address)
        .map_err(|error| format!("{VENUE} factory address {factory_address:?}: {error}"))?;
    let factory_hex = address_hex(&parsed_factory);
    let parsed_router = parse_contract_address(router_address)
        .map_err(|error| format!("{VENUE} router address {router_address:?}: {error}"))?;
    let router_hex = address_hex(&parsed_router);
    let parsed_market = parse_contract_address(market_address)
        .map_err(|error| format!("{VENUE} market address {market_address:?}: {error}"))?;
    let market_hex = address_hex(&parsed_market);

    if !chain.is_valid_market {
        return Err(format!(
            "{VENUE} market {market_hex} is not listed by factory {factory_hex}"
        ));
    }
    let chain_factory = parse_contract_address(&chain.factory_address).map_err(|error| {
        format!(
            "{VENUE} market {market_hex} factory {:?}: {error}",
            chain.factory_address
        )
    })?;
    if chain_factory != parsed_factory {
        return Err(format!(
            "{VENUE} market {market_hex} was deployed by {}, not factory {factory_hex}",
            address_hex(&chain_factory)
        ));
    }

    let sy_hex = address_hex(&parse_contract_address(&chain.sy_address).map_err(|error| {
        format!(
            "{VENUE} market {market_hex} SY {:?}: {error}",
            chain.sy_address
        )
    })?);
    let pt_hex = address_hex(&parse_contract_address(&chain.pt_address).map_err(|error| {
        format!(
            "{VENUE} market {market_hex} PT {:?}: {error}",
            chain.pt_address
        )
    })?);
    let yt_hex = address_hex(&parse_contract_address(&chain.yt_address).map_err(|error| {
        format!(
            "{VENUE} market {market_hex} YT {:?}: {error}",
            chain.yt_address
        )
    })?);
    if sy_hex == pt_hex || sy_hex == yt_hex || pt_hex == yt_hex {
        return Err(format!(
            "{VENUE} market {market_hex} returned duplicate token addresses ({sy_hex}, {pt_hex}, {yt_hex})"
        ));
    }
    let yield_token_hex = address_hex(
        &parse_contract_address(&chain.yield_token_address).map_err(|error| {
            format!(
                "{VENUE} market {market_hex} yieldToken {:?}: {error}",
                chain.yield_token_address
            )
        })?,
    );
    let accounting_bytes = crate::evm::hex::parse_address(&chain.accounting_asset_address)
        .map_err(|error| {
            format!(
                "{VENUE} market {market_hex} accountingAsset {:?}: {error}",
                chain.accounting_asset_address
            )
        })?;
    let accounting_asset_hex = address_hex(&accounting_bytes);

    if chain.pt_decimals != chain.yt_decimals {
        return Err(format!(
            "{VENUE} market {market_hex} PT decimals ({}) differ from YT decimals ({})",
            chain.pt_decimals, chain.yt_decimals
        ));
    }
    if chain.pt_decimals > 38 || chain.sy_decimals > 38 || chain.accounting_asset_decimals > 38 {
        return Err(format!(
            "{VENUE} market {market_hex} has decimals beyond 38 (pt={}, sy={}, asset={})",
            chain.pt_decimals, chain.sy_decimals, chain.accounting_asset_decimals
        ));
    }
    if chain.expiry == 0 {
        return Err(format!("{VENUE} market {market_hex} has zero expiry"));
    }
    if chain.scalar_root <= 0 {
        return Err(format!(
            "{VENUE} market {market_hex} has non-positive scalarRoot {}",
            chain.scalar_root
        ));
    }

    crate::asset_symbol::validate(VENUE, &chain.sy_symbol)?;
    crate::asset_symbol::validate(VENUE, &chain.pt_symbol)?;
    let asset_part = canonical_asset_part(&chain.sy_symbol, &chain.pt_symbol)?;
    let date_part = format_expiry_date(chain.expiry);
    let addr6 = market_hex[2..8].to_ascii_uppercase();
    let instrument = format!(
        "{VENUE}.{chain_id}.{}_{asset_part}_{date_part}_{addr6}",
        token_kind.prefix()
    );

    let is_scaled18 = chain.sy_symbol.to_ascii_lowercase().ends_with("-scaled18")
        || (chain.pt_decimals == 18
            && chain.sy_decimals == 18
            && chain.accounting_asset_decimals < 18);

    let accounting_asset_symbol = match chain.accounting_asset_symbol.as_deref() {
        Some(sym) if !sym.is_empty() => {
            crate::asset_symbol::validate(VENUE, sym)?;
            sym.to_owned()
        }
        _ if accounting_bytes == [0u8; 20] => chain_spec.native_symbol.to_owned(),
        _ => asset_part,
    };

    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        chain_id,
        token_kind,
        market_address: market_hex,
        factory_address: factory_hex,
        router_address: router_hex,
        sy_address: sy_hex,
        pt_address: pt_hex,
        yt_address: yt_hex,
        yield_token_address: yield_token_hex,
        accounting_asset_address: accounting_asset_hex,
        accounting_asset_type: chain.accounting_asset_type,
        pt_symbol: chain.pt_symbol.clone(),
        sy_symbol: chain.sy_symbol.clone(),
        accounting_asset_symbol,
        pt_decimals: chain.pt_decimals,
        sy_decimals: chain.sy_decimals,
        accounting_asset_decimals: chain.accounting_asset_decimals,
        is_scaled18,
        expiry: chain.expiry,
        scalar_root: chain.scalar_root.to_string(),
        market_version: chain.market_version,
    })
}

/// Read all static Pendle market views from the chain through `call`,
/// requiring the market's `factory()` to match one of `allowed_factories` and
/// passing `factory.isValidMarket(market)`.
pub async fn fetch_chain_market_with_factories(
    call: &impl ViewCall,
    allowed_factories: &[&str],
    router_address: &str,
    market_address: &str,
) -> Result<ChainMarket, String> {
    if allowed_factories.is_empty() {
        return Err(format!("{VENUE} allowed_factories must not be empty"));
    }
    let mut parsed_factories = Vec::with_capacity(allowed_factories.len());
    for factory_address in allowed_factories {
        let parsed = parse_contract_address(factory_address)
            .map_err(|error| format!("{VENUE} factory address {factory_address:?}: {error}"))?;
        parsed_factories.push(parsed);
    }
    let parsed_router = parse_contract_address(router_address)
        .map_err(|error| format!("{VENUE} router address {router_address:?}: {error}"))?;
    let parsed_market = parse_contract_address(market_address)
        .map_err(|error| format!("{VENUE} market address {market_address:?}: {error}"))?;
    let market_hex = address_hex(&parsed_market);

    let market_factory = word_address(
        &view(call, &market_hex, "factory()", &[]).await?,
        0,
        "factory()",
    )?;
    let factory_hex = address_hex(&market_factory);
    if !parsed_factories.contains(&market_factory) {
        let allowed_list = parsed_factories
            .iter()
            .map(address_hex)
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "{VENUE} market {market_hex} was deployed by {factory_hex}, not an allowed factory ({allowed_list})"
        ));
    }

    let valid_raw = view(
        call,
        &factory_hex,
        "isValidMarket(address)",
        &[address_word(&parsed_market)],
    )
    .await?;
    let is_valid_market = word_u128(&valid_raw, 0, "isValidMarket(address)")
        .map(|v| v != 0)
        .unwrap_or(false);
    if !is_valid_market {
        return Err(format!(
            "{VENUE} market {market_hex} is not listed by factory {factory_hex}"
        ));
    }

    let tokens_raw = view(call, &market_hex, "readTokens()", &[]).await?;
    let sy = word_address(&tokens_raw, 0, "readTokens()._SY")?;
    let pt = word_address(&tokens_raw, 1, "readTokens()._PT")?;
    let yt = word_address(&tokens_raw, 2, "readTokens()._YT")?;
    let sy_hex = address_hex(&sy);
    let pt_hex = address_hex(&pt);
    let yt_hex = address_hex(&yt);

    let expiry = word_u64(
        &view(call, &market_hex, "expiry()", &[]).await?,
        0,
        "expiry()",
    )?;
    let state_raw = view(
        call,
        &market_hex,
        "readState(address)",
        &[address_word(&parsed_router)],
    )
    .await?;
    let scalar_root = word_i128(&state_raw, 4, "readState().scalarRoot")?;
    let state_expiry = word_u64(&state_raw, 5, "readState().expiry")?;
    if state_expiry != expiry {
        return Err(format!(
            "{VENUE} market {market_hex} expiry()={expiry} disagrees with readState().expiry={state_expiry}"
        ));
    }

    // Older Pendle V3 markets may not expose `VERSION()`; default to 0 if unavailable.
    let market_version = match view(call, &market_hex, "VERSION()", &[]).await {
        Ok(raw) if !raw.is_empty() => word_u64(&raw, 0, "VERSION()")?,
        _ => 0,
    };

    let sy_symbol = decode_string(&view(call, &sy_hex, "symbol()", &[]).await?)
        .map_err(|error| format!("symbol() on SY {sy_hex}: {error}"))?;
    let sy_decimals = word_u8(
        &view(call, &sy_hex, "decimals()", &[]).await?,
        0,
        "SY.decimals()",
    )?;
    let yield_token = word_address(
        &view(call, &sy_hex, "yieldToken()", &[]).await?,
        0,
        "SY.yieldToken()",
    )?;
    let asset_info_raw = view(call, &sy_hex, "assetInfo()", &[]).await?;
    let accounting_asset_type = word_u8(&asset_info_raw, 0, "SY.assetInfo().assetType")?;
    let accounting_asset = word_address(&asset_info_raw, 1, "SY.assetInfo().assetAddress")?;
    let accounting_asset_decimals = word_u8(&asset_info_raw, 2, "SY.assetInfo().assetDecimals")?;

    let pt_symbol = decode_string(&view(call, &pt_hex, "symbol()", &[]).await?)
        .map_err(|error| format!("symbol() on PT {pt_hex}: {error}"))?;
    let pt_decimals = word_u8(
        &view(call, &pt_hex, "decimals()", &[]).await?,
        0,
        "PT.decimals()",
    )?;
    let yt_decimals = word_u8(
        &view(call, &yt_hex, "decimals()", &[]).await?,
        0,
        "YT.decimals()",
    )?;

    // Cross-chain SYs may report an `assetAddress` on another chain (no local bytecode);
    // treat empty/failed `symbol()` as absent and let `resolve()` fall back safely.
    let accounting_asset_symbol = if accounting_asset == [0u8; 20] {
        None
    } else {
        let asset_hex = address_hex(&accounting_asset);
        match view(call, &asset_hex, "symbol()", &[]).await {
            Ok(raw) if !raw.is_empty() => decode_string(&raw).ok(),
            _ => None,
        }
    };

    Ok(ChainMarket {
        factory_address: address_hex(&market_factory),
        is_valid_market,
        sy_address: sy_hex,
        pt_address: pt_hex,
        yt_address: yt_hex,
        yield_token_address: address_hex(&yield_token),
        accounting_asset_address: address_hex(&accounting_asset),
        accounting_asset_type,
        accounting_asset_decimals,
        accounting_asset_symbol,
        sy_symbol,
        sy_decimals,
        pt_symbol,
        pt_decimals,
        yt_decimals,
        expiry,
        scalar_root,
        market_version,
    })
}

/// Read all static Pendle market views from the chain through `call`,
/// requiring the market to belong to `factory_address`.
pub async fn fetch_chain_market(
    call: &impl ViewCall,
    factory_address: &str,
    router_address: &str,
    market_address: &str,
) -> Result<ChainMarket, String> {
    fetch_chain_market_with_factories(call, &[factory_address], router_address, market_address)
        .await
}

/// Resolve the Pendle market at `market_address` on `chain_id` for `token_kind`,
/// verifying `market.factory()` against `allowed_factories`.
pub async fn fetch_definition_with_factories(
    call: &impl ViewCall,
    chain_id: u64,
    allowed_factories: &[&str],
    router_address: &str,
    market_address: &str,
    token_kind: PendleTokenKind,
) -> Result<MarketDefinition, String> {
    require_chain(VENUE, chain_id)?;
    let chain =
        fetch_chain_market_with_factories(call, allowed_factories, router_address, market_address)
            .await?;
    resolve(
        chain_id,
        &chain.factory_address,
        router_address,
        market_address,
        token_kind,
        &chain,
    )
}

/// Resolve the Pendle market at `market_address` on `chain_id` for `token_kind`.
pub async fn fetch_definition(
    call: &impl ViewCall,
    chain_id: u64,
    factory_address: &str,
    router_address: &str,
    market_address: &str,
    token_kind: PendleTokenKind,
) -> Result<MarketDefinition, String> {
    fetch_definition_with_factories(
        call,
        chain_id,
        &[factory_address],
        router_address,
        market_address,
        token_kind,
    )
    .await
}

#[cfg(test)]
#[path = "definition_tests.rs"]
mod tests;
