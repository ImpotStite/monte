//! Pendle Limit Order Book (`PENDLELOB`) market definitions:
//! `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`.
//!
//! Each Pendle limit order book market mirrors a Pendle V2 pool into paired
//! `PT` and `YT` books quoted in the SY's `accountingAsset` (`P_PT, P_YT` in
//! `(0, 1)`, `P_PT + P_YT = 1`). Market metadata is resolved once at startup
//! from Pendle's public REST API (`GET /v1/{chainId}/markets/{address}`) so
//! recording works across every Pendle EVM chain without an archive RPC.

use crate::evm::chains::require_chain;
use crate::evm::hex::{address_hex, parse_address, parse_contract_address};
use crate::market_rest::{DistinctNames, get_json, instrument_symbol};
use crate::pendle::definition::{
    PendleTokenKind, canonical_asset_part_for_venue, format_expiry_date,
};
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix for Pendle Limit Order Book markets.
pub const VENUE: &str = "PENDLELOB";
/// Deterministic CREATE2 `PendleLimitRouter` contract address across all
/// supported Pendle EVM chains.
pub const LIMIT_ROUTER: &str = "0x000000000000c9b3e2c3ec88b1b4c0cd853f4321";
/// Default Pendle V2 Core REST base URL.
pub const DEFAULT_REST_URL: &str = "https://api-v2.pendle.finance/core";
/// Default Pendle V2 Engine.IO v4 / Socket.IO WebSocket URL.
pub const DEFAULT_WS_URL: &str = "wss://api-v2.pendle.finance/socket.io/?EIO=4&transport=websocket";
/// Socket.IO namespace used by Pendle's order-book venue stream.
pub const SOCKET_IO_NAMESPACE: &str = "/pendle-v2";
/// Default implied-APY precision bucket (`10^-3%` = `0.001%` = `0.1 bp` APY).
pub const DEFAULT_PRECISION_DECIMAL: i8 = 3;
/// Minimum allowed `precisionDecimal` on Pendle's order-book rooms.
pub const MIN_PRECISION_DECIMAL: i8 = -3;
/// Maximum allowed `precisionDecimal` on Pendle's order-book rooms.
pub const MAX_PRECISION_DECIMAL: i8 = 3;
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// EVM mainnet chains supported by Pendle's Limit Order Book API
/// (matching `PENDLE` AMM's supported chain set).
pub const SUPPORTED_CHAINS: &[u64] = crate::pendle::SUPPORTED_CHAINS;

/// One requested Pendle LOB instrument to resolve at recorder startup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarketRequest {
    pub chain_id: u64,
    pub market_address: String,
    pub token_kind: PendleTokenKind,
    pub precision_decimal: i8,
    pub expected_instrument: Option<String>,
}

/// Resolved metadata for one `PENDLELOB` PT or YT instrument, written into
/// Avro segment headers as `market_definition`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`.
    pub instrument: String,
    /// EIP-155 chain ID (`1`, `56`, `143`, `196`, `999`, `4663`, `8453`, `9745`, `42161`).
    pub chain_id: u64,
    /// Whether this instrument tracks the market's `PT` or `YT` book.
    pub token_kind: PendleTokenKind,
    /// PendleMarket contract address, lowercase `0x` hex.
    pub market_address: String,
    /// Standardized Yield (`SY`) contract address, lowercase `0x` hex.
    pub sy_address: String,
    /// Principal Token (`PT`) contract address, lowercase `0x` hex.
    pub pt_address: String,
    /// Yield Token (`YT`) contract address, lowercase `0x` hex.
    pub yt_address: String,
    /// SY `accountingAsset` address, lowercase `0x` hex (zero address for native asset).
    pub accounting_asset_address: String,
    /// Raw `PT.symbol()` string (e.g. `"PT-sUSDE-28JAN2027"`).
    pub pt_symbol: String,
    /// Raw `SY.symbol()` string (e.g. `"SY-sUSDE"`).
    pub sy_symbol: String,
    /// Accounting asset symbol (e.g. `"USDe"` or `"MON"`).
    pub accounting_asset_symbol: String,
    /// `PT.decimals()` (always equal to `YT.decimals()`).
    pub pt_decimals: u8,
    /// `SY.decimals()`.
    pub sy_decimals: u8,
    /// `accountingAsset.decimals()`.
    pub accounting_asset_decimals: u8,
    /// Market maturity timestamp in Unix seconds.
    pub expiry: u64,
    /// Socket.IO room precision bucket (`-3..=3`, default `3` = `0.001%` APY).
    pub precision_decimal: i8,
}

impl MarketDefinition {
    /// The part of the instrument ID after the `PENDLELOB.` prefix.
    pub fn symbol(&self) -> &str {
        instrument_symbol(&self.instrument)
    }

    /// Archive directory name (`<chain_id>_<market_address>_pt` or `_yt`),
    /// stored under `pendlelob/events/`.
    pub fn market_dir(&self) -> String {
        format!(
            "{}_{}_{}",
            self.chain_id,
            self.market_address,
            self.token_kind.dir_suffix()
        )
    }

    /// Pendle Socket.IO room name for this market's order book.
    pub fn socket_room(&self) -> String {
        socket_room(self.chain_id, &self.market_address, self.precision_decimal)
    }
}

/// Build the Socket.IO room name subscribed on namespace `/pendle-v2`.
pub fn socket_room(chain_id: u64, market_address: &str, precision_decimal: i8) -> String {
    format!(
        "market:{chain_id}-{}:order-book:precision-{precision_decimal}",
        market_address.to_ascii_lowercase()
    )
}

/// Parse the token kind (`PT` or `YT`) and `00:00:00 UTC` expiry timestamp (in
/// Unix seconds) encoded in a `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`
/// instrument ID.
pub fn parse_instrument_expiry_and_kind(instrument: &str) -> Option<(PendleTokenKind, u64)> {
    let rest = instrument.strip_prefix("PENDLELOB.")?;
    let (chain_str, body) = rest.split_once('.')?;
    if chain_str.is_empty() || !chain_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (kind_str, after_kind) = body.split_once('_')?;
    let kind = match kind_str {
        "PT" => PendleTokenKind::Pt,
        "YT" => PendleTokenKind::Yt,
        _ => return None,
    };
    let (before_addr, addr6) = after_kind.rsplit_once('_')?;
    if addr6.len() != 6 || !addr6.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let (asset, date_str) = before_addr.rsplit_once('_')?;
    if asset.is_empty() {
        return None;
    }
    let expiry_s = parse_ddmmmyyyy_utc_seconds(date_str)?;
    Some((kind, expiry_s))
}

fn parse_ddmmmyyyy_utc_seconds(raw: &str) -> Option<u64> {
    if raw.len() != 9 || !raw.is_ascii() {
        return None;
    }
    let day: u32 = raw[0..2].parse().ok()?;
    let month: u32 = match &raw[2..5] {
        "JAN" => 1,
        "FEB" => 2,
        "MAR" => 3,
        "APR" => 4,
        "MAY" => 5,
        "JUN" => 6,
        "JUL" => 7,
        "AUG" => 8,
        "SEP" => 9,
        "OCT" => 10,
        "NOV" => 11,
        "DEC" => 12,
        _ => return None,
    };
    let year: i32 = raw[5..9].parse().ok()?;
    let date = chrono::NaiveDate::from_ymd_opt(year, month, day)?;
    let dt = date.and_hms_opt(0, 0, 0)?;
    u64::try_from(dt.and_utc().timestamp()).ok()
}

/// Check that `chain_id` is one of [`SUPPORTED_CHAINS`] and registered in `KNOWN_CHAINS`.
pub fn validate_chain(chain_id: u64) -> Result<&'static crate::evm::chains::ChainSpec, String> {
    if !SUPPORTED_CHAINS.contains(&chain_id) {
        let supported = SUPPORTED_CHAINS
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "{VENUE} chain_id {chain_id} is not supported (expected one of {supported})"
        ));
    }
    require_chain(VENUE, chain_id)
}

/// Check that `precision_decimal` lies in `[-3, 3]`.
pub fn validate_precision(precision_decimal: i8) -> Result<i8, String> {
    if !(MIN_PRECISION_DECIMAL..=MAX_PRECISION_DECIMAL).contains(&precision_decimal) {
        return Err(format!(
            "{VENUE} precision_decimal {precision_decimal} must be in {MIN_PRECISION_DECIMAL}..={MAX_PRECISION_DECIMAL}"
        ));
    }
    Ok(precision_decimal)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiMarketResponse {
    pub chain_id: u64,
    pub address: String,
    pub expiry: String,
    pub pt: ApiToken,
    pub yt: ApiToken,
    pub sy: ApiToken,
    pub accounting_asset: ApiToken,
    #[serde(default)]
    pub is_whitelisted_limit_order: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiToken {
    pub address: String,
    pub symbol: String,
    pub decimals: u8,
}

/// Resolve one [`ApiMarketResponse`] into a canonical [`MarketDefinition`].
pub fn resolve(
    chain_id: u64,
    market_address: &str,
    token_kind: PendleTokenKind,
    precision_decimal: i8,
    api: &ApiMarketResponse,
) -> Result<MarketDefinition, String> {
    let chain_spec = validate_chain(chain_id)?;
    validate_precision(precision_decimal)?;
    let parsed_market = parse_contract_address(market_address)
        .map_err(|err| format!("{VENUE} market address {market_address:?}: {err}"))?;
    let market_hex = address_hex(&parsed_market);

    if api.chain_id != chain_id {
        return Err(format!(
            "{VENUE} market {market_hex} returned chainId {}, expected {chain_id}",
            api.chain_id
        ));
    }
    let api_market = parse_contract_address(&api.address).map_err(|err| {
        format!(
            "{VENUE} market {market_hex} API address {:?}: {err}",
            api.address
        )
    })?;
    if api_market != parsed_market {
        return Err(format!(
            "{VENUE} market {market_hex} API returned address {}",
            address_hex(&api_market)
        ));
    }
    if !api.is_whitelisted_limit_order {
        return Err(format!(
            "{VENUE} market {market_hex} on chain {chain_id} is not whitelisted for limit orders"
        ));
    }

    let sy_hex =
        address_hex(&parse_contract_address(&api.sy.address).map_err(|err| {
            format!("{VENUE} market {market_hex} SY {:?}: {err}", api.sy.address)
        })?);
    let pt_hex =
        address_hex(&parse_contract_address(&api.pt.address).map_err(|err| {
            format!("{VENUE} market {market_hex} PT {:?}: {err}", api.pt.address)
        })?);
    let yt_hex =
        address_hex(&parse_contract_address(&api.yt.address).map_err(|err| {
            format!("{VENUE} market {market_hex} YT {:?}: {err}", api.yt.address)
        })?);
    if sy_hex == pt_hex || sy_hex == yt_hex || pt_hex == yt_hex {
        return Err(format!(
            "{VENUE} market {market_hex} returned duplicate token addresses ({sy_hex}, {pt_hex}, {yt_hex})"
        ));
    }
    let accounting_bytes = parse_address(&api.accounting_asset.address).map_err(|err| {
        format!(
            "{VENUE} market {market_hex} accountingAsset {:?}: {err}",
            api.accounting_asset.address
        )
    })?;
    let accounting_hex = address_hex(&accounting_bytes);

    if api.pt.decimals != api.yt.decimals {
        return Err(format!(
            "{VENUE} market {market_hex} PT decimals ({}) differ from YT decimals ({})",
            api.pt.decimals, api.yt.decimals
        ));
    }
    if api.pt.decimals > 38 || api.sy.decimals > 38 || api.accounting_asset.decimals > 38 {
        return Err(format!(
            "{VENUE} market {market_hex} has decimals beyond 38 (pt={}, sy={}, asset={})",
            api.pt.decimals, api.sy.decimals, api.accounting_asset.decimals
        ));
    }
    if api.pt.decimals != api.accounting_asset.decimals {
        return Err(format!(
            "{VENUE} market {market_hex} PT decimals ({}) differ from accountingAsset decimals ({}); \
             cannot scale notionalSize / pySize safely",
            api.pt.decimals, api.accounting_asset.decimals
        ));
    }

    let expiry = parse_expiry_seconds(&api.expiry, &market_hex)?;
    if expiry == 0 {
        return Err(format!("{VENUE} market {market_hex} has zero expiry"));
    }

    let asset_part = canonical_asset_part_for_venue(VENUE, &api.sy.symbol, &api.pt.symbol)?;
    let date_part = format_expiry_date(expiry);
    let addr6 = market_hex[2..8].to_ascii_uppercase();
    let instrument = format!(
        "{VENUE}.{chain_id}.{}_{asset_part}_{date_part}_{addr6}",
        token_kind.prefix()
    );

    let accounting_asset_symbol = if !api.accounting_asset.symbol.trim().is_empty() {
        api.accounting_asset.symbol.trim().to_owned()
    } else if accounting_bytes == [0u8; 20] {
        chain_spec.native_symbol.to_owned()
    } else {
        asset_part
    };

    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        chain_id,
        token_kind,
        market_address: market_hex,
        sy_address: sy_hex,
        pt_address: pt_hex,
        yt_address: yt_hex,
        accounting_asset_address: accounting_hex,
        pt_symbol: api.pt.symbol.clone(),
        sy_symbol: api.sy.symbol.clone(),
        accounting_asset_symbol,
        pt_decimals: api.pt.decimals,
        sy_decimals: api.sy.decimals,
        accounting_asset_decimals: api.accounting_asset.decimals,
        expiry,
        precision_decimal,
    })
}

fn parse_expiry_seconds(raw: &str, market_hex: &str) -> Result<u64, String> {
    let dt = DateTime::parse_from_rfc3339(raw.trim()).map_err(|err| {
        format!("{VENUE} market {market_hex} invalid RFC3339 expiry {raw:?}: {err}")
    })?;
    u64::try_from(dt.timestamp())
        .map_err(|_| format!("{VENUE} market {market_hex} negative expiry {raw:?}"))
}

/// Resolve a batch of [`MarketRequest`]s against `rest_url`, deduplicating REST
/// requests per unique `(chain_id, market_address)` across paired `PT`/`YT`
/// entries and enforcing distinct resolved instrument IDs.
pub async fn resolve_markets(
    http: &reqwest::Client,
    rest_url: &str,
    requests: &[MarketRequest],
) -> Result<Vec<MarketDefinition>, String> {
    if requests.is_empty() {
        return Err(format!("{VENUE} recorded instruments must not be empty"));
    }
    let base = rest_url.trim_end_matches('/');
    let mut cache: BTreeMap<(u64, String), ApiMarketResponse> = BTreeMap::new();
    let mut distinct = DistinctNames::new("PENDLELOB markets");
    let mut out = Vec::with_capacity(requests.len());

    for req in requests {
        validate_chain(req.chain_id)?;
        validate_precision(req.precision_decimal)?;
        let market_hex =
            address_hex(&parse_contract_address(&req.market_address).map_err(|err| {
                format!("{VENUE} market_address {:?}: {err}", req.market_address)
            })?);
        let key = (req.chain_id, market_hex.clone());
        let api = match cache.get(&key) {
            Some(cached) => cached,
            None => {
                let url = format!("{base}/v1/{}/markets/{market_hex}", req.chain_id);
                let fetched: ApiMarketResponse = get_json(http, VENUE, &url).await?;
                cache.entry(key).or_insert(fetched)
            }
        };
        let def = resolve(
            req.chain_id,
            &market_hex,
            req.token_kind,
            req.precision_decimal,
            api,
        )?;
        if let Some(expected) = req.expected_instrument.as_deref()
            && def.instrument != expected
        {
            return Err(format!(
                "{VENUE} market {market_hex} resolved to {}, expected {expected}",
                def.instrument
            ));
        }
        distinct.insert(
            &def.instrument,
            format!("{}:{market_hex}:{:?}", req.chain_id, req.token_kind),
        )?;
        out.push(def);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::chains::{
        ARBITRUM_CHAIN_ID, BSC_CHAIN_ID, ETHEREUM_CHAIN_ID, MONAD_CHAIN_ID, PLASMA_CHAIN_ID,
        ROBINHOOD_CHAIN_ID, XLAYER_CHAIN_ID,
    };

    const SUSDE_MARKET: &str = "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b";

    fn sample_api() -> ApiMarketResponse {
        ApiMarketResponse {
            chain_id: MONAD_CHAIN_ID,
            address: SUSDE_MARKET.to_owned(),
            expiry: "2027-01-28T00:00:00.000Z".to_owned(),
            pt: ApiToken {
                address: "0x39148079bca3abf3f3b40f6f1c1b1ae1f2927d13".to_owned(),
                symbol: "PT-sUSDE-28JAN2027".to_owned(),
                decimals: 18,
            },
            yt: ApiToken {
                address: "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd".to_owned(),
                symbol: "YT-sUSDE-28JAN2027".to_owned(),
                decimals: 18,
            },
            sy: ApiToken {
                address: "0xd1279361528c3c4588506e1746f81175dfa5f64e".to_owned(),
                symbol: "SY-sUSDE".to_owned(),
                decimals: 18,
            },
            accounting_asset: ApiToken {
                address: "0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34".to_owned(),
                symbol: "USDe".to_owned(),
                decimals: 18,
            },
            is_whitelisted_limit_order: true,
        }
    }

    #[test]
    fn resolves_paired_pt_and_yt_matching_pendle_amm_naming() {
        let api = sample_api();
        let pt = resolve(
            MONAD_CHAIN_ID,
            SUSDE_MARKET,
            PendleTokenKind::Pt,
            DEFAULT_PRECISION_DECIMAL,
            &api,
        )
        .unwrap();
        let yt = resolve(
            MONAD_CHAIN_ID,
            SUSDE_MARKET,
            PendleTokenKind::Yt,
            DEFAULT_PRECISION_DECIMAL,
            &api,
        )
        .unwrap();

        assert_eq!(pt.instrument, "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C");
        assert_eq!(yt.instrument, "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C");
        assert_eq!(pt.symbol(), "143.PT_SUSDE_28JAN2027_9BF15C");
        assert_eq!(pt.expiry, 1_801_094_400);
        assert_eq!(
            pt.market_dir(),
            "143_0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_pt"
        );
        assert_eq!(
            yt.market_dir(),
            "143_0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_yt"
        );
        assert_eq!(
            pt.socket_room(),
            "market:143-0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b:order-book:precision-3"
        );
    }

    #[test]
    fn supports_mixed_sy_decimals_native_accounting_and_unicode_symbols() {
        let mut api = sample_api();
        api.chain_id = ETHEREUM_CHAIN_ID;
        api.sy.symbol = "SY-USD₮-Scaled18".to_owned();
        api.sy.decimals = 18;
        api.pt.decimals = 6;
        api.yt.decimals = 6;
        api.accounting_asset.decimals = 6;
        api.accounting_asset.address = "0x0000000000000000000000000000000000000000".to_owned();
        api.accounting_asset.symbol = String::new();

        let def = resolve(
            ETHEREUM_CHAIN_ID,
            SUSDE_MARKET,
            PendleTokenKind::Pt,
            2,
            &api,
        )
        .unwrap();
        assert_eq!(def.instrument, "PENDLELOB.1.PT_USDT_28JAN2027_9BF15C");
        assert_eq!(def.accounting_asset_symbol, "ETH");
        assert_eq!(def.precision_decimal, 2);
    }

    #[test]
    fn resolves_all_nine_supported_chains_with_native_fallback_and_mixed_decimals() {
        use crate::evm::chains::{BASE_CHAIN_ID, HYPEREVM_CHAIN_ID};
        use std::collections::BTreeSet;

        let mut instruments = BTreeSet::new();
        let mut dirs = BTreeSet::new();
        let mut rooms = BTreeSet::new();
        for (cid, expected_native) in [
            (ETHEREUM_CHAIN_ID, "ETH"),
            (BSC_CHAIN_ID, "BNB"),
            (MONAD_CHAIN_ID, "MON"),
            (XLAYER_CHAIN_ID, "OKB"),
            (HYPEREVM_CHAIN_ID, "HYPE"),
            (ROBINHOOD_CHAIN_ID, "ETH"),
            (BASE_CHAIN_ID, "ETH"),
            (PLASMA_CHAIN_ID, "XPL"),
            (ARBITRUM_CHAIN_ID, "ETH"),
        ] {
            let mut api = sample_api();
            api.chain_id = cid;
            api.accounting_asset.address =
                "0x0000000000000000000000000000000000000000".to_owned();
            api.accounting_asset.symbol = String::new();
            let def = resolve(
                cid,
                SUSDE_MARKET,
                PendleTokenKind::Pt,
                DEFAULT_PRECISION_DECIMAL,
                &api,
            )
            .unwrap();
            assert_eq!(
                def.instrument,
                format!("PENDLELOB.{cid}.PT_SUSDE_28JAN2027_9BF15C")
            );
            assert_eq!(def.accounting_asset_symbol, expected_native, "chain {cid}");
            assert!(instruments.insert(def.instrument.clone()));
            assert!(dirs.insert(def.market_dir()));
            assert!(rooms.insert(def.socket_room()));
        }

        // X Layer mixed sy=18 / pt=6 / accountingAsset=6 (sUSDat).
        let mut xlayer_mixed = sample_api();
        xlayer_mixed.chain_id = XLAYER_CHAIN_ID;
        xlayer_mixed.address = "0x56d13f02c0b6610c84f0306a074eb00a79de567a".to_owned();
        xlayer_mixed.sy.symbol = "SY-sUSDat".to_owned();
        xlayer_mixed.sy.decimals = 18;
        xlayer_mixed.pt.symbol = "PT-sUSDat-24JUN2027".to_owned();
        xlayer_mixed.pt.decimals = 6;
        xlayer_mixed.yt.decimals = 6;
        xlayer_mixed.accounting_asset.symbol = "USDat".to_owned();
        xlayer_mixed.accounting_asset.decimals = 6;
        xlayer_mixed.expiry = "2027-06-24T00:00:00.000Z".to_owned();
        let xlayer_def = resolve(
            XLAYER_CHAIN_ID,
            "0x56d13f02c0b6610c84f0306a074eb00a79de567a",
            PendleTokenKind::Yt,
            3,
            &xlayer_mixed,
        )
        .unwrap();
        assert_eq!(
            xlayer_def.instrument,
            "PENDLELOB.196.YT_SUSDAT_24JUN2027_56D13F"
        );
        assert_eq!(xlayer_def.sy_decimals, 18);
        assert_eq!(xlayer_def.pt_decimals, 6);
    }

    #[test]
    fn rejects_non_whitelisted_bad_precision_bad_chain_and_decimal_mismatch() {
        let mut not_wl = sample_api();
        not_wl.is_whitelisted_limit_order = false;
        assert!(
            resolve(
                MONAD_CHAIN_ID,
                SUSDE_MARKET,
                PendleTokenKind::Pt,
                3,
                &not_wl
            )
            .unwrap_err()
            .contains("not whitelisted")
        );

        let api = sample_api();
        assert!(
            resolve(MONAD_CHAIN_ID, SUSDE_MARKET, PendleTokenKind::Pt, 4, &api)
                .unwrap_err()
                .contains("precision_decimal")
        );
        assert!(
            resolve(10_143, SUSDE_MARKET, PendleTokenKind::Pt, 3, &api)
                .unwrap_err()
                .contains("not supported")
        );

        let mut mismatch = sample_api();
        mismatch.accounting_asset.decimals = 6;
        assert!(
            resolve(
                MONAD_CHAIN_ID,
                SUSDE_MARKET,
                PendleTokenKind::Pt,
                3,
                &mismatch
            )
            .unwrap_err()
            .contains("accountingAsset decimals")
        );

        let mut wrong_chain = sample_api();
        wrong_chain.chain_id = ARBITRUM_CHAIN_ID;
        assert!(
            resolve(
                MONAD_CHAIN_ID,
                SUSDE_MARKET,
                PendleTokenKind::Pt,
                3,
                &wrong_chain
            )
            .unwrap_err()
            .contains("chainId")
        );
    }

    #[test]
    fn definition_round_trips_and_rejects_unknown_fields() {
        let def = resolve(
            MONAD_CHAIN_ID,
            SUSDE_MARKET,
            PendleTokenKind::Yt,
            3,
            &sample_api(),
        )
        .unwrap();
        let json = serde_json::to_string(&def).unwrap();
        let decoded: MarketDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, def);

        let mut map: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&json).unwrap();
        map.insert("extra".to_owned(), serde_json::Value::Bool(true));
        assert!(
            serde_json::from_value::<MarketDefinition>(serde_json::Value::Object(map)).is_err()
        );
    }

    #[test]
    fn parses_instrument_expiry_and_kind_and_rejects_invalid_ids() {
        assert_eq!(
            parse_instrument_expiry_and_kind("PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C"),
            Some((PendleTokenKind::Pt, 1_801_094_400))
        );
        assert_eq!(
            parse_instrument_expiry_and_kind("PENDLELOB.1.YT_REUSD_20MAY2027_081E16"),
            Some((PendleTokenKind::Yt, 1_810_771_200))
        );
        assert_eq!(
            parse_instrument_expiry_and_kind("PENDLELOB.1.PT_WETH_29FEB2028_ABCDEF"),
            Some((PendleTokenKind::Pt, 1_835_395_200))
        );
        // Invalid calendar date (2027 is not a leap year)
        assert_eq!(
            parse_instrument_expiry_and_kind("PENDLELOB.1.PT_WETH_29FEB2027_ABCDEF"),
            None
        );
        // Wrong venue or malformed suffix
        assert_eq!(
            parse_instrument_expiry_and_kind("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"),
            None
        );
        assert_eq!(
            parse_instrument_expiry_and_kind("PENDLELOB.143.PT_SUSDE_28JAN2027_123"),
            None
        );
        assert_eq!(
            parse_instrument_expiry_and_kind("PENDLELOB.143.LP_SUSDE_28JAN2027_9BF15C"),
            None
        );
    }
}
