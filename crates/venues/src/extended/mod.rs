//! Extended Exchange market definitions: what a market is, looked up from the
//! venue's public `GET /api/v1/info/markets` API, and the instrument ID every
//! installation gives it.
//!
//! A host names the markets it wants by Extended native market name (`BTC-USD`,
//! `ETH-USD`, `BTCSPOT-USD`). RFQ markets (`isRfq: true`) are rejected at
//! startup because their indicative order book and order submission path
//! (`POST /api/v1/user/order/rfq`) differ from standard order-book markets.
//!
//! Naming rule, keeping only ASCII letters and digits, uppercased, with
//! `USDC` as the canonical quote (matching Hyperliquid and Lighter, since
//! Extended margins and settles all markets in USDC even though its API labels
//! `collateralAssetName` as `"USD"`):
//!
//! - a perpetual (`type == "PERPETUAL"`) is `<assetName>USDCP`: `BTC-USD` ->
//!   `EXTENDED.BTCUSDCP`.
//! - a spot market (`type == "SPOT"`) strips a trailing `SPOT` from
//!   `assetName` and appends `USDC`: `BTCSPOT-USD` (`assetName: "BTCSPOT"`) ->
//!   `EXTENDED.BTCUSDC`.

mod account;
mod budget;
mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod requests;
mod rest;
pub mod signing;
mod switch;
pub mod units;

pub use live::{
    ExtendedLiveConfig, ExtendedNetwork, ExtendedStartupInfo, connect_extended_live_venue,
};
pub use rest::{
    ExtendedBalanceParams, fetch_extended_balance_blocking, fetch_extended_spot_balance_blocking,
    read_extended_wallet_balances,
};

use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "EXTENDED";
/// The production REST API base URL.
pub const DEFAULT_REST_URL: &str = "https://api.starknet.extended.exchange";
/// The testnet (Sepolia) REST API base URL.
pub const TESTNET_REST_URL: &str = "https://api.starknet.sepolia.extended.exchange";
/// The production WebSocket base URL.
pub const DEFAULT_WS_URL: &str = "wss://api.starknet.extended.exchange";
/// The testnet (Sepolia) WebSocket base URL.
pub const TESTNET_WS_URL: &str = "wss://api.starknet.sepolia.extended.exchange";
/// Required HTTP `User-Agent` header value for Extended REST and WebSocket requests.
pub const USER_AGENT: &str = "monte/0.1";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// Canonical quote symbol used in Monte instrument IDs for Extended markets.
pub const QUOTE_ASSET: &str = "USDC";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Perp,
    Spot,
}

impl MarketKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Perp => "perp",
            Self::Spot => "spot",
        }
    }
}

/// Everything needed to read one Extended market's recording, as
/// `/api/v1/info/markets` described it when the market was resolved. Recorders
/// write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `EXTENDED.<symbol>` (e.g. `EXTENDED.BTCUSDCP`, `EXTENDED.BTCUSDC`).
    pub instrument: String,
    /// Native market name on Extended (e.g. `BTC-USD`, `BTCSPOT-USD`).
    pub market_name: String,
    pub kind: MarketKind,
    pub base: String,
    pub quote: String,
    /// Base asset display decimals (`assetPrecision`).
    pub asset_precision: u32,
    /// Collateral asset display decimals (`collateralAssetPrecision`).
    pub collateral_precision: u32,
    /// Order size step (`tradingConfig.minOrderSizeChange`).
    pub size_step: String,
    /// Price tick (`tradingConfig.minPriceChange`).
    pub price_tick: String,
    /// Minimum order quantity in base units (`tradingConfig.minOrderSize`).
    pub min_order_size: String,
    /// Maximum limit order value in collateral units (`tradingConfig.maxLimitOrderValue`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_limit_order_value: Option<String>,
    /// Market category (e.g. `Crypto`, `RWA`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `BTCUSDCP`, `BTCUSDC`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// Directory name under `extended/<kind>/events/<market_dir>/`.
    pub fn market_dir(&self) -> String {
        self.symbol().to_owned()
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct MarketsResponse {
    pub status: String,
    #[serde(default)]
    pub data: Vec<MarketInfo>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketInfo {
    pub name: String,
    #[serde(rename = "type")]
    pub market_type: String,
    #[serde(default)]
    pub category: Option<String>,
    pub asset_name: String,
    pub asset_precision: u32,
    pub collateral_asset_name: String,
    pub collateral_asset_precision: u32,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub is_rfq: bool,
    pub trading_config: TradingConfig,
    pub l2_config: L2Config,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TradingConfig {
    pub min_order_size: String,
    pub min_order_size_change: String,
    pub min_price_change: String,
    #[serde(default)]
    pub max_market_order_value: Option<String>,
    #[serde(default)]
    pub max_limit_order_value: Option<String>,
    #[serde(default)]
    pub max_position_value: Option<String>,
    #[serde(default)]
    pub max_leverage: Option<String>,
    #[serde(default)]
    pub limit_price_cap: Option<String>,
    #[serde(default)]
    pub limit_price_floor: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct L2Config {
    #[serde(rename = "type")]
    pub l2_type: String,
    pub collateral_id: String,
    pub collateral_resolution: u64,
    pub synthetic_id: String,
    pub synthetic_resolution: u64,
}

fn sanitize_token(raw: &str) -> String {
    raw.chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|ch| ch.to_ascii_uppercase())
        .collect()
}

/// Derive `(MarketKind, base, instrument_id)` from one Extended market entry.
pub fn instrument_id_for_market(info: &MarketInfo) -> Result<(MarketKind, String, String), String> {
    if info.is_rfq {
        return Err(format!(
            "Extended market {} is an RFQ market, which is not supported",
            info.name
        ));
    }
    if !matches!(info.collateral_asset_name.as_str(), "USD" | "USDC") {
        return Err(format!(
            "Extended market {} has unsupported collateral (expected USD or USDC)",
            info.name
        ));
    }
    let kind = match info.market_type.as_str() {
        "PERPETUAL" => MarketKind::Perp,
        "SPOT" => MarketKind::Spot,
        other => {
            return Err(format!(
                "Extended market {} has unsupported type {other:?}",
                info.name
            ));
        }
    };
    crate::asset_symbol::validate(VENUE, &info.asset_name)?;
    let raw_base = match kind {
        MarketKind::Perp => info.asset_name.as_str(),
        MarketKind::Spot => info
            .asset_name
            .strip_suffix("SPOT")
            .filter(|stripped| !stripped.is_empty())
            .unwrap_or(info.asset_name.as_str()),
    };
    let base = sanitize_token(raw_base);
    if base.is_empty() {
        return Err("Extended base has no ASCII letters or digits".to_owned());
    }
    let suffix = match kind {
        MarketKind::Perp => "P",
        MarketKind::Spot => "",
    };
    let instrument = format!("{VENUE}.{base}{QUOTE_ASSET}{suffix}");
    Ok((kind, base, instrument))
}

/// Resolve the definitions of `market_names`, in order, from `/api/v1/info/markets`.
/// Refuses unknown markets, RFQ markets, unsupported market types, and naming collisions.
pub fn resolve(
    market_names: &[String],
    markets: &[MarketInfo],
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Extended markets");
    market_names
        .iter()
        .map(|market_name| {
            let info = markets
                .iter()
                .find(|m| m.name == *market_name)
                .ok_or_else(|| format!("Extended lists no market {market_name}"))?;
            let (kind, base, instrument) = instrument_id_for_market(info)?;
            names.insert(&instrument, market_name)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                market_name: info.name.clone(),
                kind,
                base,
                quote: QUOTE_ASSET.to_owned(),
                asset_precision: info.asset_precision,
                collateral_precision: info.collateral_asset_precision,
                size_step: info.trading_config.min_order_size_change.clone(),
                price_tick: info.trading_config.min_price_change.clone(),
                min_order_size: info.trading_config.min_order_size.clone(),
                max_limit_order_value: info.trading_config.max_limit_order_value.clone(),
                category: info.category.clone(),
            })
        })
        .collect()
}

/// Fetch all markets from Extended's public `GET /api/v1/info/markets` endpoint.
pub async fn fetch_markets(rest_url: &str) -> Result<Vec<MarketInfo>, String> {
    let url = format!("{}/api/v1/info/markets", rest_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|err| format!("build Extended HTTP client: {err}"))?;
    let resp = client
        .get(&url)
        .send()
        .await
        .map_err(|err| format!("GET {url}: {err}"))?;
    let status = resp.status();
    let body = resp
        .text()
        .await
        .map_err(|err| format!("read {url} body: {err}"))?;
    if !status.is_success() {
        return Err(format!("GET {url} returned HTTP {status}: {body}"));
    }
    let parsed: MarketsResponse =
        serde_json::from_str(&body).map_err(|err| format!("parse {url}: {err}"))?;
    if parsed.status != "OK" {
        return Err(format!(
            "GET {url} returned non-OK status {:?}: {body}",
            parsed.status
        ));
    }
    Ok(parsed.data)
}

/// Resolve `market_names` against Extended's public REST API.
pub async fn fetch_definitions(
    rest_url: &str,
    market_names: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let markets = fetch_markets(rest_url).await?;
    resolve(market_names, &markets)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_market(name: &str, market_type: &str, asset_name: &str, is_rfq: bool) -> MarketInfo {
        MarketInfo {
            name: name.to_owned(),
            market_type: market_type.to_owned(),
            category: Some("Crypto".to_owned()),
            asset_name: asset_name.to_owned(),
            asset_precision: 5,
            collateral_asset_name: "USD".to_owned(),
            collateral_asset_precision: 6,
            active: true,
            status: "ACTIVE".to_owned(),
            is_rfq,
            trading_config: TradingConfig {
                min_order_size: "0.0001".to_owned(),
                min_order_size_change: "0.00001".to_owned(),
                min_price_change: "1".to_owned(),
                max_market_order_value: Some("1000000".to_owned()),
                max_limit_order_value: Some("15000000".to_owned()),
                max_position_value: Some("10000000".to_owned()),
                max_leverage: Some("50.00".to_owned()),
                limit_price_cap: Some("0.15".to_owned()),
                limit_price_floor: Some("0.15".to_owned()),
            },
            l2_config: L2Config {
                l2_type: "STARKX".to_owned(),
                collateral_id: "0x1".to_owned(),
                collateral_resolution: 1_000_000,
                synthetic_id: "0x4254432d3600000000000000000000".to_owned(),
                synthetic_resolution: 1_000_000,
            },
        }
    }

    #[test]
    fn resolves_perp_and_spot_names() {
        let markets = vec![
            sample_market("BTC-USD", "PERPETUAL", "BTC", false),
            sample_market("ETH-USD", "PERPETUAL", "ETH", false),
            sample_market("BTCSPOT-USD", "SPOT", "BTCSPOT", false),
            sample_market("ETHSPOT-USD", "SPOT", "ETHSPOT", false),
        ];
        let defs = resolve(
            &[
                "BTC-USD".to_owned(),
                "ETH-USD".to_owned(),
                "BTCSPOT-USD".to_owned(),
                "ETHSPOT-USD".to_owned(),
            ],
            &markets,
        )
        .unwrap();
        assert_eq!(defs[0].instrument, "EXTENDED.BTCUSDCP");
        assert_eq!(defs[0].kind, MarketKind::Perp);
        assert_eq!(defs[0].base, "BTC");
        assert_eq!(defs[0].quote, "USDC");
        assert_eq!(defs[0].market_dir(), "BTCUSDCP");

        assert_eq!(defs[1].instrument, "EXTENDED.ETHUSDCP");
        assert_eq!(defs[2].instrument, "EXTENDED.BTCUSDC");
        assert_eq!(defs[2].kind, MarketKind::Spot);
        assert_eq!(defs[2].base, "BTC");
        assert_eq!(defs[2].market_dir(), "BTCUSDC");
        assert_eq!(defs[3].instrument, "EXTENDED.ETHUSDC");
    }

    #[test]
    fn validates_before_applying_extended_ascii_only_naming() {
        let market = sample_market("USD₮0-USD", "PERPETUAL", "USD₮0", false);
        let (_, base, id) = instrument_id_for_market(&market).unwrap();
        assert_eq!(base, "USD0");
        assert_eq!(id, "EXTENDED.USD0USDCP");
        for asset in ["₮", "<BTC>"] {
            let invalid = sample_market("BTC-USD", "PERPETUAL", asset, false);
            assert!(instrument_id_for_market(&invalid).is_err());
        }
    }

    #[test]
    fn validates_the_full_spot_name_before_stripping_the_suffix() {
        let market = sample_market("ABC-SPOT-USD", "SPOT", "ABC-SPOT", false);
        let (_, base, id) = instrument_id_for_market(&market).unwrap();
        assert_eq!(base, "ABC");
        assert_eq!(id, "EXTENDED.ABCUSDC");
        for (len, valid) in [(60, true), (61, false)] {
            let name = format!("{}SPOT", "A".repeat(len));
            let market = sample_market("ABC-USD", "SPOT", &name, false);
            assert_eq!(instrument_id_for_market(&market).is_ok(), valid);
        }
    }

    #[test]
    fn rejects_rfq_markets() {
        let markets = vec![sample_market("SHOP-USD", "PERPETUAL", "SHOP", true)];
        let err = resolve(&["SHOP-USD".to_owned()], &markets).unwrap_err();
        assert!(err.contains("RFQ"), "unexpected error: {err}");
    }

    #[test]
    fn rejects_unknown_market() {
        let markets = vec![sample_market("BTC-USD", "PERPETUAL", "BTC", false)];
        let err = resolve(&["NOPE-USD".to_owned()], &markets).unwrap_err();
        assert!(err.contains("NOPE-USD"), "unexpected error: {err}");
    }
}
