//! Phoenix Eternal market definitions: Solana on-chain perpetual futures,
//! resolved from the public `history/v1/markets.json` catalog (backfill) or
//! the live `GET /v1/view/exchange` endpoint (recorder). Both build the same
//! [`MarketDefinition`].
//!
//! Every Phoenix Eternal market is a perpetual future named
//! `PHOENIX.<BASE><QUOTE>P` (ASCII letters and digits only, uppercased), e.g.
//! `SOL` + `USDC` -> `PHOENIX.SOLUSDCP`, `BRK.B` + `USDC` -> `PHOENIX.BRKBUSDCP`.

use crate::market_rest::{
    DistinctNames, get_json, instrument_symbol, parse_positive_decimal, symbol_part,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const VENUE: &str = "PHOENIX";
pub const ARCHIVE_DIR: &str = "phoenix";
pub const EVENTS_STREAM: &str = "events";
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_REST_URL: &str = "https://perp-api.phoenix.trade";
pub const DEFAULT_WS_URL: &str = "wss://perp-api.phoenix.trade/v1/ws";

/// Every Phoenix Eternal market settles in USDC with 6-decimal quote lots; the
/// history catalog hard-codes the same pair.
const QUOTE_SYMBOL: &str = "USDC";
const QUOTE_LOT_DECIMALS: u8 = 6;
/// Decimal places of the history catalog's `price_increment` / `size_increment`.
const PRICE_INCREMENT_SCALE: u32 = 15;
const SIZE_INCREMENT_SCALE: u32 = 9;

/// Written into each Phoenix segment's Avro `market_definition` header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    pub instrument: String,
    pub venue_symbol: String,
    pub asset_id: u32,
    pub market_pubkey: String,
    pub base: String,
    pub quote: String,
    pub tick_size_quote_lots: u64,
    /// Signed base-lot decimal exponent (`size_increment = 10^(-base_lot_decimals)`).
    pub base_lot_decimals: i8,
    pub quote_lot_decimals: u8,
    pub price_tick: String,
    pub quantity_step: String,
}

impl MarketDefinition {
    pub fn symbol(&self) -> &str {
        instrument_symbol(&self.instrument)
    }
}

/// Canonical instrument ID for a Phoenix Eternal perpetual: `PHOENIX.<BASE><QUOTE>P`.
pub fn instrument_id_for(base_symbol: &str, quote_symbol: &str) -> Result<String, String> {
    let base = symbol_part(VENUE, base_symbol)?;
    let quote = symbol_part(VENUE, quote_symbol)?;
    Ok(format!("{VENUE}.{base}{quote}P"))
}

/// One entry in Phoenix's `history/v1/markets.json` catalog.
#[derive(Clone, Debug, Deserialize)]
pub struct HistoryMarketListing {
    pub asset_id: u32,
    pub symbol: String,
    pub market_pubkey: String,
    pub status: String,
    pub quote_symbol: String,
    pub tick_size_quote_lots: u64,
    pub base_lot_decimals: i8,
    pub quote_lot_decimals: u8,
    pub price_increment: String,
    pub size_increment: String,
    #[serde(default)]
    pub created_at_s: Option<i64>,
    #[serde(default)]
    pub closed_at_s: Option<i64>,
    #[serde(default)]
    pub tombstoned_at_s: Option<i64>,
}

impl HistoryMarketListing {
    /// The block times `[start, end)` this listing was active for, open-ended
    /// where the catalog names no bound. The end is one past the whole second
    /// the listing closed in, whose earlier slots still belong to it.
    ///
    /// Uses `closed_at_s` / `tombstoned_at_s` (not `deleted_at_s`, which can occur
    /// long after symbol reuse). `None` for an `uninitialized` listing and for one
    /// that retired at a time the catalog does not know.
    pub fn active_range_s(&self) -> Option<(i64, i64)> {
        let end = match self.closed_at_s.or(self.tombstoned_at_s) {
            _ if self.status == "uninitialized" => return None,
            Some(closed) => closed.saturating_add(1),
            None if matches!(self.status.as_str(), "closed" | "tombstoned" | "deleted") => {
                return None;
            }
            None => i64::MAX,
        };
        Some((self.created_at_s.unwrap_or(i64::MIN), end))
    }

    /// Whether this listing was active at any time in `[window_start_s, window_end_s)`.
    pub fn overlaps_window(&self, window_start_s: i64, window_end_s: i64) -> bool {
        self.active_range_s()
            .is_some_and(|(start, end)| start < window_end_s && end > window_start_s)
    }
}

/// A history listing resolved for a backfill window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryMarket {
    pub definition: MarketDefinition,
    /// The listing's [`HistoryMarketListing::active_range_s`]. Outside it the
    /// symbol may belong to another listing.
    pub active_start_s: i64,
    pub active_end_s: i64,
}

/// Top-level `history/v1/markets.json` document published by `phoenix-db-cronjob`.
#[derive(Clone, Debug, Deserialize)]
pub struct HistoryMarketsIndex {
    pub schema_version: String,
    pub markets: Vec<HistoryMarketListing>,
}

/// Recorded-instruments entry (`{"symbol": "SOL"}` or `{"symbol": "SNDK", "asset_id": 7}`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketRequest {
    pub symbol: String,
    #[serde(default)]
    pub asset_id: Option<u32>,
}

/// Build a [`MarketDefinition`] from one `history/v1/markets.json` listing.
pub fn definition_from_history_listing(
    listing: &HistoryMarketListing,
) -> Result<MarketDefinition, String> {
    let venue_symbol = listing.symbol.trim();
    if venue_symbol.is_empty() {
        return Err("PHOENIX market listing has empty symbol".to_string());
    }
    if listing.tick_size_quote_lots == 0 {
        return Err(format!(
            "PHOENIX market {venue_symbol} (asset_id={}) has zero tick_size_quote_lots",
            listing.asset_id
        ));
    }
    let quote = symbol_part(VENUE, listing.quote_symbol.trim())?;
    let base = symbol_part(VENUE, venue_symbol)?;
    let instrument = instrument_id_for(venue_symbol, &quote)?;
    let price_tick = listing.price_increment.trim().to_string();
    if parse_positive_decimal(&price_tick).is_none() {
        return Err(format!(
            "PHOENIX market {venue_symbol} has non-positive price_increment {:?}",
            listing.price_increment
        ));
    }
    let quantity_step = listing.size_increment.trim().to_string();
    if parse_positive_decimal(&quantity_step).is_none() {
        return Err(format!(
            "PHOENIX market {venue_symbol} has non-positive size_increment {:?}",
            listing.size_increment
        ));
    }
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        venue_symbol: venue_symbol.to_string(),
        asset_id: listing.asset_id,
        market_pubkey: listing.market_pubkey.trim().to_string(),
        base,
        quote,
        tick_size_quote_lots: listing.tick_size_quote_lots,
        base_lot_decimals: listing.base_lot_decimals,
        quote_lot_decimals: listing.quote_lot_decimals,
        price_tick,
        quantity_step,
    })
}

/// Resolve `requests` against `history/v1/markets.json` for `[window_start_s, window_end_s)`.
/// A listing that was never active in the window is an error, pinned by
/// `asset_id` or not.
pub fn resolve_history_markets(
    index: &HistoryMarketsIndex,
    requests: &[MarketRequest],
    window_start_s: i64,
    window_end_s: i64,
) -> Result<Vec<HistoryMarket>, String> {
    let mut by_symbol: HashMap<String, Vec<&HistoryMarketListing>> = HashMap::new();
    for listing in &index.markets {
        by_symbol
            .entry(listing.symbol.trim().to_ascii_uppercase())
            .or_default()
            .push(listing);
    }

    let mut seen_symbols = HashSet::new();
    let mut names = DistinctNames::new(VENUE);
    let mut out = Vec::with_capacity(requests.len());

    for req in requests {
        let key = req.symbol.trim().to_ascii_uppercase();
        if key.is_empty() {
            return Err("PHOENIX recorded instrument has empty symbol".to_string());
        }
        if !seen_symbols.insert(key.clone()) {
            return Err(format!("duplicate PHOENIX symbol {:?}", req.symbol));
        }
        let Some(candidates) = by_symbol.get(&key) else {
            return Err(format!(
                "PHOENIX symbol {:?} not found in history/v1/markets.json",
                req.symbol
            ));
        };

        let chosen = if let Some(wanted_id) = req.asset_id {
            candidates
                .iter()
                .copied()
                .find(|m| m.asset_id == wanted_id)
                .ok_or_else(|| {
                    format!(
                        "PHOENIX symbol {:?} with asset_id {wanted_id} not found in history/v1/markets.json",
                        req.symbol
                    )
                })?
        } else {
            let overlapping: Vec<&HistoryMarketListing> = candidates
                .iter()
                .copied()
                .filter(|m| m.overlaps_window(window_start_s, window_end_s))
                .collect();
            match overlapping.as_slice() {
                [only] => *only,
                [] => {
                    return Err(format!(
                        "no PHOENIX listing for {:?} overlaps [{window_start_s}, {window_end_s})",
                        req.symbol
                    ));
                }
                many => {
                    let ids: Vec<String> = many.iter().map(|m| m.asset_id.to_string()).collect();
                    return Err(format!(
                        "multiple PHOENIX listings for {:?} overlap [{window_start_s}, {window_end_s}) \
                         (asset_ids: {}); specify asset_id explicitly or split the window at the relisting",
                        req.symbol,
                        ids.join(", ")
                    ));
                }
            }
        };

        let (active_start_s, active_end_s) = chosen
            .active_range_s()
            .filter(|_| chosen.overlaps_window(window_start_s, window_end_s))
            .ok_or_else(|| {
                format!(
                    "PHOENIX listing {:?} (asset_id={}) was not active in \
                     [{window_start_s}, {window_end_s})",
                    req.symbol, chosen.asset_id
                )
            })?;
        let definition = definition_from_history_listing(chosen)?;
        names.insert(&definition.instrument, &definition.venue_symbol)?;
        out.push(HistoryMarket {
            definition,
            active_start_s,
            active_end_s,
        });
    }
    Ok(out)
}

/// `GET /v1/view/exchange` (`phoenix_api_types::ExchangeView`), trimmed to
/// what a market definition needs.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExchangeView {
    pub markets: Vec<ExchangeMarketConfig>,
}

/// One `ExchangeView.markets[]` entry (`phoenix_api_types::ExchangeMarketConfig`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExchangeMarketConfig {
    /// Asset symbol, such as `SOL`; the same spelling as the history catalog.
    pub symbol: String,
    pub asset_id: u32,
    /// camelCase `MarketStatus`: `active`, `postOnly`, `paused`, `closed`,
    /// `tombstoned`, or `uninitialized`.
    pub market_status: String,
    pub market_pubkey: String,
    /// Quote lots per base lot per tick.
    pub tick_size: u64,
    pub base_lots_decimals: i8,
}

/// `value / 10^scale` as the history catalog prints it: no trailing zeros.
fn format_scaled(value: u128, scale: u32) -> String {
    let factor = 10_u128.pow(scale);
    let (whole, frac) = (value / factor, value % factor);
    if frac == 0 {
        return whole.to_string();
    }
    let frac = format!("{frac:0width$}", width = scale as usize);
    format!("{whole}.{}", frac.trim_end_matches('0'))
}

/// The history catalog listing `market` corresponds to, with
/// `price_increment = tick_size * 10^(base_lots_decimals - 6)` and
/// `size_increment = 10^-base_lots_decimals`, as `phoenix-db-cronjob` derives them.
fn listing_from_exchange_market(
    market: &ExchangeMarketConfig,
) -> Result<HistoryMarketListing, String> {
    let b = market.base_lots_decimals;
    if !(-9..=9).contains(&b) {
        return Err(format!(
            "PHOENIX market {} has out-of-range baseLotsDecimals {b}",
            market.symbol
        ));
    }
    // Both exponents are in 0..=18 for b in -9..=9, and tick * 10^18 fits u128.
    let price_exponent =
        PRICE_INCREMENT_SCALE as i32 + i32::from(b) - i32::from(QUOTE_LOT_DECIMALS);
    let size_exponent = SIZE_INCREMENT_SCALE as i32 - i32::from(b);
    let price_coefficient = u128::from(market.tick_size) * 10_u128.pow(price_exponent as u32);
    let size_coefficient = 10_u128.pow(size_exponent as u32);
    Ok(HistoryMarketListing {
        asset_id: market.asset_id,
        symbol: market.symbol.clone(),
        market_pubkey: market.market_pubkey.clone(),
        status: market.market_status.clone(),
        quote_symbol: QUOTE_SYMBOL.to_string(),
        tick_size_quote_lots: market.tick_size,
        base_lot_decimals: b,
        quote_lot_decimals: QUOTE_LOT_DECIMALS,
        price_increment: format_scaled(price_coefficient, PRICE_INCREMENT_SCALE),
        size_increment: format_scaled(size_coefficient, SIZE_INCREMENT_SCALE),
        created_at_s: None,
        closed_at_s: None,
        tombstoned_at_s: None,
    })
}

/// Resolve `requests` against a live `/v1/view/exchange` response. A symbol
/// listed more than once must be pinned with `asset_id`.
pub fn resolve_exchange_markets(
    view: &ExchangeView,
    requests: &[MarketRequest],
) -> Result<Vec<MarketDefinition>, String> {
    let mut seen_symbols = HashSet::new();
    let mut names = DistinctNames::new(VENUE);
    let mut out = Vec::with_capacity(requests.len());
    for req in requests {
        let key = req.symbol.trim().to_ascii_uppercase();
        if key.is_empty() {
            return Err("PHOENIX recorded instrument has empty symbol".to_string());
        }
        if !seen_symbols.insert(key.clone()) {
            return Err(format!("duplicate PHOENIX symbol {:?}", req.symbol));
        }
        let candidates: Vec<&ExchangeMarketConfig> = view
            .markets
            .iter()
            .filter(|m| m.symbol.trim().eq_ignore_ascii_case(&key))
            .filter(|m| req.asset_id.is_none_or(|id| m.asset_id == id))
            .collect();
        let market = match candidates.as_slice() {
            [only] => *only,
            [] => {
                return Err(match req.asset_id {
                    Some(id) => format!(
                        "PHOENIX symbol {:?} with asset_id {id} not found in /v1/view/exchange",
                        req.symbol
                    ),
                    None => format!(
                        "PHOENIX symbol {:?} not found in /v1/view/exchange",
                        req.symbol
                    ),
                });
            }
            many => {
                let ids: Vec<String> = many.iter().map(|m| m.asset_id.to_string()).collect();
                return Err(format!(
                    "multiple PHOENIX markets for {:?} in /v1/view/exchange (asset_ids: {}); \
                     specify asset_id explicitly",
                    req.symbol,
                    ids.join(", ")
                ));
            }
        };
        let def = definition_from_history_listing(&listing_from_exchange_market(market)?)?;
        names.insert(&def.instrument, &def.venue_symbol)?;
        out.push(def);
    }
    Ok(out)
}

/// Fetch `GET {rest_url}/v1/view/exchange` and resolve `requests`.
pub async fn resolve_markets_from_rest(
    http: &reqwest::Client,
    rest_url: &str,
    requests: &[MarketRequest],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/v1/view/exchange", rest_url.trim_end_matches('/'));
    let view: ExchangeView = get_json(http, VENUE, &url).await?;
    resolve_exchange_markets(&view, requests)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_index() -> HistoryMarketsIndex {
        HistoryMarketsIndex {
            schema_version: "1.0.0".into(),
            markets: vec![
                HistoryMarketListing {
                    asset_id: 7,
                    symbol: "SNDK".into(),
                    market_pubkey: "OldPubkey".into(),
                    status: "tombstoned".into(),
                    quote_symbol: "USDC".into(),
                    tick_size_quote_lots: 100,
                    base_lot_decimals: 2,
                    quote_lot_decimals: 6,
                    price_increment: "0.01".into(),
                    size_increment: "0.01".into(),
                    created_at_s: Some(1_700_000_000),
                    closed_at_s: Some(1_750_000_000),
                    tombstoned_at_s: Some(1_750_000_100),
                },
                HistoryMarketListing {
                    asset_id: 65543,
                    symbol: "SNDK".into(),
                    market_pubkey: "NewPubkey".into(),
                    status: "active".into(),
                    quote_symbol: "USDC".into(),
                    tick_size_quote_lots: 10_000,
                    base_lot_decimals: -1,
                    quote_lot_decimals: 6,
                    price_increment: "0.001".into(),
                    size_increment: "10".into(),
                    created_at_s: Some(1_760_000_000),
                    closed_at_s: None,
                    tombstoned_at_s: None,
                },
            ],
        }
    }

    #[test]
    fn naming_rule_pins_canonical_instrument_ids() {
        for (base, quote, expected) in [
            ("SOL", "USDC", "PHOENIX.SOLUSDCP"),
            ("BTC", "USDC", "PHOENIX.BTCUSDCP"),
            ("ETH", "USDC", "PHOENIX.ETHUSDCP"),
            ("NVDA", "USDC", "PHOENIX.NVDAUSDCP"),
            ("BRK.B", "USDC", "PHOENIX.BRKBUSDCP"),
            ("EUR-USD", "USDC", "PHOENIX.EURUSDUSDCP"),
        ] {
            assert_eq!(instrument_id_for(base, quote).unwrap(), expected);
            assert!(monte_core::is_perp_symbol(instrument_symbol(expected)));
        }
    }

    #[test]
    fn resolves_historical_relisting_generation_by_window() {
        let index = sample_index();
        let req = [MarketRequest {
            symbol: "sndk".into(),
            asset_id: None,
        }];

        let early = resolve_history_markets(&index, &req, 1_710_000_000, 1_710_086_400).unwrap();
        assert_eq!(early[0].definition.asset_id, 7);
        assert_eq!(early[0].definition.quantity_step, "0.01");

        let late = resolve_history_markets(&index, &req, 1_770_000_000, 1_770_086_400).unwrap();
        assert_eq!(late[0].definition.asset_id, 65543);
        assert_eq!(late[0].definition.quantity_step, "10");
        assert_eq!(
            (late[0].active_start_s, late[0].active_end_s),
            (1_760_000_000, i64::MAX)
        );

        let err = resolve_history_markets(&index, &req, 1_740_000_000, 1_770_000_000).unwrap_err();
        assert!(err.contains("7, 65543"), "unexpected error: {err}");

        // Pinning picks the listing, not a longer life for it.
        let pinned_req = [request("SNDK", Some(7))];
        let pinned =
            resolve_history_markets(&index, &pinned_req, 1_740_000_000, 1_770_000_000).unwrap();
        assert_eq!(pinned[0].definition.asset_id, 7);
        assert_eq!(
            (pinned[0].active_start_s, pinned[0].active_end_s),
            (1_700_000_000, 1_750_000_001)
        );
        let err =
            resolve_history_markets(&index, &pinned_req, 1_760_000_000, 1_770_000_000).unwrap_err();
        assert!(err.contains("asset_id=7) was not active"), "{err}");
    }

    /// Trimmed from a `GET /v1/view/exchange` response
    /// (`phoenix_api_types::ExchangeView`), unused fields included.
    const EXCHANGE_VIEW_JSON: &str = r#"{
        "keys": {"currentAuthority": "Auth1111", "globalConfig": "Cfg1111"},
        "markets": [
            {
                "symbol": "SOL",
                "displayName": "Solana",
                "assetId": 0,
                "marketStatus": "active",
                "marketPubkey": "SoLMarket1111",
                "splinePubkey": "SoLSpline1111",
                "tickSize": 10,
                "baseLotsDecimals": 0,
                "takerFee": 0.0005,
                "makerFee": 0.0,
                "leverageTiers": [{"maxLeverage": 20.0, "maxSizeBaseLots": "1000000"}],
                "riskFactors": {"maintenance": [5.0], "backstop": [2.5], "highRisk": [1.0], "upnl": 0.5},
                "fundingIntervalSeconds": 3600,
                "fundingPeriodSeconds": 86400,
                "maxFundingRatePerInterval": 100,
                "maxFundingRatePerIntervalPercentage": 0.01,
                "openInterestCapBaseLots": "18446744073709551615",
                "maxLiquidationSizeBaseLots": "1000000",
                "isolatedOnly": false
            },
            {
                "symbol": "SNDK",
                "assetId": 65543,
                "marketStatus": "postOnly",
                "marketPubkey": "NewPubkey",
                "splinePubkey": "NewSpline",
                "tickSize": 10000,
                "baseLotsDecimals": -1,
                "takerFee": 0.0005,
                "makerFee": 0.0,
                "leverageTiers": [],
                "riskFactors": {},
                "fundingIntervalSeconds": 3600,
                "fundingPeriodSeconds": 86400,
                "maxFundingRatePerInterval": 100,
                "openInterestCapBaseLots": "100000",
                "maxLiquidationSizeBaseLots": "1000",
                "isolatedOnly": true
            },
            {
                "symbol": "BTC",
                "assetId": 1,
                "marketStatus": "active",
                "marketPubkey": "BtcMarket1111",
                "splinePubkey": "BtcSpline1111",
                "tickSize": 5,
                "baseLotsDecimals": 5,
                "takerFee": 0.0005,
                "makerFee": 0.0,
                "leverageTiers": [],
                "riskFactors": {},
                "fundingIntervalSeconds": 3600,
                "fundingPeriodSeconds": 86400,
                "maxFundingRatePerInterval": 100,
                "openInterestCapBaseLots": "1",
                "maxLiquidationSizeBaseLots": "1",
                "isolatedOnly": false
            }
        ]
    }"#;

    fn request(symbol: &str, asset_id: Option<u32>) -> MarketRequest {
        MarketRequest {
            symbol: symbol.into(),
            asset_id,
        }
    }

    #[test]
    fn exchange_view_resolves_the_history_catalog_definition() {
        let view: ExchangeView = serde_json::from_str(EXCHANGE_VIEW_JSON).unwrap();
        let defs = resolve_exchange_markets(
            &view,
            &[
                request("sol", None),
                request("SNDK", None),
                request("BTC", None),
            ],
        )
        .unwrap();

        assert_eq!(defs[0].instrument, "PHOENIX.SOLUSDCP");
        assert_eq!(defs[0].market_pubkey, "SoLMarket1111");
        assert_eq!(
            (defs[0].price_tick.as_str(), defs[0].quantity_step.as_str()),
            ("0.00001", "1")
        );
        assert_eq!(
            (defs[2].price_tick.as_str(), defs[2].quantity_step.as_str()),
            ("0.5", "0.00001")
        );

        // A live recording and a backfill of the same listing carry one header.
        let history = &sample_index().markets[1];
        assert_eq!(defs[1], definition_from_history_listing(history).unwrap());
    }

    #[test]
    fn exchange_view_refuses_unknown_or_mismatched_markets() {
        let view: ExchangeView = serde_json::from_str(EXCHANGE_VIEW_JSON).unwrap();
        let missing = resolve_exchange_markets(&view, &[request("ETH", None)]).unwrap_err();
        assert!(missing.contains("not found"), "{missing}");
        let pinned = resolve_exchange_markets(&view, &[request("SNDK", Some(7))]).unwrap_err();
        assert!(pinned.contains("asset_id 7"), "{pinned}");
        let dup = resolve_exchange_markets(&view, &[request("SOL", None), request("sol", None)])
            .unwrap_err();
        assert!(dup.contains("duplicate"), "{dup}");
    }
}
