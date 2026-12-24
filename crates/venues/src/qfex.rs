//! QFEX market definitions: what a perpetual contract is, looked up from the
//! venue's public `GET /refdata` REST API, and the instrument ID every
//! installation gives it.
//!
//! A host names the markets it wants by QFEX's native symbol, e.g. `AAPL-USD`,
//! `NVDA-USD`, `US100-USD`, `GOLD-USD`, `BRK.B-USD`, or `SKHYNIX-KRW`.
//! The naming rule, keeping only ASCII letters and digits, uppercased:
//!
//! - every QFEX contract is a perpetual future, named `<BASE><QUOTE>P`:
//!   `AAPL-USD` is `QFEX.AAPLUSDP`, `US100-USD` is `QFEX.US100USDP`,
//!   `BRK.B-USD` is `QFEX.BRKBUSDP`, `SKHYNIX-KRW` is `QFEX.SKHYNIXKRWP`.
//!
//! Every market's resolved [`MarketDefinition`] is written into each recorded
//! segment's header so replay and simulation share the exact price tick,
//! quantity step, and quantity limits.

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod reconcile;
mod recovery;
pub(crate) mod rest;
pub mod signing;
mod wire;

pub use live::{QfexLiveConfig, QfexStartupInfo, connect_qfex_live_venue};
pub use rest::{QfexBalanceParams, fetch_definition_blocking, fetch_position_blocking};
pub use signing::QfexCredentials;

use crate::market_rest::{
    DistinctNames, get_json, instrument_symbol, normalize_optional_positive,
    parse_positive_decimal, symbol_part,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// The instrument ID prefix.
pub const VENUE: &str = "QFEX";
/// The production REST API origin (`https://api.qfex.com`).
pub const DEFAULT_REST_URL: &str = "https://api.qfex.com";
/// The production public Market Data WebSocket URL (`wss://mds.qfex.com`).
pub const DEFAULT_MDS_WS_URL: &str = "wss://mds.qfex.com";
/// The production authenticated Trade WebSocket URL (`wss://trade.qfex.com`).
pub const DEFAULT_TRADE_WS_URL: &str = "wss://trade.qfex.com";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one QFEX market's recording and enforce its
/// order size rules, as `GET /refdata` described it when resolved. Recorders
/// write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `QFEX.<symbol>`, e.g. `QFEX.AAPLUSDP`.
    pub instrument: String,
    /// The market's native symbol as QFEX spells it: `AAPL-USD`, `BRK.B-USD`.
    pub venue_symbol: String,
    /// QFEX's CLOB pair identifier string (e.g. `"21"` for `AAPL-USD`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clob_pair_id: Option<String>,
    pub base: String,
    pub quote: String,
    /// Margin / settlement asset reported by `/refdata` (typically `"USDC"` or `"USD"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margin_asset: Option<String>,
    /// Product category reported by `/refdata` (e.g. `"EQUITY"`, `"INDEX"`, `"COMMODITY"`, `"FX"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub product_category: Option<String>,
    /// Minimum price increment, as a decimal string (e.g. `"0.01"`).
    pub price_tick: String,
    /// Minimum quantity increment in base units, as a decimal string (e.g. `"0.001"`).
    pub quantity_step: String,
    /// Minimum base quantity an order may be, as a decimal string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_quantity: Option<String>,
    /// Maximum base quantity an order may be, as a decimal string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_quantity: Option<String>,
    /// Default maximum leverage allowed for the contract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_leverage: Option<u32>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `AAPLUSDP`.
    pub fn symbol(&self) -> &str {
        instrument_symbol(&self.instrument)
    }

    /// The market's directory under `qfex/events/`: the canonical symbol,
    /// e.g. `AAPLUSDP`.
    pub fn market_dir(&self) -> String {
        self.symbol().to_owned()
    }
}

/// The `GET /refdata` response envelope.
#[derive(Clone, Debug, Deserialize)]
pub struct RefdataResponse {
    #[serde(default)]
    pub data: Vec<RefdataEntry>,
}

/// One symbol entry from `GET /refdata`.
#[derive(Clone, Debug, Deserialize)]
pub struct RefdataEntry {
    pub symbol: String,
    #[serde(default, rename = "clobPairId")]
    pub clob_pair_id: Option<String>,
    pub base_asset: String,
    pub quote_asset: String,
    #[serde(default)]
    pub margin_asset: Option<String>,
    #[serde(default)]
    pub product_category: Option<String>,
    pub tick_size: String,
    pub lot_size: String,
    #[serde(default)]
    pub min_quantity: Option<String>,
    #[serde(default)]
    pub max_quantity: Option<String>,
    #[serde(default)]
    pub default_max_leverage: Option<u32>,
    #[serde(default)]
    pub status: Option<String>,
}

/// Canonical instrument ID for a QFEX perpetual: `QFEX.<BASE><QUOTE>P`.
pub fn instrument_id_for(base_asset: &str, quote_asset: &str) -> Result<String, String> {
    let base = symbol_part(VENUE, base_asset)?;
    let quote = symbol_part(VENUE, quote_asset)?;
    Ok(format!("{VENUE}.{base}{quote}P"))
}

/// Build a [`MarketDefinition`] from one `/refdata` entry.
pub fn definition_from_refdata(entry: &RefdataEntry) -> Result<MarketDefinition, String> {
    let venue_symbol = entry.symbol.trim();
    if venue_symbol.is_empty() {
        return Err("QFEX refdata entry has empty symbol".to_string());
    }
    let instrument = instrument_id_for(&entry.base_asset, &entry.quote_asset)?;
    let price_tick = entry.tick_size.trim().to_string();
    if parse_positive_decimal(&price_tick).is_none() {
        return Err(format!(
            "QFEX market {venue_symbol} has non-positive tick_size {:?}",
            entry.tick_size
        ));
    }
    let quantity_step = entry.lot_size.trim().to_string();
    if parse_positive_decimal(&quantity_step).is_none() {
        return Err(format!(
            "QFEX market {venue_symbol} has non-positive lot_size {:?}",
            entry.lot_size
        ));
    }
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        venue_symbol: venue_symbol.to_string(),
        clob_pair_id: entry
            .clob_pair_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        base: entry.base_asset.trim().to_string(),
        quote: entry.quote_asset.trim().to_string(),
        margin_asset: entry
            .margin_asset
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        product_category: entry
            .product_category
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        price_tick,
        quantity_step,
        min_quantity: normalize_optional_positive(entry.min_quantity.as_deref()),
        max_quantity: normalize_optional_positive(entry.max_quantity.as_deref()),
        default_max_leverage: entry.default_max_leverage,
    })
}

/// Fetch all market entries from `GET {rest_url}/refdata`.
pub async fn fetch_refdata(
    http: &reqwest::Client,
    rest_url: &str,
) -> Result<Vec<RefdataEntry>, String> {
    let url = format!("{}/refdata", rest_url.trim_end_matches('/'));
    let response: RefdataResponse = get_json(http, VENUE, &url).await?;
    Ok(response.data)
}

/// Resolve the requested QFEX native symbols (e.g. `["AAPL-USD", "NVDA-USD"]`)
/// against `entries` from `/refdata`.
pub fn resolve_markets_from_refdata(
    requested: &[String],
    entries: &[RefdataEntry],
) -> Result<Vec<MarketDefinition>, String> {
    if requested.is_empty() {
        return Err("no QFEX markets configured".to_string());
    }
    let by_symbol: HashMap<&str, &RefdataEntry> = entries
        .iter()
        .map(|entry| (entry.symbol.trim(), entry))
        .collect();
    let mut seen_native = HashSet::new();
    let mut distinct = DistinctNames::new(VENUE);
    let mut out = Vec::with_capacity(requested.len());
    for raw in requested {
        let symbol = raw.trim();
        if symbol.is_empty() {
            return Err("QFEX recorded instruments contains an empty symbol".to_string());
        }
        if !seen_native.insert(symbol.to_string()) {
            return Err(format!("duplicate QFEX market {symbol}"));
        }
        let entry = by_symbol
            .get(symbol)
            .copied()
            .ok_or_else(|| format!("QFEX market {symbol} not found in /refdata"))?;
        let def = definition_from_refdata(entry)?;
        distinct.insert(&def.instrument, &def.venue_symbol)?;
        out.push(def);
    }
    Ok(out)
}

/// Fetch `/refdata` from `rest_url` and resolve `requested` native symbols.
pub async fn resolve_markets(
    http: &reqwest::Client,
    rest_url: &str,
    requested: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let entries = fetch_refdata(http, rest_url).await?;
    resolve_markets_from_refdata(requested, &entries)
}

/// Fetch `/refdata` and resolve a single QFEX native symbol.
pub async fn resolve_market(
    http: &reqwest::Client,
    rest_url: &str,
    venue_symbol: &str,
) -> Result<MarketDefinition, String> {
    let mut defs = resolve_markets(http, rest_url, &[venue_symbol.to_string()]).await?;
    Ok(defs.remove(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_entry(symbol: &str, base: &str, quote: &str, tick: &str, lot: &str) -> RefdataEntry {
        RefdataEntry {
            symbol: symbol.to_string(),
            clob_pair_id: Some("21".to_string()),
            base_asset: base.to_string(),
            quote_asset: quote.to_string(),
            margin_asset: Some("USDC".to_string()),
            product_category: Some("EQUITY".to_string()),
            tick_size: tick.to_string(),
            lot_size: lot.to_string(),
            min_quantity: Some("0.01".to_string()),
            max_quantity: Some("10000000".to_string()),
            default_max_leverage: Some(20),
            status: Some("ACTIVE".to_string()),
        }
    }

    #[test]
    fn pins_canonical_names() {
        for (base, quote, expected) in [
            ("AAPL", "USD", "QFEX.AAPLUSDP"),
            ("NVDA", "USD", "QFEX.NVDAUSDP"),
            ("US100", "USD", "QFEX.US100USDP"),
            ("GOLD", "USD", "QFEX.GOLDUSDP"),
            ("CL", "USD", "QFEX.CLUSDP"),
            ("BRK.B", "USD", "QFEX.BRKBUSDP"),
            ("SKHYNIX", "KRW", "QFEX.SKHYNIXKRWP"),
            ("USD", "JPY", "QFEX.USDJPYP"),
        ] {
            assert_eq!(instrument_id_for(base, quote).unwrap(), expected);
        }
    }

    #[test]
    fn resolves_and_validates_markets() {
        let entries = vec![
            sample_entry("AAPL-USD", "AAPL", "USD", "0.01", "0.001"),
            sample_entry("BRK.B-USD", "BRK.B", "USD", "0.01", "0.001"),
        ];
        let defs = resolve_markets_from_refdata(
            &["AAPL-USD".to_string(), "BRK.B-USD".to_string()],
            &entries,
        )
        .unwrap();
        assert_eq!(defs.len(), 2);
        assert_eq!(defs[0].instrument, "QFEX.AAPLUSDP");
        assert_eq!(defs[0].market_dir(), "AAPLUSDP");
        assert_eq!(defs[0].price_tick, "0.01");
        assert_eq!(defs[0].quantity_step, "0.001");
        assert_eq!(defs[0].min_quantity.as_deref(), Some("0.01"));
        assert_eq!(defs[1].instrument, "QFEX.BRKBUSDP");

        // Unknown symbol fails
        assert!(resolve_markets_from_refdata(&["NOPE-USD".to_string()], &entries).is_err());
        // Duplicate symbol fails
        assert!(
            resolve_markets_from_refdata(
                &["AAPL-USD".to_string(), "AAPL-USD".to_string()],
                &entries
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_non_positive_tick_or_lot() {
        let bad_tick = sample_entry("AAPL-USD", "AAPL", "USD", "0", "0.001");
        assert!(definition_from_refdata(&bad_tick).is_err());
        let bad_lot = sample_entry("AAPL-USD", "AAPL", "USD", "0.01", "-1");
        assert!(definition_from_refdata(&bad_lot).is_err());
    }
}
