//! OKX market definitions: what a spot pair or perpetual swap is, looked up
//! from the venue's public instruments API, and the instrument ID every
//! installation gives it.
//!
//! A host names the markets it wants by OKX instrument ID: `{"inst_id":
//! "BTC-USDT"}` for spot, `{"inst_id": "BTC-USDT-SWAP"}` for the perpetual.
//! The kind comes from the ID: a `-SWAP` suffix is a perpetual swap,
//! anything else spot, which the venue's listing must confirm.
//!
//! The naming rule: base and quote, and `P` for a perpetual. A swap's base is
//! the currency its contract is valued in and its quote the one it settles in,
//! so `XAU-USDT-SWAP` is `OKX.XAUUSDTP` and `XAUT-USDT` is `OKX.XAUTUSDT`. The
//! instrument ID must spell the same base and quote. The rule has no
//! exceptions; a test pins every market already recorded.
//!
//! A swap's sizes are in contracts, each worth [`MarketDefinition::
//! contract_value`] of the base, so its quantity multiplier is that value.
//! Spot sizes are in the base.

mod live;
mod orders;
pub(crate) mod signing;
mod units;
#[cfg(test)]
mod order_entry_tests;

pub use live::{OkxLiveConfig, OkxStartupInfo, connect_okx_live_venue, fetch_okx_account_uid};
pub use signing::{OkxCredentials, api_key_fingerprint, ws_timestamp_now};

use crate::market_rest::{get_json, validate_symbol};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "OKX";
pub const DEFAULT_REST_URL: &str = "https://www.okx.com";
pub const DEFAULT_WS_PRIVATE_URL: &str = "wss://ws.okx.com/ws/v5/private";
pub const DEMO_WS_PRIVATE_URL: &str = "wss://wspap.okx.com/ws/v5/private";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 2;
const SWAP_SUFFIX: &str = "-SWAP";

/// An OKX deployment: mainnet is production; testnet is OKX Demo Trading
/// (`wss://wspap.okx.com/ws/v5/private` + `x-simulated-trading: 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OkxNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl OkxNetwork {
    pub fn rest_url(self) -> &'static str {
        DEFAULT_REST_URL
    }

    pub fn websocket_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_WS_PRIVATE_URL,
            Self::Testnet => DEMO_WS_PRIVATE_URL,
        }
    }

    pub fn is_simulated(self) -> bool {
        matches!(self, Self::Testnet)
    }
}

/// Extract a currency's `cashBal` (falling back to `eq`) from an OKX
/// `/api/v5/account/balance` JSON response.
pub(crate) fn extract_ccy_balance<'a>(balance_resp: &'a serde_json::Value, ccy: &str) -> Option<&'a str> {
    balance_resp["data"]
        .as_array()?
        .first()?["details"]
        .as_array()?
        .iter()
        .find(|d| d["ccy"].as_str() == Some(ccy))
        .and_then(|d| {
            d["cashBal"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| d["eq"].as_str().filter(|s| !s.is_empty()))
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Spot,
    Perp,
}

impl MarketKind {
    /// The kind an OKX instrument ID names.
    pub fn of(inst_id: &str) -> Self {
        if inst_id.ends_with(SWAP_SUFFIX) {
            Self::Perp
        } else {
            Self::Spot
        }
    }

    /// The instruments API's `instType`.
    pub fn inst_type(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Perp => "SWAP",
        }
    }
}

/// Whether the OKX instrument `symbol` (the part of the instrument ID after
/// the dot) sizes in contracts: a swap's does, and the naming rule ends a
/// swap's symbol, and only a swap's, with `P`.
pub fn sizes_in_contracts(symbol: &str) -> bool {
    monte_core::is_perp_symbol(symbol)
}

/// A market as a host lists it: one entry of the OKX recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    /// As OKX spells it: `BTC-USDT-SWAP`.
    pub inst_id: String,
}

/// Everything needed to read one OKX market's recording, as the instruments
/// API described it when the market was resolved. Recorders write it into
/// each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `OKX.<symbol>`.
    pub instrument: String,
    pub inst_id: String,
    pub kind: MarketKind,
    /// Spot `baseCcy`, or a swap's `ctValCcy`.
    pub base: String,
    /// Spot `quoteCcy`, or a swap's `settleCcy`.
    pub quote: String,
    /// `tickSz`, as OKX writes it.
    pub tick_size: String,
    /// `lotSz`: in the base on spot, in contracts on a swap.
    pub lot_size: String,
    /// `minSz`: minimum order size, in the base on spot, in contracts on a
    /// swap. Absent in schema 1 segments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_size: Option<String>,
    /// A swap's `ctVal`: base units per contract. `None` on spot.
    pub contract_value: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// What one unit of a recorded size is in the base: the contract value
    /// for a swap, 1 for spot.
    pub fn quantity_multiplier(&self) -> Result<f64, String> {
        let Some(value) = &self.contract_value else {
            return Ok(1.0);
        };
        value
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite() && *value > 0.0)
            .ok_or_else(|| format!("OKX {} has contract value {value:?}", self.inst_id))
    }
}

/// A `/api/v5/public/instruments` response.
#[derive(Clone, Debug, Deserialize)]
pub struct Instruments {
    pub code: String,
    #[serde(default)]
    pub msg: String,
    #[serde(default)]
    pub data: Vec<Instrument>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Instrument {
    pub inst_type: String,
    pub inst_id: String,
    /// Names the instrument on WebSocket order requests, where OKX ignores
    /// `instId`. Null until OKX generates it.
    #[serde(default)]
    pub inst_id_code: Option<u64>,
    #[serde(default)]
    pub base_ccy: String,
    #[serde(default)]
    pub quote_ccy: String,
    #[serde(default)]
    pub ct_type: String,
    #[serde(default)]
    pub ct_val: String,
    #[serde(default)]
    pub ct_mult: String,
    #[serde(default)]
    pub ct_val_ccy: String,
    #[serde(default)]
    pub settle_ccy: String,
    pub tick_sz: String,
    pub lot_sz: String,
    #[serde(default)]
    pub min_sz: String,
    #[serde(default)]
    pub lever: String,
}

/// The definitions of `markets`, in order, from the instruments listings by
/// kind. Refuses a market the venue does not list, an inverse swap, an ID
/// that does not spell its base and quote, and two markets given one name.
pub fn resolve(
    markets: &[MarketId],
    listed: &BTreeMap<MarketKind, Vec<Instrument>>,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("OKX instruments");
    markets
        .iter()
        .map(|market| {
            let definition = resolve_one(&market.inst_id, listed)?;
            names.insert(&definition.instrument, &market.inst_id)?;
            Ok(definition)
        })
        .collect()
}

fn resolve_one(
    inst_id: &str,
    listed: &BTreeMap<MarketKind, Vec<Instrument>>,
) -> Result<MarketDefinition, String> {
    let kind = MarketKind::of(inst_id);
    let row = listed
        .get(&kind)
        .into_iter()
        .flatten()
        .find(|row| row.inst_id == inst_id && row.inst_type == kind.inst_type())
        .ok_or_else(|| format!("OKX lists no {} instrument {inst_id}", kind.inst_type()))?;
    let (base, quote, contract_value) = match kind {
        MarketKind::Spot => (&row.base_ccy, &row.quote_ccy, None),
        MarketKind::Perp => {
            if row.ct_type != "linear" {
                return Err(format!(
                    "OKX {inst_id} is a {:?} swap; only linear swaps are recorded",
                    row.ct_type
                ));
            }
            // Notional is size times `ctVal` times price; a `ctMult` other
            // than 1 would need review first.
            if row.ct_mult != "1" {
                return Err(format!(
                    "OKX {inst_id} has contract multiplier {:?}",
                    row.ct_mult
                ));
            }
            (&row.ct_val_ccy, &row.settle_ccy, Some(row.ct_val.clone()))
        }
    };
    validate_symbol("OKX base", base)?;
    validate_symbol("OKX quote", quote)?;
    let pair = format!("{base}-{quote}");
    let expected = match kind {
        MarketKind::Spot => pair.clone(),
        MarketKind::Perp => format!("{pair}{SWAP_SUFFIX}"),
    };
    if inst_id != expected {
        return Err(format!(
            "OKX {inst_id} trades {pair}, which its ID does not spell"
        ));
    }
    let mut symbol = format!("{base}{quote}");
    if kind == MarketKind::Perp {
        symbol.push('P');
    }
    validate_symbol("OKX symbol", &symbol)?;
    // The name alone tells a swap, whose sizes are contracts, from spot.
    if sizes_in_contracts(&symbol) != (kind == MarketKind::Perp) {
        return Err(format!(
            "OKX {inst_id} would be named {symbol:?}, which reads as the other kind of market"
        ));
    }
    let min_size = (!row.min_sz.trim().is_empty()).then(|| row.min_sz.clone());
    let definition = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        inst_id: inst_id.to_owned(),
        kind,
        base: base.clone(),
        quote: quote.clone(),
        tick_size: row.tick_sz.clone(),
        lot_size: row.lot_sz.clone(),
        min_size,
        contract_value,
    };
    definition.quantity_multiplier()?;
    Ok(definition)
}

/// Look `markets` up on the instruments API under `rest_url`, one listing per
/// kind they name, and resolve them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let mut listed = BTreeMap::new();
    for market in markets {
        let kind = MarketKind::of(&market.inst_id);
        if listed.contains_key(&kind) {
            continue;
        }
        let url = format!(
            "{}/api/v5/public/instruments?instType={}",
            rest_url.trim_end_matches('/'),
            kind.inst_type()
        );
        let response: Instruments = get_json(http, "OKX", &url).await?;
        if response.code != "0" {
            return Err(format!(
                "OKX refused {url}: {} {}",
                response.code, response.msg
            ));
        }
        listed.insert(kind, response.data);
    }
    resolve(markets, &listed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// Trimmed from the live SWAP and SPOT listings (2026-11-20): every
    /// market recorded before definitions, an inverse swap, and nothing else.
    fn listed() -> BTreeMap<MarketKind, Vec<Instrument>> {
        let swap = |inst_id: &str,
                    ct_type: &str,
                    ct_val: &str,
                    ccy: &str,
                    settle: &str,
                    tick: &str,
                    lot: &str| {
            json!({
                "instType": "SWAP", "instId": inst_id, "baseCcy": "", "quoteCcy": "",
                "ctType": ct_type, "ctVal": ct_val, "ctMult": "1", "ctValCcy": ccy,
                "settleCcy": settle, "tickSz": tick, "lotSz": lot, "minSz": lot,
                "state": "live", "uly": inst_id.trim_end_matches("-SWAP")
            })
        };
        let spot = |inst_id: &str, base: &str, tick: &str, lot: &str| {
            json!({
                "instType": "SPOT", "instId": inst_id, "baseCcy": base, "quoteCcy": "USDT",
                "ctType": "", "ctVal": "", "ctMult": "", "ctValCcy": "", "settleCcy": "",
                "tickSz": tick, "lotSz": lot, "state": "live", "uly": ""
            })
        };
        let swaps = json!({"code": "0", "msg": "", "data": [
            swap("BTC-USD-SWAP", "inverse", "100", "USD", "BTC", "0.1", "0.1"),
            swap("BTC-USDT-SWAP", "linear", "0.01", "BTC", "USDT", "0.1", "0.01"),
            swap("ETH-USDT-SWAP", "linear", "0.1", "ETH", "USDT", "0.01", "0.01"),
            swap("SOL-USDT-SWAP", "linear", "1", "SOL", "USDT", "0.01", "0.01"),
            swap("HYPE-USDT-SWAP", "linear", "0.1", "HYPE", "USDT", "0.001", "1"),
            swap("MON-USDT-SWAP", "linear", "10", "MON", "USDT", "0.00001", "1"),
            swap("XAU-USDT-SWAP", "linear", "0.001", "XAU", "USDT", "0.1", "1")
        ]});
        let spots = json!({"code": "0", "msg": "", "data": [
            spot("BTC-USDT", "BTC", "0.1", "0.00000001"),
            spot("ETH-USDT", "ETH", "0.01", "0.000001"),
            spot("SOL-USDT", "SOL", "0.01", "0.000001"),
            spot("HYPE-USDT", "HYPE", "0.001", "0.0001"),
            spot("MON-USDT", "MON", "0.00001", "0.1"),
            spot("XAUT-USDT", "XAUT", "0.1", "0.000001")
        ]});
        [(MarketKind::Perp, swaps), (MarketKind::Spot, spots)]
            .into_iter()
            .map(|(kind, response)| {
                let response: Instruments = serde_json::from_value(response).unwrap();
                (kind, response.data)
            })
            .collect()
    }

    fn markets(inst_ids: &[&str]) -> Vec<MarketId> {
        inst_ids
            .iter()
            .map(|inst_id| MarketId {
                inst_id: (*inst_id).to_owned(),
            })
            .collect()
    }

    /// Each market recorded before definitions were resolved, and the name
    /// its segments carry.
    const RECORDED: &[(&str, &str)] = &[
        ("MON-USDT", "OKX.MONUSDT"),
        ("BTC-USDT", "OKX.BTCUSDT"),
        ("ETH-USDT", "OKX.ETHUSDT"),
        ("HYPE-USDT", "OKX.HYPEUSDT"),
        ("SOL-USDT", "OKX.SOLUSDT"),
        ("XAUT-USDT", "OKX.XAUTUSDT"),
        ("MON-USDT-SWAP", "OKX.MONUSDTP"),
        ("BTC-USDT-SWAP", "OKX.BTCUSDTP"),
        ("ETH-USDT-SWAP", "OKX.ETHUSDTP"),
        ("HYPE-USDT-SWAP", "OKX.HYPEUSDTP"),
        ("SOL-USDT-SWAP", "OKX.SOLUSDTP"),
        ("XAU-USDT-SWAP", "OKX.XAUUSDTP"),
    ];

    fn recorded_markets() -> Vec<MarketId> {
        markets(
            &RECORDED
                .iter()
                .map(|(inst_id, _)| *inst_id)
                .collect::<Vec<_>>(),
        )
    }

    /// The quantity multiplier `instrument-metadata.json` gives `instrument`:
    /// its entry, which every swap has, or none for spot, which sizes in the
    /// base.
    fn metadata_multiplier(metadata: &Value, definition: &MarketDefinition) -> Option<f64> {
        let entry = metadata["instruments"][&definition.instrument]["quantity_multiplier"].as_f64();
        assert_eq!(
            entry.is_some(),
            definition.kind == MarketKind::Perp,
            "{}: an entry for every swap and no spot",
            definition.instrument
        );
        entry
    }

    /// Every market recorded before definitions were resolved keeps its name,
    /// and a swap's contract value is the quantity multiplier
    /// `instrument-metadata.json` gives it.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names_and_sizes() {
        let metadata: Value = serde_json::from_str(include_str!(
            "../../../market_data/config/instrument-metadata.json"
        ))
        .unwrap();
        let definitions = resolve(&recorded_markets(), &listed()).unwrap();
        assert_eq!(definitions.len(), RECORDED.len());
        for ((_, instrument), definition) in RECORDED.iter().zip(&definitions) {
            assert_eq!(definition.instrument, *instrument);
            let multiplier = metadata_multiplier(&metadata, definition).unwrap_or(1.0);
            assert_eq!(
                definition.quantity_multiplier().unwrap(),
                multiplier,
                "{}",
                definition.instrument
            );
        }
        assert_eq!(definitions[11].instrument, "OKX.XAUUSDTP");
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let definitions = resolve(&markets(&["MON-USDT-SWAP", "XAUT-USDT"]), &listed()).unwrap();
        assert_eq!(
            definitions[0],
            MarketDefinition {
                schema_version: 2,
                instrument: "OKX.MONUSDTP".to_owned(),
                inst_id: "MON-USDT-SWAP".to_owned(),
                kind: MarketKind::Perp,
                base: "MON".to_owned(),
                quote: "USDT".to_owned(),
                tick_size: "0.00001".to_owned(),
                lot_size: "1".to_owned(),
                min_size: Some("1".to_owned()),
                contract_value: Some("10".to_owned()),
            }
        );
        assert_eq!(definitions[0].quantity_multiplier().unwrap(), 10.0);
        assert_eq!(definitions[1].kind, MarketKind::Spot);
        assert_eq!(definitions[1].contract_value, None);
        assert_eq!(definitions[1].quantity_multiplier().unwrap(), 1.0);
        assert_eq!(definitions[1].instrument_symbol(), "XAUTUSDT");
    }

    #[test]
    fn validates_both_assets_before_comparing_the_pair() {
        for (id, base, quote) in [
            ("-USDT", "", "USDT"),
            ("BTC-", "BTC", ""),
            ("BTC-USDT", "<BTC>", "USDT"),
        ] {
            let mut rows = listed();
            let spot = &mut rows.get_mut(&MarketKind::Spot).unwrap()[0];
            spot.inst_id = id.into();
            spot.base_ccy = base.into();
            spot.quote_ccy = quote.into();
            let error = resolve(&markets(&[id]), &rows).unwrap_err();
            assert!(error.contains("not uppercase"), "{error}");
            assert!(!error.contains("<BTC>"));
        }
    }

    #[test]
    fn an_unlisted_or_unsupported_market_is_refused() {
        for (inst_id, error) in [
            ("NOPE-USDT", "lists no SPOT instrument NOPE-USDT"),
            ("NOPE-USDT-SWAP", "lists no SWAP instrument NOPE-USDT-SWAP"),
            // Listed as a swap, not spot.
            ("XAU-USDT", "lists no SPOT instrument XAU-USDT"),
            ("btc-usdt", "lists no SPOT instrument"),
            ("BTC-USD-SWAP", "only linear swaps"),
        ] {
            let message = resolve(&markets(&[inst_id]), &listed()).unwrap_err();
            assert!(message.contains(error), "{inst_id}: {message}");
        }
        let mut listed = listed();
        let swaps = listed.get_mut(&MarketKind::Perp).unwrap();
        swaps[1].ct_val_ccy = "XBT".to_owned();
        let error = resolve(&markets(&["BTC-USDT-SWAP"]), &listed).unwrap_err();
        assert!(error.contains("does not spell"), "{error}");
        // A spot pair whose name would end in `P` would read as a swap, and
        // be scaled as contracts.
        let mut listed = self::listed();
        let spot = &mut listed.get_mut(&MarketKind::Spot).unwrap()[0];
        spot.inst_id = "BTC-USDP".to_owned();
        spot.quote_ccy = "USDP".to_owned();
        let error = resolve(&markets(&["BTC-USDP"]), &listed).unwrap_err();
        assert!(error.contains("reads as the other kind"), "{error}");
        assert!(sizes_in_contracts("BTCUSDTP") && !sizes_in_contracts("BTCUSDT"));
    }

    #[test]
    fn an_entry_is_an_instrument_id() {
        let entry: MarketId = serde_json::from_value(json!({"inst_id": "BTC-USDT"})).unwrap();
        assert_eq!(entry.inst_id, "BTC-USDT");
        for refused in [
            json!({"instId": "BTC-USDT"}),
            json!({"inst_id": "BTC-USDT", "category": "spot"}),
        ] {
            assert!(
                serde_json::from_value::<MarketId>(refused.clone()).is_err(),
                "{refused}"
            );
        }
    }

    /// The live venue still names every recorded market as before, with
    /// the contract values `instrument-metadata.json` holds. Run with
    /// `cargo test -p monte-venues -- --ignored okx::tests::live_api`.
    #[tokio::test]
    #[ignore = "calls the live OKX API"]
    async fn live_api_names_recorded_markets_as_before() {
        let metadata: Value = serde_json::from_str(include_str!(
            "../../../market_data/config/instrument-metadata.json"
        ))
        .unwrap();
        let definitions = fetch_definitions(
            &reqwest::Client::new(),
            DEFAULT_REST_URL,
            &recorded_markets(),
        )
        .await
        .unwrap();
        for ((_, instrument), definition) in RECORDED.iter().zip(&definitions) {
            assert_eq!(definition.instrument, *instrument);
            assert_eq!(
                definition.quantity_multiplier().unwrap(),
                metadata_multiplier(&metadata, definition).unwrap_or(1.0),
                "{}",
                definition.instrument
            );
        }
    }
}
