//! Kraken market definitions: what a spot pair is, looked up from the venue's
//! public `AssetPairs` API, and the instrument ID every installation gives it.
//!
//! A host names the markets it wants by Kraken's websocket v2 pair, `BTC/USD`.
//! The naming rule: the pair's base then its quote, as the v2 pair spells
//! them, uppercased, keeping only ASCII letters and digits: `BTC/USD` is
//! `BTCUSD`. Kraken's REST API still spells Bitcoin `XBT` in `altname` and
//! `wsname`; the rule never reads those, so the name follows the websocket
//! the recorder subscribes with. Every market already recorded is named by
//! it, which a test pins.
//!
//! `AssetPairs?pair=BTC/USD` accepts the v2 spelling and keys its answer by
//! it, so each pair is looked up on its own. Its `pair_decimals` and
//! `lot_decimals` are the websocket v2 `price_precision` and
//! `qty_precision`, the precisions Kraken computes its book checksum at.

pub(crate) mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod rest;
mod signing;
mod units;

pub use crate::signing::api_key_fingerprint;
pub use live::{KrakenLiveConfig, connect_kraken_live_venue};
pub use rest::{account_fingerprint, read_balances_blocking};
pub use signing::KrakenCredentials;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "KRAKEN";
/// The production REST API.
pub const DEFAULT_REST_URL: &str = "https://api.kraken.com";
/// The production authenticated WebSocket v2 endpoint for spot order entry.
pub const DEFAULT_WS_AUTH_URL: &str = "wss://ws-auth.kraken.com/v2";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 2;

/// Everything needed to record and read one Kraken pair, as `AssetPairs`
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `KRAKEN.<symbol>`.
    pub instrument: String,
    /// The websocket v2 pair, `BTC/USD`.
    pub pair: String,
    /// Always `spot`: the recorder subscribes Kraken's spot websocket.
    pub kind: String,
    /// The pair's base and quote, as the v2 pair spells them.
    pub base: String,
    pub quote: String,
    /// Decimals of a price, `pair_decimals`.
    pub price_precision: u32,
    /// Decimals of a quantity in base units, `lot_decimals`.
    pub qty_precision: u32,
    /// Minimum order quantity in base units (`ordermin`), as a decimal string.
    /// Absent from definitions before schema 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_base_amount: Option<String>,
    /// Minimum order value in quote units (`costmin`), as a decimal string.
    /// Absent from definitions before schema 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_quote_amount: Option<String>,
    /// Minimum price increment (`tick_size`), as a decimal string. Absent from
    /// definitions before schema 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tick_size: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maker_protection_millis: Option<u64>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `BTCUSD`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// One entry of an `AssetPairs` result.
#[derive(Clone, Debug, Deserialize)]
pub struct AssetPair {
    pub pair_decimals: u32,
    pub lot_decimals: u32,
    /// `unit`: volume is in base units.
    pub lot: String,
    pub lot_multiplier: u32,
    #[serde(default)]
    pub altname: Option<String>,
    #[serde(default)]
    pub wsname: Option<String>,
    #[serde(default)]
    pub ordermin: Option<String>,
    #[serde(default)]
    pub costmin: Option<String>,
    #[serde(default)]
    pub tick_size: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
}

/// An `AssetPairs` response.
#[derive(Clone, Debug, Deserialize)]
pub struct AssetPairsResponse {
    pub error: Vec<String>,
    #[serde(default)]
    pub result: BTreeMap<String, AssetPair>,
}

/// The definitions of `pairs`, in order, from the `AssetPairs` results keyed
/// by v2 pair. Refuses a pair the venue does not list, one whose volume is
/// not in base units, and two pairs given one name.
pub fn resolve(
    pairs: &[String],
    listed: &BTreeMap<String, AssetPair>,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Kraken pairs");
    pairs
        .iter()
        .map(|pair| {
            let asset_pair = listed
                .get(pair)
                .ok_or_else(|| format!("Kraken lists no pair {pair}"))?;
            let (base, quote) = pair
                .split_once('/')
                .filter(|(_, quote)| !quote.contains('/'))
                .ok_or_else(|| {
                    format!("Kraken pair {pair} is not a websocket v2 pair such as BTC/USD")
                })?;
            if !is_base_unit_lot(&asset_pair.lot) || asset_pair.lot_multiplier != 1 {
                return Err(format!(
                    "Kraken pair {pair} sizes in {} x{}, not base units",
                    asset_pair.lot, asset_pair.lot_multiplier
                ));
            }
            let symbol = format!("{}{}", symbol_part(base)?, symbol_part(quote)?);
            let instrument = format!("{VENUE}.{symbol}");
            names.insert(&instrument, pair)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                pair: pair.clone(),
                kind: "spot".to_owned(),
                base: base.to_owned(),
                quote: quote.to_owned(),
                price_precision: asset_pair.pair_decimals,
                qty_precision: asset_pair.lot_decimals,
                min_base_amount: asset_pair.ordermin.clone(),
                min_quote_amount: asset_pair.costmin.clone(),
                maker_protection_millis: None,
                tick_size: asset_pair.tick_size.clone(),
            })
        })
        .collect()
}

/// Kraken reports base-unit lots as `"unit"` (8 decimals) or `"unit<N>"`
/// (e.g. `"unit5"` for pairs such as `MON/USD` with `lot_decimals = 5`).
fn is_base_unit_lot(lot: &str) -> bool {
    lot == "unit"
        || lot
            .strip_prefix("unit")
            .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

fn symbol_part(value: &str) -> Result<String, String> {
    crate::market_rest::symbol_part("Kraken", value)
}

/// Look each of `pairs` up on `AssetPairs` at `rest_url` and resolve them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    pairs: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let mut listed = BTreeMap::new();
    for pair in pairs {
        let url = reqwest::Url::parse_with_params(
            &format!("{}/0/public/AssetPairs", rest_url.trim_end_matches('/')),
            [("pair", pair.as_str())],
        )
        .map_err(|error| format!("bad Kraken REST URL {rest_url}: {error}"))?;
        let response: AssetPairsResponse =
            crate::market_rest::get_json(http, "Kraken", url.as_str()).await?;
        if response
            .error
            .iter()
            .any(|error| error.contains("Unknown asset pair"))
        {
            // Not listed: `resolve` refuses it by name.
            continue;
        }
        if !response.error.is_empty() {
            return Err(format!(
                "Kraken AssetPairs for {pair} failed: {}",
                response.error.join(", ")
            ));
        }
        listed.extend(response.result);
    }
    resolve(pairs, &listed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// Each market recorded before definitions were resolved, with the name
    /// (symbol) its segments carry: test data, from the retired
    /// checked-in config, which this pins every name to.
    fn recorded_config() -> Value {
        json!({
            "markets": [
                {"pair": "USDC/USD", "symbol": "USDCUSD", "price_precision": 4, "qty_precision": 8},
                {"pair": "BTC/USD", "symbol": "BTCUSD", "price_precision": 1, "qty_precision": 8},
                {"pair": "ETH/USD", "symbol": "ETHUSD", "price_precision": 2, "qty_precision": 8}
            ]
        })
    }

    /// Trimmed from the live `AssetPairs?pair=...` for each pair.
    fn listed() -> BTreeMap<String, AssetPair> {
        let pair = |altname: &str, wsname: &str, base: &str, price: u32| {
            json!({
                "altname": altname, "wsname": wsname, "aclass_base": "currency",
                "base": base, "aclass_quote": "currency", "quote": "ZUSD", "lot": "unit",
                "cost_decimals": 5, "pair_decimals": price, "lot_decimals": 8,
                "lot_multiplier": 1, "tick_size": "0.1", "status": "online"
            })
        };
        let response: AssetPairsResponse = serde_json::from_value(json!({
            "error": [],
            "result": {
                "USDC/USD": pair("USDCUSD", "USDC/USD", "USDC", 4),
                "BTC/USD": pair("XBTUSD", "XBT/USD", "XXBT", 1),
                "ETH/USD": pair("ETHUSD", "ETH/USD", "XETH", 2),
                "DOGE/USD": pair("XDGUSD", "XDG/USD", "XXDG", 7),
            }
        }))
        .unwrap();
        response.result
    }

    fn instruments(pairs: &[&str]) -> Result<Vec<String>, String> {
        let pairs: Vec<String> = pairs.iter().map(|pair| (*pair).to_owned()).collect();
        Ok(resolve(&pairs, &listed())?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    /// Every market recorded before definitions were resolved keeps its name
    /// and the precisions it was recorded at. These are the entries of the
    /// retired Kraken config.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let config: Value = recorded_config();
        for market in config["markets"].as_array().unwrap() {
            let pair = market["pair"].as_str().unwrap().to_owned();
            let definition = resolve(std::slice::from_ref(&pair), &listed())
                .unwrap()
                .remove(0);
            assert_eq!(
                definition.instrument,
                format!("KRAKEN.{}", market["symbol"].as_str().unwrap()),
                "{pair}"
            );
            assert_eq!(
                u64::from(definition.price_precision),
                market["price_precision"].as_u64().unwrap()
            );
            assert_eq!(
                u64::from(definition.qty_precision),
                market["qty_precision"].as_u64().unwrap()
            );
        }
    }

    /// The name follows the websocket v2 spelling, never REST's `XBT`/`XDG`.
    #[test]
    fn names_follow_the_websocket_spelling() {
        assert_eq!(
            instruments(&["BTC/USD", "DOGE/USD"]).unwrap(),
            vec!["KRAKEN.BTCUSD", "KRAKEN.DOGEUSD"]
        );
        let definition = resolve(&["BTC/USD".to_owned()], &listed())
            .unwrap()
            .remove(0);
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: 2,
                instrument: "KRAKEN.BTCUSD".to_owned(),
                pair: "BTC/USD".to_owned(),
                kind: "spot".to_owned(),
                base: "BTC".to_owned(),
                quote: "USD".to_owned(),
                price_precision: 1,
                qty_precision: 8,
                min_base_amount: None,
                min_quote_amount: None,
                tick_size: Some("0.1".to_owned()),
                maker_protection_millis: None,
            }
        );
    }

    #[test]
    fn a_pair_the_venue_does_not_list_is_refused() {
        for pair in ["NOPE/USD", "XBT/USD", "btc/usd", "BTCUSD"] {
            let error = instruments(&[pair]).unwrap_err();
            assert!(error.contains("lists no pair"), "{pair}: {error}");
        }
    }

    #[test]
    fn a_pair_not_sized_in_base_units_is_refused() {
        let mut listed = listed();
        listed.get_mut("ETH/USD").unwrap().lot_multiplier = 10;
        let error = resolve(&["ETH/USD".to_owned()], &listed).unwrap_err();
        assert!(error.contains("not base units"), "{error}");

        let mut bad_lot = listed.clone();
        bad_lot.get_mut("BTC/USD").unwrap().lot = "contract".to_owned();
        let error = resolve(&["BTC/USD".to_owned()], &bad_lot).unwrap_err();
        assert!(error.contains("not base units"), "{error}");
    }

    #[test]
    fn accepts_unit_n_base_unit_lots_such_as_mon_usd() {
        let mut listed = listed();
        listed.insert(
            "MON/USD".to_owned(),
            AssetPair {
                pair_decimals: 5,
                lot_decimals: 5,
                lot: "unit5".to_owned(),
                lot_multiplier: 1,
                altname: Some("MONUSD".to_owned()),
                wsname: Some("MON/USD".to_owned()),
                ordermin: None,
                costmin: None,
                tick_size: None,
                status: Some("online".to_owned()),
            },
        );
        let defs = resolve(&["MON/USD".to_owned()], &listed).unwrap();
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].instrument, "KRAKEN.MONUSD");
        assert_eq!(defs[0].price_precision, 5);
        assert_eq!(defs[0].qty_precision, 5);
    }

    /// The live API still names every recorded market as before, at the
    /// precisions it was recorded at. Run with
    /// `cargo test -p monte-venues -- --ignored live_api`.
    #[tokio::test]
    #[ignore = "calls the live Kraken API"]
    async fn live_api_names_recorded_markets_as_before() {
        let config: Value = recorded_config();
        let markets = config["markets"].as_array().unwrap();
        let pairs: Vec<String> = markets
            .iter()
            .map(|market| market["pair"].as_str().unwrap().to_owned())
            .collect();
        let definitions = fetch_definitions(&reqwest::Client::new(), DEFAULT_REST_URL, &pairs)
            .await
            .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            assert_eq!(definition.symbol(), market["symbol"].as_str().unwrap());
            assert_eq!(
                u64::from(definition.price_precision),
                market["price_precision"].as_u64().unwrap()
            );
            assert_eq!(
                u64::from(definition.qty_precision),
                market["qty_precision"].as_u64().unwrap()
            );
        }
        let unlisted = fetch_definitions(
            &reqwest::Client::new(),
            DEFAULT_REST_URL,
            &["NOPE/USD".to_owned()],
        )
        .await
        .unwrap_err();
        assert!(unlisted.contains("lists no pair NOPE/USD"), "{unlisted}");
    }
}
