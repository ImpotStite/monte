//! Coinbase market definitions: what a product is, looked up from the venue's
//! public products API, and the instrument ID every installation gives it.
//!
//! A host names the markets it wants by Coinbase product ID, `MON-USD`.
//! Everything else, including the instrument ID, is derived here. The naming
//! rule: a product is its base currency then its quote currency, uppercased,
//! keeping only ASCII letters and digits: `MON-USD` is `MONUSD`. Every market
//! already recorded is named by it, which a test pins.

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
pub mod signing;
pub mod units;

pub use live::rest::{
    fetch_brokerage_product_blocking, fetch_portfolio_id_blocking, fetch_spot_balances_blocking,
};
pub use live::{
    CoinbaseLiveConfig, DEFAULT_BROKERAGE_REST_URL, DEFAULT_USER_WS_URL,
    connect_coinbase_live_venue,
};
pub use signing::CoinbaseSigner;
pub use units::{BrokerageProduct, MarketUnits};

use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "COINBASE";
/// The production Exchange REST API, whose `/products` lists every spot
/// product the Advanced Trade websocket serves.
pub const DEFAULT_REST_URL: &str = "https://api.exchange.coinbase.com";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 2;

/// Everything needed to read one Coinbase product's recording, as the
/// products API described it when the market was resolved. Recorders write it
/// into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `COINBASE.<symbol>`.
    pub instrument: String,
    /// The product ID the websocket and REST API use, `MON-USD`.
    pub product_id: String,
    /// Always `spot`: the products API lists only spot products.
    pub kind: String,
    pub base: String,
    pub quote: String,
    /// The price grid, as the venue writes it: `0.000001`.
    pub quote_increment: String,
    /// The size grid, in base units: `1`.
    pub base_increment: String,
    /// Minimum base order size, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_min_size: Option<String>,
    /// Minimum quote notional (`min_market_funds` / `quote_min_size`), when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_min_size: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `MONUSD`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// One entry of the `/products` response.
#[derive(Clone, Debug, Deserialize)]
pub struct Product {
    pub id: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub quote_increment: String,
    pub base_increment: String,
    #[serde(default)]
    pub base_min_size: Option<String>,
    #[serde(default)]
    pub min_market_funds: Option<String>,
}

/// The definitions of `product_ids`, in order, from the `/products` listing.
/// Refuses a product the venue does not list and two products given one name.
pub fn resolve(
    product_ids: &[String],
    products: &[Product],
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Coinbase products");
    product_ids
        .iter()
        .map(|product_id| {
            let product = products
                .iter()
                .find(|product| &product.id == product_id)
                .ok_or_else(|| format!("Coinbase lists no product {product_id}"))?;
            let symbol = format!(
                "{}{}",
                symbol_part(&product.base_currency)?,
                symbol_part(&product.quote_currency)?
            );
            let instrument = format!("{VENUE}.{symbol}");
            names.insert(&instrument, product_id)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                product_id: product.id.clone(),
                kind: "spot".to_owned(),
                base: product.base_currency.clone(),
                quote: product.quote_currency.clone(),
                quote_increment: product.quote_increment.clone(),
                base_increment: product.base_increment.clone(),
                base_min_size: product
                    .base_min_size
                    .clone()
                    .filter(|s| !s.trim().is_empty()),
                quote_min_size: product
                    .min_market_funds
                    .clone()
                    .filter(|s| !s.trim().is_empty()),
            })
        })
        .collect()
}

fn symbol_part(value: &str) -> Result<String, String> {
    crate::market_rest::symbol_part("Coinbase", value)
}

/// Look `product_ids` up on the products API at `rest_url` and resolve them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    product_ids: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/products", rest_url.trim_end_matches('/'));
    let products: Vec<Product> = crate::market_rest::get_json(http, "Coinbase", &url).await?;
    resolve(product_ids, &products)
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
                {"product_id": "MON-USD", "symbol": "MONUSD"},
                {"product_id": "BTC-USD", "symbol": "BTCUSD"},
                {"product_id": "ETH-USD", "symbol": "ETHUSD"},
                {"product_id": "HYPE-USD", "symbol": "HYPEUSD"},
                {"product_id": "SOL-USD", "symbol": "SOLUSD"},
                {"product_id": "USDT-USD", "symbol": "USDTUSD"}
            ]
        })
    }

    /// Trimmed from the live `/products`.
    fn products() -> Vec<Product> {
        let product = |id: &str, base: &str, quote: &str, price: &str, size: &str| {
            json!({
                "id": id, "base_currency": base, "quote_currency": quote,
                "quote_increment": price, "base_increment": size,
                "display_name": id, "min_market_funds": "1", "margin_enabled": false,
                "status": "online", "trading_disabled": false
            })
        };
        serde_json::from_value(json!([
            product("MON-USD", "MON", "USD", "0.000001", "1"),
            product("BTC-USD", "BTC", "USD", "0.01", "0.00000001"),
            product("ETH-USD", "ETH", "USD", "0.01", "0.00000001"),
            product("HYPE-USD", "HYPE", "USD", "0.01", "0.001"),
            product("SOL-USD", "SOL", "USD", "0.01", "0.00000001"),
            product("USDT-USD", "USDT", "USD", "0.00001", "0.01"),
            product("ETH-BTC", "ETH", "BTC", "0.00001", "0.00000001"),
        ]))
        .unwrap()
    }

    fn instruments(product_ids: &[&str]) -> Result<Vec<String>, String> {
        let ids: Vec<String> = product_ids.iter().map(|id| (*id).to_owned()).collect();
        Ok(resolve(&ids, &products())?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    /// Every market recorded before definitions were resolved keeps its name.
    /// These are the entries of the retired Coinbase config.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let config: Value = recorded_config();
        for market in config["markets"].as_array().unwrap() {
            let product_id = market["product_id"].as_str().unwrap();
            let symbol = market["symbol"].as_str().unwrap();
            assert_eq!(
                instruments(&[product_id]).unwrap(),
                vec![format!("COINBASE.{symbol}")],
                "{product_id}"
            );
        }
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let ids = vec!["MON-USD".to_owned()];
        let definition = resolve(&ids, &products()).unwrap().remove(0);
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: "COINBASE.MONUSD".to_owned(),
                product_id: "MON-USD".to_owned(),
                kind: "spot".to_owned(),
                base: "MON".to_owned(),
                quote: "USD".to_owned(),
                quote_increment: "0.000001".to_owned(),
                base_increment: "1".to_owned(),
                base_min_size: None,
                quote_min_size: Some("1".to_owned()),
            }
        );
        assert_eq!(definition.symbol(), "MONUSD");
    }

    #[test]
    fn a_product_the_venue_does_not_list_is_refused() {
        for product_id in ["NOPE-USD", "mon-usd", "MONUSD", "MON-USDC"] {
            let error = instruments(&[product_id]).unwrap_err();
            assert!(error.contains("lists no product"), "{product_id}: {error}");
        }
    }

    /// The live products API still names every recorded market as before.
    /// Run with `cargo test -p monte-venues -- --ignored live_api`.
    #[tokio::test]
    #[ignore = "calls the live Coinbase API"]
    async fn live_api_names_recorded_markets_as_before() {
        let config: Value = recorded_config();
        let markets = config["markets"].as_array().unwrap();
        let ids: Vec<String> = markets
            .iter()
            .map(|market| market["product_id"].as_str().unwrap().to_owned())
            .collect();
        let definitions = fetch_definitions(&reqwest::Client::new(), DEFAULT_REST_URL, &ids)
            .await
            .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            assert_eq!(definition.symbol(), market["symbol"].as_str().unwrap());
        }
    }
}
