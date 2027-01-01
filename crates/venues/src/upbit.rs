//! Upbit market definitions: what a spot market is, looked up from the venue's
//! public orderbook instruments API, and the instrument ID every installation
//! gives it.
//!
//! A host names the markets it wants by Upbit market code, `QUOTE-BASE`, such
//! as `KRW-BTC`, `USDT-BTC`, or `BTC-ETH`. Everything else, including the
//! instrument ID, is derived here. The naming rule: a market is its base
//! currency then its quote currency, uppercased, keeping only ASCII letters
//! and digits: `KRW-BTC` is `BTCKRW` (`UPBIT.BTCKRW`), matching every other
//! spot venue in the repository.

use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "UPBIT";
/// The production Upbit Korea REST API.
pub const DEFAULT_REST_URL: &str = "https://api.upbit.com";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one Upbit market's recording, as the orderbook
/// instruments API described it when the market was resolved. Recorders write
/// it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `UPBIT.<symbol>`, e.g. `UPBIT.BTCKRW`.
    pub instrument: String,
    /// The market code the websocket and REST API use (`QUOTE-BASE`), e.g. `KRW-BTC`.
    pub market: String,
    /// Always `spot`: Upbit lists only spot markets.
    pub kind: String,
    pub base: String,
    pub quote: String,
    /// The price grid as the venue writes it, e.g. `1000` or `0.01`.
    pub tick_size: String,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `BTCKRW`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// One entry of the `/v1/orderbook/instruments` response.
#[derive(Clone, Debug, Deserialize)]
pub struct OrderbookInstrument {
    pub market: String,
    pub quote_currency: String,
    pub tick_size: String,
}

/// The definitions of `markets`, in order, from the `/v1/orderbook/instruments`
/// listing. Refuses a market the venue does not list, a malformed market code,
/// and two markets given one name.
pub fn resolve(
    markets: &[String],
    listed: &[OrderbookInstrument],
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Upbit markets");
    markets
        .iter()
        .map(|market| {
            let entry = listed
                .iter()
                .find(|item| &item.market == market)
                .ok_or_else(|| format!("Upbit lists no market {market}"))?;
            let (quote, base) = entry
                .market
                .split_once('-')
                .filter(|(quote, base)| {
                    !quote.is_empty() && !base.is_empty() && !base.contains('-')
                })
                .ok_or_else(|| format!("malformed Upbit market code {}", entry.market))?;
            if quote != entry.quote_currency {
                return Err(format!(
                    "Upbit market {} has quote_currency {}, expected {quote}",
                    entry.market, entry.quote_currency
                ));
            }
            let symbol = format!("{}{}", symbol_part(base)?, symbol_part(quote)?);
            let instrument = format!("{VENUE}.{symbol}");
            names.insert(&instrument, market)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                market: entry.market.clone(),
                kind: "spot".to_owned(),
                base: base.to_owned(),
                quote: quote.to_owned(),
                tick_size: entry.tick_size.clone(),
            })
        })
        .collect()
}

fn symbol_part(value: &str) -> Result<String, String> {
    crate::market_rest::symbol_part("Upbit", value)
}

/// Look `markets` up on `/v1/orderbook/instruments` at `rest_url` and resolve
/// them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    markets: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    if markets.is_empty() {
        return Ok(Vec::new());
    }
    let query = markets.join(",");
    let url = reqwest::Url::parse_with_params(
        &format!(
            "{}/v1/orderbook/instruments",
            rest_url.trim_end_matches('/')
        ),
        &[("markets", query.as_str())],
    )
    .map_err(|error| format!("bad Upbit REST URL {rest_url}: {error}"))?;
    let listed: Vec<OrderbookInstrument> =
        crate::market_rest::get_json(http, "Upbit", url.as_str()).await?;
    resolve(markets, &listed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Trimmed from the live `/v1/orderbook/instruments`.
    fn instruments_response() -> Vec<OrderbookInstrument> {
        serde_json::from_value(json!([
            {
                "market": "KRW-BTC",
                "quote_currency": "KRW",
                "tick_size": "1000",
                "supported_levels": ["0", "10000", "100000", "1000000", "10000000"]
            },
            {
                "market": "KRW-ETH",
                "quote_currency": "KRW",
                "tick_size": "1000",
                "supported_levels": ["0", "1000", "10000", "100000", "1000000"]
            },
            {
                "market": "USDT-BTC",
                "quote_currency": "USDT",
                "tick_size": "0.01",
                "supported_levels": ["0"]
            },
            {
                "market": "BTC-ETH",
                "quote_currency": "BTC",
                "tick_size": "0.00000001",
                "supported_levels": ["0"]
            }
        ]))
        .unwrap()
    }

    fn resolved_names(markets: &[&str]) -> Result<Vec<String>, String> {
        let ids: Vec<String> = markets.iter().map(|id| (*id).to_owned()).collect();
        Ok(resolve(&ids, &instruments_response())?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    #[test]
    fn names_quote_base_markets_as_base_quote() {
        assert_eq!(
            resolved_names(&["KRW-BTC", "KRW-ETH", "USDT-BTC", "BTC-ETH"]).unwrap(),
            vec![
                "UPBIT.BTCKRW",
                "UPBIT.ETHKRW",
                "UPBIT.BTCUSDT",
                "UPBIT.ETHBTC",
            ]
        );
    }

    #[test]
    fn definition_carries_market_fields() {
        let defs = resolve(&["KRW-BTC".to_owned()], &instruments_response()).unwrap();
        assert_eq!(
            defs,
            vec![MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: "UPBIT.BTCKRW".to_owned(),
                market: "KRW-BTC".to_owned(),
                kind: "spot".to_owned(),
                base: "BTC".to_owned(),
                quote: "KRW".to_owned(),
                tick_size: "1000".to_owned(),
            }]
        );
        assert_eq!(defs[0].symbol(), "BTCKRW");
    }

    #[test]
    fn refuses_unlisted_market() {
        let error = resolved_names(&["KRW-DOESNOTEXIST"]).unwrap_err();
        assert!(
            error.contains("KRW-DOESNOTEXIST"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn refuses_duplicate_instrument_names() {
        let error = resolved_names(&["KRW-BTC", "KRW-BTC"]).unwrap_err();
        assert!(error.contains("UPBIT.BTCKRW"), "unexpected error: {error}");
    }

    #[test]
    fn refuses_mismatched_quote_currency() {
        let bad = vec![OrderbookInstrument {
            market: "KRW-BTC".to_owned(),
            quote_currency: "USDT".to_owned(),
            tick_size: "1000".to_owned(),
        }];
        let error = resolve(&["KRW-BTC".to_owned()], &bad).unwrap_err();
        assert!(
            error.contains("quote_currency"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn definition_round_trips_json() {
        let def = resolve(&["USDT-BTC".to_owned()], &instruments_response())
            .unwrap()
            .pop()
            .unwrap();
        let encoded = serde_json::to_string(&def).unwrap();
        let decoded: MarketDefinition = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, def);
    }
}
