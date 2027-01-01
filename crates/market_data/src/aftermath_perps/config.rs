//! Recorder startup configuration and market definition resolution.
//!
//! Recorded markets are listed in the host's `MARKET_DATA_RECORDED_INSTRUMENTS`
//! file by clearing house object ID (`{"clearing_house_id": "0x..."}`). At
//! startup each market is resolved through
//! [`monte_venues::aftermath_perps::definition::fetch_definition`] from the
//! Sui GraphQL endpoint (`SUI_GRAPHQL_URL`) and the Aftermath Perpetuals API
//! (`AFPERPS_API_URL`), and written as `market_definition` into every segment
//! header.

use std::collections::HashMap;
use std::env;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_core::InstrumentId;
use monte_venues::aftermath_perps::definition::{
    self, DEFAULT_API_URL, MarketDefinition, MarketSource, MoveObject,
};
use monte_venues::evm::market_definition::ensure_distinct_names;
use monte_venues::sui::chain::objects::MAINNET_GRAPHQL;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::onchain::resolve::listed_once;
use crate::recorded_instruments::load_recorded;

use super::events::{EVENTS_MODULE, MarketId};

const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

fn build_http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (compatible; monte-market-data/0.1)")
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .timeout(HTTP_REQUEST_TIMEOUT)
        .build()
        .context("building Aftermath Perps HTTP client")
}

/// One entry of the recorded instruments file: a clearing house object ID.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    clearing_house_id: String,
}

/// One resolved market configured for recording or replay.
#[derive(Clone, Debug)]
pub(crate) struct MarketConfig {
    pub(crate) market_id: MarketId,
    /// Normalized lowercase `0x`-prefixed 64-hex clearing house object ID.
    pub(crate) clearing_house_id: String,
    /// Canonical instrument ID, e.g. `AFPERPS.BTCUSDCP`.
    pub(crate) instrument: InstrumentId,
    /// Symbol part of `instrument`, e.g. `BTCUSDCP`.
    pub(crate) symbol: String,
    /// Serialized `MarketDefinition` JSON for segment headers.
    pub(crate) definition: Option<String>,
}

impl MarketConfig {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        let clearing_house_id = definition::normalize_object_id(&definition.clearing_house_id)
            .map_err(|error| anyhow!(error))?;
        let market_id = MarketId::from_hex(&clearing_house_id)
            .with_context(|| format!("invalid clearing_house_id {clearing_house_id}"))?;
        Ok(Self {
            market_id,
            clearing_house_id,
            instrument: InstrumentId::from(definition.instrument.clone()),
            symbol: definition.symbol().to_owned(),
            definition: None,
        })
    }
}

/// Resolved startup settings for `aftermath_perps_recorder`.
#[derive(Clone)]
pub(crate) struct Config {
    pub(crate) graphql_url: String,
    pub(crate) seed_from_chain: bool,
    pub(crate) markets: Vec<MarketConfig>,
}

impl Config {
    pub(crate) async fn from_env() -> Result<Self> {
        let graphql_url = env::var("SUI_GRAPHQL_URL")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| MAINNET_GRAPHQL.to_owned());
        let api_url = env::var("AFPERPS_API_URL")
            .ok()
            .map(|value| value.trim().trim_end_matches('/').to_owned())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_API_URL.to_owned());
        let seed_from_chain = seed_from_chain_enabled()?;
        let source = SuiMarketSource::load(&graphql_url, &api_url).await?;
        let markets = resolve_markets(&source).await?;
        Ok(Self {
            graphql_url,
            seed_from_chain,
            markets,
        })
    }
}

pub(crate) fn seed_from_chain_enabled() -> Result<bool> {
    match env::var("AFPERPS_SEED_FROM_CHAIN").as_deref() {
        Err(_) | Ok("true") | Ok("1") => Ok(true),
        Ok("false") | Ok("0") => Ok(false),
        Ok(other) => bail!("AFPERPS_SEED_FROM_CHAIN must be true or false, got {other}"),
    }
}

/// Resolves every market listed in `MARKET_DATA_RECORDED_INSTRUMENTS` against `source`.
pub(crate) async fn resolve_markets(source: &impl MarketSource) -> Result<Vec<MarketConfig>> {
    let normalized_ids = load_recorded::<RecordedMarket>()?
        .into_iter()
        .map(|entry| {
            definition::normalize_object_id(&entry.clearing_house_id)
                .map_err(|error| anyhow!(error))
        })
        .collect::<Result<Vec<_>>>()?;
    let ids = listed_once("AFPERPS clearing_house_id", normalized_ids)?;

    let mut definitions = Vec::with_capacity(ids.len());
    for id in ids {
        let resolved = definition::fetch_definition(source, &id)
            .await
            .map_err(|error| anyhow!(error))
            .with_context(|| format!("failed to resolve AFPERPS market {id}"))?;
        definitions.push(resolved);
    }
    ensure!(
        !definitions.is_empty(),
        "AFPERPS config must contain at least one market"
    );
    ensure_distinct_names(
        definition::VENUE,
        definitions.iter().map(|definition| {
            (
                definition.instrument.as_str(),
                definition.clearing_house_id.clone(),
            )
        }),
    )
    .map_err(|error| anyhow!(error))?;

    definitions
        .iter()
        .map(|definition| {
            let mut market = MarketConfig::from_definition(definition)?;
            market.definition = Some(
                serde_json::to_string(definition)
                    .context("failed to encode AFPERPS market definition")?,
            );
            Ok(market)
        })
        .collect()
}

/// The definition of the market at `clearing_house_id`, resolved from Sui
/// GraphQL and the Aftermath Perpetuals API the way the recorder resolves
/// its markets. Order entry checks its configured instrument against it.
pub async fn fetch_market_definition(
    graphql_url: &str,
    api_url: &str,
    clearing_house_id: &str,
) -> Result<MarketDefinition> {
    let source = SuiMarketSource::load(graphql_url, api_url.trim_end_matches('/')).await?;
    definition::fetch_definition(&source, clearing_house_id)
        .await
        .map_err(|error| anyhow!(error))
}

const OBJECT_JSON_QUERY: &str = "query($id: SuiAddress!) { \
    object(address: $id) { \
    asMoveObject { contents { type { repr } json } } } }";

const CREATED_EVENTS_QUERY: &str = "query($eventType: String!, $after: String) { \
    events(filter: { type: $eventType }, first: 50, after: $after) { \
    pageInfo { hasNextPage endCursor } \
    nodes { contents { json } } } }";

/// Live `MarketSource` backed by Sui GraphQL and the Aftermath Perpetuals HTTP API.
struct SuiMarketSource {
    http: reqwest::Client,
    graphql_url: String,
    created_events: HashMap<String, Value>,
    symbols: HashMap<String, String>,
}

impl SuiMarketSource {
    async fn load(graphql_url: &str, api_url: &str) -> Result<Self> {
        let http = build_http_client()?;
        let created_events = fetch_created_clearing_house_events(&http, graphql_url).await?;
        let symbols = fetch_market_symbols(&http, api_url).await?;
        Ok(Self {
            http,
            graphql_url: graphql_url.to_owned(),
            created_events,
            symbols,
        })
    }
}

impl MarketSource for SuiMarketSource {
    async fn clearing_house(&self, clearing_house_id: &str) -> Result<Option<MoveObject>, String> {
        let data = graphql_query(
            &self.http,
            &self.graphql_url,
            OBJECT_JSON_QUERY,
            json!({ "id": clearing_house_id }),
        )
        .await
        .map_err(|error| format!("{error:#}"))?;
        let object = &data["object"];
        if object.is_null() {
            return Ok(None);
        }
        let contents = &object["asMoveObject"]["contents"];
        let move_type = contents["type"]["repr"]
            .as_str()
            .ok_or_else(|| "Sui GraphQL object response missing type.repr".to_owned())?
            .to_owned();
        let json = contents["json"].clone();
        if json.is_null() {
            return Err("Sui GraphQL object response missing contents.json".to_owned());
        }
        Ok(Some(MoveObject {
            move_type,
            contents: json,
        }))
    }

    async fn created_clearing_house(
        &self,
        clearing_house_id: &str,
    ) -> Result<Option<Value>, String> {
        Ok(self.created_events.get(clearing_house_id).cloned())
    }

    async fn market_symbol(&self, clearing_house_id: &str) -> Result<Option<String>, String> {
        Ok(self.symbols.get(clearing_house_id).cloned())
    }
}

async fn graphql_query(
    http: &reqwest::Client,
    url: &str,
    query: &str,
    variables: Value,
) -> Result<Value> {
    let response = http
        .post(url)
        .json(&json!({ "query": query, "variables": variables }))
        .send()
        .await
        .with_context(|| format!("Sui GraphQL request to {url} failed"))?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "Sui GraphQL request to {url} answered HTTP {}",
        status.as_u16()
    );
    let body: Value = response
        .json()
        .await
        .context("failed to decode Sui GraphQL JSON response")?;
    if let Some(errors) = body.get("errors").and_then(Value::as_array)
        && !errors.is_empty()
    {
        bail!("Sui GraphQL query failed: {errors:?}");
    }
    Ok(body["data"].clone())
}

async fn fetch_created_clearing_house_events(
    http: &reqwest::Client,
    graphql_url: &str,
) -> Result<HashMap<String, Value>> {
    let event_type = format!("{EVENTS_MODULE}::CreatedClearingHouse");
    let mut events = HashMap::new();
    const MAX_PAGES: usize = 64;
    let mut cursor: Option<String> = None;
    for page in 0..MAX_PAGES {
        let data = graphql_query(
            http,
            graphql_url,
            CREATED_EVENTS_QUERY,
            json!({ "eventType": event_type, "after": cursor }),
        )
        .await
        .context("fetching CreatedClearingHouse events")?;
        let connection = &data["events"];
        if let Some(nodes) = connection["nodes"].as_array() {
            for node in nodes {
                let json = &node["contents"]["json"];
                if let Some(ch_id) = json["ch_id"].as_str()
                    && let Ok(normalized) = definition::normalize_object_id(ch_id)
                {
                    events.insert(normalized, json.clone());
                }
            }
        }
        let has_next = connection["pageInfo"]["hasNextPage"]
            .as_bool()
            .unwrap_or(false);
        if !has_next {
            return Ok(events);
        }
        if page + 1 == MAX_PAGES {
            bail!("CreatedClearingHouse pagination exceeded {MAX_PAGES} pages");
        }
        let next = connection["pageInfo"]["endCursor"]
            .as_str()
            .context("CreatedClearingHouse pagination missing endCursor")?;
        cursor = Some(next.to_owned());
    }
    Ok(events)
}

async fn fetch_market_symbols(
    http: &reqwest::Client,
    api_url: &str,
) -> Result<HashMap<String, String>> {
    let endpoint = format!("{api_url}/api/perpetuals/markets");
    let response = http
        .post(&endpoint)
        .json(&json!({}))
        .send()
        .await
        .with_context(|| format!("Aftermath markets request to {endpoint} failed"))?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "Aftermath markets request to {endpoint} answered HTTP {}",
        status.as_u16()
    );
    let body: Value = response
        .json()
        .await
        .context("failed to decode Aftermath markets JSON")?;
    let datas = body["marketDatas"]
        .as_array()
        .context("Aftermath markets response missing marketDatas array")?;
    let mut symbols = HashMap::with_capacity(datas.len());
    for entry in datas {
        let Some(object_id) = entry["market"]["objectId"].as_str() else {
            continue;
        };
        let Some(symbol) = entry["market"]["marketParams"]["baseAssetSymbol"]
            .as_str()
            .or_else(|| entry["metadata"]["symbol"].as_str())
        else {
            continue;
        };
        if let Ok(normalized) = definition::normalize_object_id(object_id) {
            symbols.insert(normalized, symbol.to_owned());
        }
    }
    Ok(symbols)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_client_builds_with_timeouts() {
        assert!(build_http_client().is_ok());
    }
}
