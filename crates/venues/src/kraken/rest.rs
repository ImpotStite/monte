//! Kraken Spot REST API v0 client for startup, reconnect recovery, shutdown
//! sweeps, and balance telemetry.
//!
//! Normal order entry runs on the authenticated WebSocket v2 session; REST is
//! only used for `AssetPairs`, `GetWebSocketsToken`, `OpenOrders`,
//! `ClosedOrders`, `CancelOrder`, `QueryOrders`, `TradesHistory`, and `Balance`.

use super::signing::{KrakenCredentials, next_nonce};
use super::units::OrderUnits;
use super::{AssetPairsResponse, MarketDefinition, resolve};
use monte_core::Timestamp;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_TRADE_HISTORY_PAGES: usize = 20;

/// An open order reported by REST `OpenOrders`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OpenOrder {
    pub(crate) order_id: String,
    pub(crate) cl_ord_id: Option<String>,
}

/// Order status reported by REST `QueryOrders` and the order lists.
#[derive(Clone, Debug)]
pub(crate) struct RestOrderInfo {
    pub(crate) status: String,
    pub(crate) vol_exec: f64,
    /// Order close time (`closetm` in Unix seconds) converted to nanoseconds, if present and > 0.
    pub(crate) close_time_ns: Option<Timestamp>,
}

/// One fill reported by REST `TradesHistory`.
#[derive(Clone, Debug)]
pub(crate) struct RestTrade {
    /// Trade execution key (e.g. `THVRQM-33VKH-UCI7BS`).
    pub(crate) exec_id: String,
    pub(crate) order_id: String,
    pub(crate) price: f64,
    pub(crate) qty: f64,
    pub(crate) fee: f64,
    pub(crate) maker: bool,
    pub(crate) time_ns: Timestamp,
}

#[derive(Clone)]
pub(crate) struct Rest {
    pub(super) client: reqwest::Client,
    rest_url: String,
    creds: KrakenCredentials,
}

impl Rest {
    pub(crate) fn new(rest_url: &str, creds: KrakenCredentials) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .map_err(|error| format!("cannot build Kraken HTTP client: {error}"))?;
        Ok(Self {
            client,
            rest_url: rest_url.trim_end_matches('/').to_owned(),
            creds,
        })
    }

    /// Look up `pair` on `AssetPairs`, verify it matches `expected_instrument`
    /// and is `online`, and return both its [`MarketDefinition`] and
    /// [`OrderUnits`].
    pub(crate) async fn fetch_pair_units(
        &self,
        pair: &str,
        expected_instrument: &str,
    ) -> Result<(MarketDefinition, OrderUnits), String> {
        let url = reqwest::Url::parse_with_params(
            &format!("{}/0/public/AssetPairs", self.rest_url),
            [("pair", pair)],
        )
        .map_err(|error| format!("bad Kraken REST URL {}: {error}", self.rest_url))?;
        let response: AssetPairsResponse =
            crate::market_rest::get_json(&self.client, "Kraken", url.as_str()).await?;
        if !response.error.is_empty() {
            return Err(format!(
                "Kraken AssetPairs for {pair} failed: {}",
                response.error.join(", ")
            ));
        }
        let asset_pair = response
            .result
            .get(pair)
            .ok_or_else(|| format!("Kraken lists no pair {pair}"))?
            .clone();
        if let Some(status) = asset_pair.status.as_deref()
            && !status.eq_ignore_ascii_case("online")
        {
            return Err(format!(
                "Kraken pair {pair} has status {status:?}, not online"
            ));
        }
        let definition = resolve(&[pair.to_owned()], &response.result)?.remove(0);
        if definition.instrument != expected_instrument {
            return Err(format!(
                "Kraken pair {pair} resolves to {}, not configured {expected_instrument}",
                definition.instrument
            ));
        }
        let tick_size = match asset_pair.tick_size.as_deref() {
            Some(text) => text
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v > 0.0)
                .ok_or_else(|| format!("Kraken pair {pair} has invalid tick_size {text:?}"))?,
            None => 10f64.powi(-(asset_pair.pair_decimals as i32)),
        };
        let parse_opt = |name: &str, text: Option<&str>| -> Result<f64, String> {
            match text {
                Some(raw) => raw
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite() && *v >= 0.0)
                    .ok_or_else(|| format!("Kraken pair {pair} has invalid {name} {raw:?}")),
                None => Ok(0.0),
            }
        };
        let min_quantity = parse_opt("ordermin", asset_pair.ordermin.as_deref())?;
        let min_notional = parse_opt("costmin", asset_pair.costmin.as_deref())?;
        let symbol = definition.symbol().to_owned();
        let units = OrderUnits {
            pair: definition.pair.clone(),
            base: definition.base.clone(),
            quote: definition.quote.clone(),
            altname: asset_pair.altname,
            wsname: asset_pair.wsname,
            symbol,
            price_precision: definition.price_precision,
            qty_precision: definition.qty_precision,
            tick_size,
            min_quantity,
            min_notional,
        };
        Ok((definition, units))
    }

    /// Obtain a fresh WebSocket v2 authentication token (valid 15 minutes).
    pub(crate) async fn ws_token(&self) -> Result<String, String> {
        let result = self
            .post_private("/0/private/GetWebSocketsToken", Map::new())
            .await?;
        result["token"]
            .as_str()
            .filter(|token| !token.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| format!("Kraken GetWebSocketsToken returned no token: {result}"))
    }

    /// List open orders on `units.pair`. When `strict_other_pairs` is true,
    /// refuses if any open order rests on another pair; during recovery or
    /// emergency sweeps, pass `false` so orders on another pair never abort our
    /// own cancels. Startup uses [`Self::open_orders_partitioned`] so it can
    /// cancel `units.pair` before refusing.
    pub(crate) async fn open_orders(
        &self,
        units: &OrderUnits,
        strict_other_pairs: bool,
    ) -> Result<Vec<OpenOrder>, String> {
        let (orders, other_pair) = self.open_orders_partitioned(units).await?;
        if strict_other_pairs && let Some(error) = other_pair {
            return Err(error);
        }
        Ok(orders)
    }

    /// List open orders on `units.pair` alongside any refusal message for an
    /// order resting on another pair, so startup can cancel this pair before
    /// refusing to trade.
    pub(crate) async fn open_orders_partitioned(
        &self,
        units: &OrderUnits,
    ) -> Result<(Vec<OpenOrder>, Option<String>), String> {
        let result = self
            .post_private("/0/private/OpenOrders", Map::new())
            .await?;
        let Some(open) = result["open"].as_object() else {
            return Ok((Vec::new(), None));
        };
        let mut orders = Vec::new();
        let mut other_pair = None;
        for (txid, entry) in open {
            let pair = entry["descr"]["pair"].as_str().unwrap_or("");
            if !units.matches_rest_pair(pair) {
                if other_pair.is_none() {
                    other_pair = Some(format!(
                        "Kraken account rests order {txid} on another pair ({pair}); \
                         each strategy needs its own account"
                    ));
                }
                continue;
            }
            let cl_ord_id = entry["cl_ord_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            orders.push(OpenOrder {
                order_id: txid.clone(),
                cl_ord_id,
            });
        }
        Ok((orders, other_pair))
    }

    /// Cancel an order by Kraken `txid`. Treats `Unknown order` as already gone.
    pub(crate) async fn cancel_order_by_txid(&self, txid: &str) -> Result<(), String> {
        let mut body = Map::new();
        body.insert("txid".to_owned(), json!(txid));
        match self.post_private("/0/private/CancelOrder", body).await {
            Ok(_) => Ok(()),
            Err(error) if is_unknown_order(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Cancel an order by `cl_ord_id`. Treats `Unknown order` as already gone.
    pub(crate) async fn cancel_order_by_cl_ord_id(&self, cl_ord_id: &str) -> Result<(), String> {
        let mut body = Map::new();
        body.insert("cl_ord_id".to_owned(), json!(cl_ord_id));
        match self.post_private("/0/private/CancelOrder", body).await {
            Ok(_) => Ok(()),
            Err(error) if is_unknown_order(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Query up to 50 orders per request by Kraken `order_id` (`txid`). If a
    /// multi-ID chunk fails with `Unknown/Invalid order`, falls back to
    /// querying each `txid` individually so one unknown ID does not drop the
    /// rest of the chunk.
    pub(crate) async fn query_orders(
        &self,
        order_ids: &[String],
    ) -> Result<BTreeMap<String, RestOrderInfo>, String> {
        let mut out = BTreeMap::new();
        for chunk in order_ids.chunks(50) {
            if chunk.is_empty() {
                continue;
            }
            match self.query_order_chunk(chunk).await {
                Ok(map) => out.extend(map),
                Err(error) if is_unknown_order(&error) && chunk.len() > 1 => {
                    for txid in chunk {
                        match self.query_order_chunk(std::slice::from_ref(txid)).await {
                            Ok(map) => out.extend(map),
                            Err(err) if is_unknown_order(&err) => continue,
                            Err(err) => return Err(err),
                        }
                    }
                }
                Err(error) if is_unknown_order(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(out)
    }

    async fn query_order_chunk(
        &self,
        chunk: &[String],
    ) -> Result<BTreeMap<String, RestOrderInfo>, String> {
        let mut body = Map::new();
        body.insert("txid".to_owned(), json!(chunk.join(",")));
        body.insert("trades".to_owned(), json!(false));
        let result = self.post_private("/0/private/QueryOrders", body).await?;
        let mut out = BTreeMap::new();
        if let Some(map) = result.as_object() {
            for (txid, entry) in map {
                out.insert(txid.clone(), parse_rest_order(entry)?);
            }
        }
        Ok(out)
    }

    /// Look one order up by `cl_ord_id`. Returns `None` if Kraken does not know it.
    /// `QueryOrders` needs a `txid`; only the order lists take a client ID.
    pub(crate) async fn query_order_by_cl_ord_id(
        &self,
        cl_ord_id: &str,
    ) -> Result<Option<(String, RestOrderInfo)>, String> {
        for (path, list) in [
            ("/0/private/OpenOrders", "open"),
            ("/0/private/ClosedOrders", "closed"),
        ] {
            let mut body = Map::new();
            body.insert("cl_ord_id".to_owned(), json!(cl_ord_id));
            let result = self.post_private(path, body).await?;
            let found = result[list].as_object().and_then(|orders| {
                orders.iter().find(|(_, entry)| {
                    entry["cl_ord_id"]
                        .as_str()
                        .is_some_and(|id| same_client_id(id, cl_ord_id))
                })
            });
            if let Some((txid, entry)) = found {
                return Ok(Some((txid.clone(), parse_rest_order(entry)?)));
            }
        }
        Ok(None)
    }

    /// Fetch fills for `pair` from `start_secs` (Unix seconds), following
    /// cursor pagination (`with_cursor: true`, `limit: 100`,
    /// `consolidate_taker: false`). Returns an error if more than
    /// `MAX_TRADE_HISTORY_PAGES` pages remain rather than silently truncating.
    pub(crate) async fn trades_history(
        &self,
        pair: &str,
        start_secs: u64,
    ) -> Result<Vec<RestTrade>, String> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_TRADE_HISTORY_PAGES {
            let mut body = Map::new();
            body.insert("pair".to_owned(), json!(pair));
            body.insert("start".to_owned(), json!(start_secs));
            body.insert("limit".to_owned(), json!(100));
            body.insert("with_cursor".to_owned(), json!(true));
            body.insert("consolidate_taker".to_owned(), json!(false));
            if let Some(ref next) = cursor {
                body.insert("cursor".to_owned(), json!(next));
            }
            let result = self
                .post_private("/0/private/TradesHistory", body)
                .await?;
            if let Some(trades) = result["trades"].as_object() {
                for (exec_id, entry) in trades {
                    let order_id = entry["ordertxid"]
                        .as_str()
                        .ok_or_else(|| format!("Kraken trade {exec_id} missing ordertxid"))?
                        .to_owned();
                    let price = parse_json_f64(&entry["price"], "price")?;
                    let qty = parse_json_f64(&entry["vol"], "vol")?;
                    let fee = parse_json_f64(&entry["fee"], "fee")?;
                    let maker = entry["maker"].as_bool().unwrap_or(false);
                    let time_secs = parse_json_f64(&entry["time"], "time")?;
                    let time_ns = (time_secs * 1_000_000_000.0).round() as Timestamp;
                    out.push(RestTrade {
                        exec_id: exec_id.clone(),
                        order_id,
                        price,
                        qty,
                        fee,
                        maker,
                        time_ns,
                    });
                }
            }
            cursor = result["cursor"]["next"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        if cursor.is_some() {
            return Err(format!(
                "Kraken TradesHistory for {pair} from {start_secs} exceeded \
                 {MAX_TRADE_HISTORY_PAGES} pages with more results remaining"
            ));
        }
        out.sort_by_key(|t| (t.time_ns, t.exec_id.clone()));
        Ok(out)
    }

    /// Read spot balances for `base` and `quote` using `assetVersion=1`
    /// (display asset names such as `BTC`, `USD`, `USDC`).
    pub(crate) async fn balances(&self, base: &str, quote: &str) -> Result<(f64, f64), String> {
        let mut body = Map::new();
        body.insert("assetVersion".to_owned(), json!(1));
        let result = self.post_private("/0/private/Balance", body).await?;
        let base_amt = extract_balance(&result, base)?;
        let quote_amt = extract_balance(&result, quote)?;
        Ok((base_amt, quote_amt))
    }

    #[cfg(test)]
    pub(crate) async fn post_private_raw(
        &self,
        path: &str,
        body: Map<String, Value>,
    ) -> Result<Value, String> {
        self.post_private(path, body).await
    }

    async fn post_private(&self, path: &str, body: Map<String, Value>) -> Result<Value, String> {
        // Retry once on `EAPI:Invalid nonce` in case wallet-balances polled
        // concurrently and arrived at Kraken out of order.
        for attempt in 0..2 {
            let (body_text, signature) = sign_private_body(&self.creds, path, body.clone());
            let url = format!("{}{path}", self.rest_url);
            let response = self
                .client
                .post(&url)
                .header("API-Key", self.creds.api_key())
                .header("API-Sign", signature)
                .header("Content-Type", "application/json")
                .body(body_text)
                .send()
                .await
                .map_err(|error| format!("Kraken {path}: {}", error.without_url()))?;
            let status = response.status();
            let text = response
                .text()
                .await
                .map_err(|error| format!("Kraken {path}: {error}"))?;
            if !status.is_success() {
                return Err(format!("Kraken {path} refused ({status}): {text}"));
            }
            match parse_private_envelope(path, &text) {
                Ok(result) => return Ok(result),
                Err(error) if attempt == 0 && is_invalid_nonce(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        unreachable!("loop returns on attempt 1")
    }
}

/// The signed GetApiKeyInfo response includes the raw key. Neither its
/// contents nor the internal account number should reach logs or lock names.
pub fn account_fingerprint(rest_url: &str, creds: &KrakenCredentials) -> Result<String, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime.block_on(async {
        let rest = Rest::new(rest_url, creds.clone())?;
        let info = rest
            .post_private("/0/private/GetApiKeyInfo", Map::new())
            .await
            .map_err(|_| "Kraken GetApiKeyInfo failed".to_string())?;
        let account = info["iban"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or("Kraken GetApiKeyInfo returned no account identifier")?;
        Ok(super::api_key_fingerprint(account))
    })
}

/// Read spot base and quote balances synchronously, for wallet telemetry and
/// startup position computation.
pub fn read_balances_blocking(
    rest_url: &str,
    creds: &KrakenCredentials,
    base: &str,
    quote: &str,
) -> Result<(String, String), String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|error| format!("Kraken balance client: {error}"))?;
    let path = "/0/private/Balance";
    let mut body = Map::new();
    body.insert("assetVersion".to_owned(), json!(1));
    let url = format!("{}{path}", rest_url.trim_end_matches('/'));
    for attempt in 0..2 {
        let (body_text, signature) = sign_private_body(creds, path, body.clone());
        let response = client
            .post(&url)
            .header("API-Key", creds.api_key())
            .header("API-Sign", signature)
            .header("Content-Type", "application/json")
            .body(body_text)
            .send()
            .map_err(|error| format!("Kraken balance request: {}", error.without_url()))?;
        let status = response.status();
        let text = response
            .text()
            .map_err(|error| format!("Kraken balance response: {error}"))?;
        if !status.is_success() {
            return Err(format!("Kraken balance refused ({status}): {text}"));
        }
        match parse_private_envelope(path, &text) {
            Ok(result) => {
                let base_str = extract_balance_str(&result, base)?;
                let quote_str = extract_balance_str(&result, quote)?;
                return Ok((base_str, quote_str));
            }
            Err(error) if attempt == 0 && is_invalid_nonce(&error) => continue,
            Err(error) => return Err(error),
        }
    }
    unreachable!("loop returns on attempt 1")
}

fn sign_private_body(
    creds: &KrakenCredentials,
    path: &str,
    mut body: Map<String, Value>,
) -> (String, String) {
    let nonce = next_nonce();
    body.insert("nonce".to_owned(), json!(nonce));
    let body_text = Value::Object(body).to_string();
    let signature = creds.sign(path, nonce, &body_text);
    (body_text, signature)
}

fn parse_private_envelope(path: &str, text: &str) -> Result<Value, String> {
    let parsed: Value =
        serde_json::from_str(text).map_err(|error| format!("Kraken {path}: {error}: {text}"))?;
    if let Some(errors) = parsed["error"].as_array()
        && !errors.is_empty()
    {
        let joined: Vec<&str> = errors.iter().filter_map(Value::as_str).collect();
        return Err(format!("Kraken {path}: {}", joined.join(", ")));
    }
    Ok(parsed["result"].clone())
}

fn parse_rest_order(entry: &Value) -> Result<RestOrderInfo, String> {
    let status = entry["status"]
        .as_str()
        .ok_or_else(|| format!("Kraken QueryOrders entry missing status: {entry}"))?
        .to_owned();
    let vol_exec = parse_json_f64(&entry["vol_exec"], "vol_exec").unwrap_or(0.0);
    let close_time_ns = parse_json_f64(&entry["closetm"], "closetm")
        .ok()
        .filter(|&secs| secs > 0.0)
        .map(|secs| (secs * 1_000_000_000.0).round() as Timestamp);
    Ok(RestOrderInfo {
        status,
        vol_exec,
        close_time_ns,
    })
}

fn extract_balance_str(result: &Value, asset: &str) -> Result<String, String> {
    let Some(map) = result.as_object() else {
        return Err(format!("Kraken Balance returned non-object: {result}"));
    };
    match map.get(asset) {
        Some(value) => {
            let text = value
                .as_str()
                .ok_or_else(|| format!("Kraken Balance for {asset} is not a string: {value}"))?;
            text.parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .ok_or_else(|| format!("Kraken Balance for {asset} is not a number: {text:?}"))?;
            Ok(text.to_owned())
        }
        None => Ok("0".to_owned()),
    }
}

fn extract_balance(result: &Value, asset: &str) -> Result<f64, String> {
    let text = extract_balance_str(result, asset)?;
    text.parse::<f64>()
        .map_err(|error| format!("Kraken Balance for {asset}: {error}"))
}

fn parse_json_f64(value: &Value, field: &str) -> Result<f64, String> {
    if let Some(num) = value.as_f64() {
        return Ok(num);
    }
    if let Some(text) = value.as_str() {
        return text
            .parse::<f64>()
            .map_err(|error| format!("Kraken field {field} {text:?}: {error}"));
    }
    Err(format!("Kraken field {field} missing or invalid: {value}"))
}

/// Whether two spellings name the same client ID. Kraken stores it as a 128-bit
/// integer, so it may not echo the dashes and case we sent.
fn same_client_id(a: &str, b: &str) -> bool {
    let digits = |id: &str| id.replace('-', "").to_ascii_lowercase();
    digits(a) == digits(b)
}

fn is_unknown_order(error: &str) -> bool {
    error.contains("Unknown order") || error.contains("Invalid order")
}

fn is_invalid_nonce(error: &str) -> bool {
    error.contains("Invalid nonce")
}
