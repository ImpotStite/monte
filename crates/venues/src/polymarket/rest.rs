//! Authenticated Polymarket CLOB REST client (L2 HMAC-SHA256) and response
//! classification.

use super::signing::{
    PolymarketApiCredentials, PolymarketSignatureType, PostOrderBody, decimal_u256_to_word,
    l2_headers,
};
use super::units::{TickRounding, parse_raw_atoms};
use super::{MarketDefinition, MarketId, fetch_definitions};
use crate::market_rest::get_json;
use bigdecimal::{BigDecimal, RoundingMode};
use monte_execution::RejectReason;
use num_traits::ToPrimitive;
use reqwest::{Client, Method, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const REST_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_PAGINATION_PAGES: usize = 50;

/// Deserialize a JSON field that may be missing OR explicitly `null` (common in
/// Go-backed APIs for nil slices/maps/strings) as `T::default()`.
pub(crate) fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Validated market metadata fetched at startup from Polymarket's CLOB REST API.
#[derive(Clone, Debug)]
pub struct PolymarketMarketInfo {
    pub definition: MarketDefinition,
    pub rounding: TickRounding,
    pub min_order_size: f64,
}

/// What a market charges its takers: `fd` in `GET /clob-markets/{condition_id}`,
/// missing when it charges nothing. Trades also carry a `fee_rate_bps`, but
/// that is deprecated and not the fee charged.
#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize)]
pub struct TakerFeeCurve {
    #[serde(rename = "r")]
    pub rate: f64,
    #[serde(rename = "e")]
    pub exponent: f64,
}

impl TakerFeeCurve {
    /// The fee on one fill in USDC, to the venue's five decimals. A buy pays
    /// it on top, so it receives every share it bought.
    pub(super) fn fee_quote(&self, price: &str, quantity: &str) -> Option<f64> {
        if self.rate == 0.0 {
            return Some(0.0);
        }
        // Use wire decimals before subtraction so complementary prices
        // cannot land on opposite sides of a rounding tie.
        let p = price.parse::<BigDecimal>().ok()?;
        let quantity = quantity.parse::<BigDecimal>().ok()?;
        let rate = self.rate.to_string().parse::<BigDecimal>().ok()?;
        let base = &p * (BigDecimal::from(1) - &p).max(BigDecimal::default());
        let curve = if self.exponent == 1.0 {
            base
        } else {
            // Preserve support for non-linear exponents, including fractional powers.
            base.to_f64()?
                .powf(self.exponent)
                .to_string()
                .parse::<BigDecimal>()
                .ok()?
        };
        (quantity * rate * curve)
            .with_scale_round(5, RoundingMode::HalfUp)
            .to_f64()
    }
}

#[derive(Deserialize)]
struct ClobMarketFees {
    #[serde(default)]
    fd: Option<TakerFeeCurve>,
}

/// Response from `POST /order`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostOrderResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub success: bool,
    #[serde(default)]
    pub error_msg: Option<String>,
    #[serde(
        rename = "orderID",
        default,
        deserialize_with = "deserialize_null_default"
    )]
    pub order_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub making_amount: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub taking_amount: String,
    #[serde(
        default,
        alias = "transactionsHashes",
        deserialize_with = "deserialize_null_default"
    )]
    pub transaction_hashes: Vec<String>,
    #[serde(
        default,
        alias = "tradeIDs",
        deserialize_with = "deserialize_null_default"
    )]
    pub trade_ids: Vec<String>,
}

/// Response from `DELETE /order`, `DELETE /orders`, or `DELETE /cancel-market-orders`.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct CancelOrdersResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub canceled: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub not_canceled: HashMap<String, String>,
}

/// Open order record from `GET /data/orders` or `GET /data/order/{id}`.
#[derive(Clone, Debug, Deserialize)]
pub struct OpenOrderRecord {
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub market: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub asset_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub original_size: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub size_matched: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub price: String,
    #[serde(default)]
    pub created_at: Option<i64>,
}

/// Maker order leg inside a `TradeRecord` or WS `TradeMessage`.
#[derive(Clone, Debug, Deserialize)]
pub struct MakerOrderRecord {
    pub order_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub asset_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub matched_amount: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub price: String,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

/// Executed trade record from `GET /data/trades`.
#[derive(Clone, Debug, Deserialize)]
pub struct TradeRecord {
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub taker_order_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub market: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub asset_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub size: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub price: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status: String,
    #[serde(default)]
    pub match_time: Option<Value>,
    #[serde(default)]
    pub match_time_micro: Option<String>,
    #[serde(default)]
    pub last_update: Option<Value>,
    #[serde(default)]
    pub trader_side: Option<String>,
    #[serde(default)]
    pub transaction_hash: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub maker_orders: Vec<MakerOrderRecord>,
}

/// Paginated wrapper returned by `GET /data/orders` and `GET /data/trades`.
#[derive(Clone, Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct PaginatedResponse<T> {
    #[serde(default = "Vec::new", deserialize_with = "deserialize_null_default")]
    data: Vec<T>,
    #[serde(default)]
    next_cursor: Option<String>,
}

/// Response from `GET /balance-allowance`.
#[derive(Clone, Debug, Deserialize)]
pub struct BalanceAllowanceResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub balance: String,
}

/// Response from `POST /v1/heartbeats`.
#[derive(Clone, Debug, Deserialize)]
pub struct HeartbeatResponse {
    pub heartbeat_id: String,
}

/// Error from a Polymarket CLOB REST request, preserving HTTP status for
/// reject classification.
#[derive(Clone, Debug)]
pub struct RestError {
    pub status: Option<StatusCode>,
    pub message: String,
}

impl std::fmt::Display for RestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status {
            Some(code) => write!(f, "HTTP {}: {}", code.as_u16(), self.message),
            None => write!(f, "{}", self.message),
        }
    }
}

impl std::error::Error for RestError {}

/// Authenticated Polymarket CLOB REST client.
#[derive(Clone)]
pub struct PolymarketRestClient {
    http: Client,
    base_url: String,
    signer_address: [u8; 20],
    creds: PolymarketApiCredentials,
}

impl PolymarketRestClient {
    pub fn new(
        base_url: &str,
        signer_address: [u8; 20],
        creds: PolymarketApiCredentials,
    ) -> Result<Self, String> {
        let http = Client::builder()
            .timeout(REST_TIMEOUT)
            .tcp_nodelay(true)
            .build()
            .map_err(|e| format!("failed to build Polymarket HTTP client: {e}"))?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            signer_address,
            creds,
        })
    }

    pub fn http(&self) -> &Client {
        &self.http
    }

    /// Resolve and validate the configured instrument and tick size against
    /// Polymarket's live `/book` and `/markets/{condition_id}` endpoints.
    pub async fn fetch_market_info(
        &self,
        token_id: &str,
        expected_instrument: &str,
        expected_tick_size: f64,
    ) -> Result<PolymarketMarketInfo, String> {
        let defs = fetch_definitions(
            &self.http,
            &self.base_url,
            &[MarketId {
                token_id: token_id.to_owned(),
            }],
        )
        .await?;
        let definition = defs
            .into_iter()
            .next()
            .ok_or_else(|| format!("Polymarket returned no definition for token {token_id}"))?;
        if definition.instrument != expected_instrument {
            return Err(format!(
                "Polymarket token {token_id} resolves to {}, not configured instrument {expected_instrument}",
                definition.instrument
            ));
        }
        let rounding = TickRounding::from_tick_str(&definition.tick_size)?;
        if (rounding.tick_size - expected_tick_size).abs() > 1e-12 {
            return Err(format!(
                "Polymarket {} reports tick_size {}, not configured tick_size {expected_tick_size}",
                definition.instrument, rounding.tick_size
            ));
        }
        let min_order_size: f64 = definition.min_order_size.parse().map_err(|e| {
            format!(
                "Polymarket {} invalid min_order_size {:?}: {e}",
                definition.instrument, definition.min_order_size
            )
        })?;
        Ok(PolymarketMarketInfo {
            definition,
            rounding,
            min_order_size,
        })
    }

    pub(super) async fn fetch_taker_fee(
        &self,
        condition_id: &str,
    ) -> Result<TakerFeeCurve, String> {
        let url = format!("{}/clob-markets/{condition_id}", self.base_url);
        let fees: ClobMarketFees = get_json(&self.http, "Polymarket", &url).await?;
        Ok(fees.fd.unwrap_or_default())
    }

    /// `POST /order`
    pub async fn post_order(&self, body: &PostOrderBody) -> Result<PostOrderResponse, RestError> {
        if body.post_only == Some(true) && body.order_type.eq_ignore_ascii_case("FAK") {
            return Err(RestError {
                status: None,
                message: "Polymarket FAK (IOC) order cannot be post_only".to_owned(),
            });
        }
        let serialized = serde_json::to_string(body).map_err(|e| RestError {
            status: None,
            message: format!("failed to serialize POST /order body: {e}"),
        })?;
        self.send_json(Method::POST, "/order", None, Some(serialized))
            .await
    }

    /// `DELETE /order`
    pub async fn cancel_order(&self, order_id: &str) -> Result<CancelOrdersResponse, RestError> {
        let serialized =
            serde_json::to_string(&json!({ "orderID": order_id })).map_err(|e| RestError {
                status: None,
                message: format!("failed to serialize DELETE /order body: {e}"),
            })?;
        self.send_json(Method::DELETE, "/order", None, Some(serialized))
            .await
    }

    /// `DELETE /orders`
    pub async fn cancel_orders(
        &self,
        order_ids: &[String],
    ) -> Result<CancelOrdersResponse, RestError> {
        let serialized = serde_json::to_string(order_ids).map_err(|e| RestError {
            status: None,
            message: format!("failed to serialize DELETE /orders body: {e}"),
        })?;
        self.send_json(Method::DELETE, "/orders", None, Some(serialized))
            .await
    }

    /// `DELETE /cancel-market-orders` scoped to one `(condition_id, token_id)`.
    pub async fn cancel_market_orders(
        &self,
        condition_id: &str,
        token_id: &str,
    ) -> Result<CancelOrdersResponse, RestError> {
        let serialized = serde_json::to_string(&json!({
            "market": condition_id,
            "asset_id": token_id,
        }))
        .map_err(|e| RestError {
            status: None,
            message: format!("failed to serialize DELETE /cancel-market-orders body: {e}"),
        })?;
        self.send_json(
            Method::DELETE,
            "/cancel-market-orders",
            None,
            Some(serialized),
        )
        .await
    }

    /// `GET /data/orders` (all open orders across all markets, paginating cursors).
    pub async fn get_open_orders(
        &self,
        market: Option<&str>,
        asset_id: Option<&str>,
    ) -> Result<Vec<OpenOrderRecord>, RestError> {
        if asset_id.is_some() && market.is_none() {
            return Err(RestError {
                status: None,
                message: "Polymarket GET /data/orders requires market when filtering by asset_id"
                    .to_owned(),
            });
        }
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGINATION_PAGES {
            let mut params: Vec<(&str, String)> = Vec::new();
            if let Some(m) = market {
                params.push(("market", m.to_owned()));
            }
            if let Some(a) = asset_id {
                params.push(("asset_id", a.to_owned()));
            }
            if let Some(ref c) = cursor {
                params.push(("next_cursor", c.clone()));
            }
            let val: Value = self
                .send_json(Method::GET, "/data/orders", Some(&params), None)
                .await?;
            if val.is_null() {
                return Ok(all);
            }
            if val.is_array() {
                let page: Vec<OpenOrderRecord> =
                    serde_json::from_value(val).map_err(|e| RestError {
                        status: None,
                        message: format!("failed to parse /data/orders array: {e}"),
                    })?;
                all.extend(page);
                return Ok(all);
            }
            let page: PaginatedResponse<OpenOrderRecord> =
                serde_json::from_value(val).map_err(|e| RestError {
                    status: None,
                    message: format!("failed to parse /data/orders page: {e}"),
                })?;
            all.extend(page.data);
            match page.next_cursor {
                Some(next) if !next.is_empty() && next != "LTE=" => cursor = Some(next),
                _ => return Ok(all),
            }
        }
        Err(RestError {
            status: None,
            message: format!(
                "GET /data/orders exceeded {MAX_PAGINATION_PAGES}-page pagination limit"
            ),
        })
    }

    /// `GET /data/order/{order_id}`
    pub async fn get_order(&self, order_id: &str) -> Result<Option<OpenOrderRecord>, RestError> {
        let path = format!("/data/order/{order_id}");
        match self
            .send_json::<Value>(Method::GET, &path, None, None)
            .await
        {
            Ok(val) if val.is_null() => Ok(None),
            Ok(val) => serde_json::from_value(val)
                .map(Some)
                .map_err(|e| RestError {
                    status: None,
                    message: format!("failed to parse /data/order/{order_id}: {e}"),
                }),
            Err(err) if err.status == Some(StatusCode::NOT_FOUND) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// `GET /data/trades` filtered by `market` and optional `asset_id` / `after`.
    pub async fn get_trades(
        &self,
        market: Option<&str>,
        asset_id: Option<&str>,
        after_secs: Option<i64>,
    ) -> Result<Vec<TradeRecord>, RestError> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGINATION_PAGES {
            let mut params: Vec<(&str, String)> = Vec::new();
            if let Some(m) = market {
                params.push(("market", m.to_owned()));
            }
            if let Some(a) = asset_id {
                params.push(("asset_id", a.to_owned()));
            }
            if let Some(after) = after_secs {
                params.push(("after", after.to_string()));
            }
            if let Some(ref c) = cursor {
                params.push(("next_cursor", c.clone()));
            }
            let val: Value = self
                .send_json(Method::GET, "/data/trades", Some(&params), None)
                .await?;
            if val.is_null() {
                return Ok(all);
            }
            if val.is_array() {
                let page: Vec<TradeRecord> =
                    serde_json::from_value(val).map_err(|e| RestError {
                        status: None,
                        message: format!("failed to parse /data/trades array: {e}"),
                    })?;
                all.extend(page);
                return Ok(all);
            }
            let page: PaginatedResponse<TradeRecord> =
                serde_json::from_value(val).map_err(|e| RestError {
                    status: None,
                    message: format!("failed to parse /data/trades page: {e}"),
                })?;
            all.extend(page.data);
            match page.next_cursor {
                Some(next) if !next.is_empty() && next != "LTE=" => cursor = Some(next),
                _ => return Ok(all),
            }
        }
        Err(RestError {
            status: None,
            message: format!(
                "GET /data/trades exceeded {MAX_PAGINATION_PAGES}-page pagination limit"
            ),
        })
    }

    /// `GET /balance-allowance` for `COLLATERAL` (USDC/pUSD) or `CONDITIONAL` (outcome shares).
    pub async fn get_balance(
        &self,
        asset_type: &str,
        token_id: Option<&str>,
        signature_type: PolymarketSignatureType,
    ) -> Result<f64, RestError> {
        let asset_type = if token_id.is_some_and(is_v2_position_id) {
            "CONDITIONAL-V2"
        } else {
            asset_type
        };
        let mut params = vec![
            ("asset_type", asset_type.to_owned()),
            ("signature_type", signature_type.as_u8().to_string()),
        ];
        if let Some(id) = token_id {
            params.push(("token_id", id.to_owned()));
        }
        let resp: BalanceAllowanceResponse = self
            .send_json(Method::GET, "/balance-allowance", Some(&params), None)
            .await?;
        parse_raw_atoms(&resp.balance).map_err(|message| RestError {
            status: None,
            message,
        })
    }

    /// `POST /v1/heartbeats`
    pub async fn post_heartbeat(
        &self,
        heartbeat_id: Option<&str>,
    ) -> Result<HeartbeatResponse, RestError> {
        let first = self.send_heartbeat(heartbeat_id.unwrap_or_default()).await;
        match first {
            Err(err) if err.status == Some(StatusCode::BAD_REQUEST) => {
                // A lost response can leave the server one ID ahead. Sign a
                // fresh request with the expected ID, retrying only once.
                let Ok(expected) = serde_json::from_str::<HeartbeatResponse>(&err.message) else {
                    return Err(err);
                };
                self.send_heartbeat(&expected.heartbeat_id).await
            }
            result => result,
        }
    }

    async fn send_heartbeat(&self, id: &str) -> Result<HeartbeatResponse, RestError> {
        let body = json!({ "heartbeat_id": id }).to_string();
        self.send_json(Method::POST, "/v1/heartbeats", None, Some(body))
            .await
    }

    async fn send_json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: Option<&[(&str, String)]>,
        body: Option<String>,
    ) -> Result<T, RestError> {
        let url_str = format!("{}{}", self.base_url, path);
        let mut url = reqwest::Url::parse(&url_str).map_err(|e| RestError {
            status: None,
            message: format!("invalid Polymarket URL {url_str}: {e}"),
        })?;
        if let Some(params) = query {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in params {
                pairs.append_pair(k, v);
            }
        }
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| RestError {
                status: None,
                message: format!("system clock error: {e}"),
            })?
            .as_secs() as i64;
        // L2 HMAC signs the URL path WITHOUT query string (matching rs-clob-client-v2 `request.url().path()`).
        let headers = l2_headers(
            &self.signer_address,
            &self.creds,
            ts,
            method.as_str(),
            url.path(),
            body.as_deref().unwrap_or(""),
        )
        .map_err(|message| RestError {
            status: None,
            message,
        })?;

        let mut req = self.http.request(method, url);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        if let Some(raw_body) = body {
            req = req
                .header("Content-Type", "application/json")
                .body(raw_body);
        }
        let resp = req.send().await.map_err(|e| RestError {
            status: None,
            message: format!("Polymarket HTTP request failed: {e}"),
        })?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| RestError {
            status: Some(status),
            message: format!("failed to read Polymarket HTTP body: {e}"),
        })?;
        if !status.is_success() {
            return Err(RestError {
                status: Some(status),
                message: if path == "/v1/heartbeats" && status == StatusCode::BAD_REQUEST {
                    text
                } else {
                    extract_error_message(&text)
                },
            });
        }
        serde_json::from_str(&text).map_err(|e| RestError {
            status: Some(status),
            message: format!("failed to decode Polymarket JSON response: {e}; body={text}"),
        })
    }
}

/// Whether `token_id` is a Protocol V2 position, by the rule the official SDKs
/// use. Its shares are reported as `CONDITIONAL-V2` and read as zero otherwise.
fn is_v2_position_id(token_id: &str) -> bool {
    decimal_u256_to_word(token_id).is_ok_and(|word| word[19..27] == [0; 8])
}

fn extract_error_message(body: &str) -> String {
    if let Ok(val) = serde_json::from_str::<Value>(body) {
        let code = val
            .get("code")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let msg = ["errorMsg", "error", "message"]
            .into_iter()
            .find_map(|key| {
                val.get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        match (code, msg) {
            (Some(c), Some(m)) if !m.eq_ignore_ascii_case(c) => {
                return format!("{c}: {m}");
            }
            (_, Some(m)) => return m.to_owned(),
            (Some(c), None) => return c.to_owned(),
            (None, None) => {}
        }
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        "empty error response".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Whether an HTTP error response from `POST /order` guarantees the order was
/// not accepted by Polymarket NEX (so it can be rejected directly rather than
/// entering ambiguous-submit disconnect recovery).
///
/// All 4xx responses (including `425 Too Early` during engine restarts) are
/// definitive rejections, as is `503 Service Unavailable` with `post_only_mode`
/// during the post-restart post-only window.
pub fn is_definitive_submit_reject(status: StatusCode, message: &str) -> bool {
    if status.is_client_error() {
        return true;
    }
    if status == StatusCode::SERVICE_UNAVAILABLE {
        // An upstream timeout can also mention a post-only order.
        let lower = message.trim().to_ascii_lowercase();
        return lower == "post_only_mode"
            || lower.starts_with("post_only_mode:")
            || lower == "service temporarily in post-only mode";
    }
    false
}

/// Whether the venue refused a FAK because it found nothing to match. The
/// order filled nothing and is over, as an unmatched IOC is elsewhere.
pub fn is_unmatched_fak(message: &str) -> bool {
    message
        .to_ascii_lowercase()
        .contains("no orders found to match with fak order")
}

/// Map a Polymarket CLOB submit error message (and optional HTTP status) to a
/// specific [`RejectReason`].
pub fn classify_submit_reject(status: Option<StatusCode>, message: &str) -> RejectReason {
    let lower = message.to_ascii_lowercase();
    if status == Some(StatusCode::TOO_MANY_REQUESTS)
        || status == Some(StatusCode::TOO_EARLY)
        || lower.contains("rate limit")
    {
        return RejectReason::RateLimited(message.to_owned());
    }
    // The whole venue is refusing orders that cross, post-only or not.
    if lower.contains("post_only_mode") || lower.contains("post-only mode") {
        return RejectReason::PostOnlyMode(message.to_owned());
    }
    if lower.contains("post-only")
        || lower.contains("post only")
        || lower.contains("crosses book")
        || lower.contains("would cross")
    {
        return RejectReason::PostOnlyWouldCross(message.to_owned());
    }
    if lower.contains("tick size")
        || lower.contains("invalid price")
        || lower.contains("price breaks")
    {
        return RejectReason::InvalidPrice(message.to_owned());
    }
    if lower.contains("minimum notional") || lower.contains("min notional") || lower.contains("$1")
    {
        return RejectReason::BelowMinimumValue(message.to_owned());
    }
    if lower.contains("lower than the minimum")
        || lower.contains("min size")
        || lower.contains("minimum size")
        || lower.contains("invalid size")
        || lower.contains("invalid amounts")
    {
        return RejectReason::InvalidSize(message.to_owned());
    }
    if lower.contains("invalid order")
        || lower.contains("invalid signature")
        || lower.contains("bad signature")
        || lower.contains("order_version_mismatch")
        || lower.contains("duplicate")
    {
        return RejectReason::InvalidOrder(message.to_owned());
    }
    RejectReason::VenueError(message.to_owned())
}

/// Map a Polymarket CLOB cancel error message (and optional HTTP status) to a
/// specific [`RejectReason`].
pub fn classify_cancel_reject(status: Option<StatusCode>, message: &str) -> RejectReason {
    let lower = message.to_ascii_lowercase();
    if status == Some(StatusCode::TOO_MANY_REQUESTS)
        || status == Some(StatusCode::TOO_EARLY)
        || lower.contains("rate limit")
    {
        return RejectReason::RateLimited(message.to_owned());
    }
    if lower.contains("already matched") || lower.contains("already filled") {
        return RejectReason::OrderAlreadyFilled;
    }
    if lower.contains("already canceled")
        || lower.contains("already cancelled")
        || lower.contains("not found")
        || lower.contains("no longer live")
        || lower.contains("not live")
        || lower.contains("invalid order id")
    {
        return RejectReason::OrderNotLive(message.to_owned());
    }
    RejectReason::VenueError(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn complementary_prices_round_the_same_half_unit_fee_up() {
        let fee = TakerFeeCurve {
            rate: 0.05,
            exponent: 1.0,
        };
        for price in ["0.23", "0.77"] {
            assert_eq!(fee.fee_quote(price, "5"), Some(0.04428));
        }
    }

    #[test]
    fn classifies_polymarket_submit_and_cancel_rejects() {
        assert!(matches!(
            classify_submit_reject(Some(StatusCode::TOO_MANY_REQUESTS), "slow down"),
            RejectReason::RateLimited(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(StatusCode::TOO_EARLY), "matching engine restarting"),
            RejectReason::RateLimited(_)
        ));
        for message in [
            "post_only_mode",
            "post_only_mode: crossing orders rejected",
            "Service temporarily in post-only mode",
        ] {
            assert!(matches!(
                classify_submit_reject(Some(StatusCode::SERVICE_UNAVAILABLE), message),
                RejectReason::PostOnlyMode(_)
            ));
        }
        assert!(is_definitive_submit_reject(
            StatusCode::SERVICE_UNAVAILABLE,
            &extract_error_message(
                r#"{"code":"post_only_mode","message":"Engine is in post_only_mode"}"#
            )
        ));
        for message in [
            "upstream_timeout: timed out processing post-only order",
            "service unavailable outside post only mode",
            "unknown error checking post_only_mode",
        ] {
            assert!(!is_definitive_submit_reject(
                StatusCode::SERVICE_UNAVAILABLE,
                message
            ));
        }
        assert!(is_definitive_submit_reject(
            StatusCode::TOO_EARLY,
            "matching engine restarting"
        ));
        assert!(is_definitive_submit_reject(
            StatusCode::SERVICE_UNAVAILABLE,
            "post_only_mode"
        ));
        assert!(is_definitive_submit_reject(
            StatusCode::SERVICE_UNAVAILABLE,
            "Service temporarily in post-only mode"
        ));
        assert!(!is_definitive_submit_reject(
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream unavailable"
        ));
        assert!(!is_definitive_submit_reject(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not process order"
        ));
        assert_eq!(
            extract_error_message(r#"{"code":"post_only_mode","message":"Service unavailable"}"#),
            "post_only_mode: Service unavailable"
        );
        assert!(is_definitive_submit_reject(
            StatusCode::SERVICE_UNAVAILABLE,
            &extract_error_message(r#"{"code":"post_only_mode","message":"Service unavailable"}"#)
        ));
        assert!(matches!(
            classify_cancel_reject(Some(StatusCode::TOO_EARLY), "matching engine restarting"),
            RejectReason::RateLimited(_)
        ));
        assert!(matches!(
            classify_submit_reject(
                Some(StatusCode::BAD_REQUEST),
                "invalid post-only order: order crosses book"
            ),
            RejectReason::PostOnlyWouldCross(_)
        ));
        assert!(matches!(
            classify_submit_reject(
                Some(StatusCode::BAD_REQUEST),
                "price breaks minimum tick size"
            ),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            classify_submit_reject(
                Some(StatusCode::BAD_REQUEST),
                "order size lower than the minimum: 5"
            ),
            RejectReason::InvalidSize(_)
        ));
        assert!(matches!(
            classify_submit_reject(
                Some(StatusCode::BAD_REQUEST),
                "invalid amount for a marketable BUY order ($0.50), min size: $1"
            ),
            RejectReason::BelowMinimumValue(_)
        ));
        assert!(matches!(
            classify_submit_reject(
                Some(StatusCode::BAD_REQUEST),
                "not enough balance / allowance"
            ),
            RejectReason::VenueError(_)
        ));
        assert!(matches!(
            classify_cancel_reject(Some(StatusCode::BAD_REQUEST), "order already matched"),
            RejectReason::OrderAlreadyFilled
        ));
        assert!(matches!(
            classify_cancel_reject(Some(StatusCode::BAD_REQUEST), "order already canceled"),
            RejectReason::OrderNotLive(_)
        ));
    }

    #[test]
    fn deserializes_go_style_null_fields_as_defaults() {
        let post: PostOrderResponse = serde_json::from_str(
            r#"{"success":true,"errorMsg":null,"orderID":"0x1","status":"live","makingAmount":null,"takingAmount":null,"transactionsHashes":null,"tradeIDs":null}"#,
        )
        .unwrap();
        assert!(post.success);
        assert_eq!(post.order_id, "0x1");
        assert!(post.transaction_hashes.is_empty());
        assert!(post.trade_ids.is_empty());

        let cancel: CancelOrdersResponse =
            serde_json::from_str(r#"{"canceled":null,"not_canceled":null}"#).unwrap();
        assert!(cancel.canceled.is_empty());
        assert!(cancel.not_canceled.is_empty());

        let page: PaginatedResponse<OpenOrderRecord> =
            serde_json::from_str(r#"{"data":null,"next_cursor":"LTE="}"#).unwrap();
        assert!(page.data.is_empty());

        let trade: TradeRecord = serde_json::from_str(
            r#"{"id":"t1","taker_order_id":null,"market":"0xm","asset_id":"1","side":"BUY","size":"5","price":"0.5","status":"MATCHED","maker_orders":null}"#,
        )
        .unwrap();
        assert!(trade.taker_order_id.is_empty());
        assert!(trade.maker_orders.is_empty());
    }
}
