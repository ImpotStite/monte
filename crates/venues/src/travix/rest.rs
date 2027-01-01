//! Authenticated REST client for Travix wallet-login sessions.
//!
//! Uses `POST /api/v1/auth/nonce` + EIP-191 `personal_sign` +
//! `POST /api/v1/auth/connect` to obtain a Bearer JWT, and attaches
//! `Authorization: Bearer <token>` to order, position, trade, and balance
//! requests.

use super::ApiError;
use super::signing::TravixSigner;
use monte_core::Side;
use monte_execution::RejectReason;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::time::Duration;

const HTTP_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug)]
pub(crate) struct AuthSession {
    pub(crate) token: String,
    #[allow(dead_code)]
    pub(crate) user_id: i64,
}

#[derive(Clone)]
pub(crate) struct RestClient {
    http: reqwest::Client,
    base_url: String,
    origin: String,
}

impl RestClient {
    pub(crate) fn new(base_url: &str) -> Result<Self, String> {
        let base_url = base_url.trim_end_matches('/').to_owned();
        let origin = reqwest::Url::parse(&base_url)
            .map_err(|err| format!("invalid Travix REST URL {base_url:?}: {err}"))?
            .origin()
            .ascii_serialization();
        let http = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .map_err(|err| format!("Travix HTTP client: {err}"))?;
        Ok(Self {
            http,
            base_url,
            origin,
        })
    }

    pub(crate) async fn login(&self, signer: &TravixSigner) -> Result<AuthSession, String> {
        let address = signer.address_hex();
        let nonce_url = format!("{}/api/v1/auth/nonce", self.base_url);
        let nonce_http = self
            .http
            .post(&nonce_url)
            .json(&serde_json::json!({ "address": address }))
            .send()
            .await
            .map_err(|err| format!("Travix auth/nonce: {}", err.without_url()))?;
        let nonce_status = nonce_http.status();
        let nonce_body = nonce_http
            .text()
            .await
            .map_err(|err| format!("Travix auth/nonce body: {err}"))?;
        if !nonce_status.is_success() {
            return Err(format!(
                "Travix auth/nonce HTTP {nonce_status}: {nonce_body}"
            ));
        }
        let nonce_resp: NonceResponse = serde_json::from_str(&nonce_body)
            .map_err(|err| format!("Travix auth/nonce JSON: {err}"))?;
        check_error("auth/nonce", nonce_resp.error.as_ref())?;
        let nonce = nonce_resp
            .nonce
            .filter(|n| !n.is_empty())
            .ok_or_else(|| "Travix auth/nonce returned empty nonce".to_string())?;

        let message = signer.login_message(&self.origin, &nonce)?;
        let signature = signer.personal_sign(&message)?;

        let connect_url = format!("{}/api/v1/auth/connect", self.base_url);
        let connect_http = self
            .http
            .post(&connect_url)
            .json(&serde_json::json!({
                "address": address,
                "signature": signature,
                "nonce": nonce,
                "message": message,
                "pub_key": "",
            }))
            .send()
            .await
            .map_err(|err| format!("Travix auth/connect: {}", err.without_url()))?;
        let connect_status = connect_http.status();
        let connect_body = connect_http
            .text()
            .await
            .map_err(|err| format!("Travix auth/connect body: {err}"))?;
        if !connect_status.is_success() {
            return Err(format!(
                "Travix auth/connect HTTP {connect_status}: {connect_body}"
            ));
        }
        let connect_resp: ConnectResponse = serde_json::from_str(&connect_body)
            .map_err(|err| format!("Travix auth/connect JSON: {err}"))?;
        check_error("auth/connect", connect_resp.error.as_ref())?;

        let token = connect_resp
            .token
            .filter(|t| !t.is_empty())
            .ok_or_else(|| "Travix auth/connect returned empty token".to_string())?;
        let user_id = connect_resp
            .user_id
            .and_then(|v| value_to_i64(&v))
            .ok_or_else(|| "Travix auth/connect returned missing user_id".to_string())?;

        Ok(AuthSession { token, user_id })
    }

    pub(crate) async fn place_order(
        &self,
        token: &str,
        request: &PlaceOrderBody,
    ) -> Result<Result<OrderAck, RejectReason>, String> {
        let url = format!("{}/api/v1/order", self.base_url);
        let resp = self
            .http
            .post(&url)
            .bearer_auth(token)
            .json(request)
            .send()
            .await
            .map_err(|err| format!("Travix POST /api/v1/order: {}", err.without_url()))?;
        let status = resp.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            // The status alone settles the submit even if reading the body fails.
            return Ok(Err(RejectReason::Reconnecting(
                "Travix submit refused (HTTP 401)".to_owned(),
            )));
        }
        let body = resp
            .text()
            .await
            .map_err(|err| format!("Travix POST /api/v1/order body: {err}"))?;
        parse_order_response("POST /api/v1/order", status, &body)
    }

    pub(crate) async fn cancel_order(
        &self,
        token: &str,
        order_id: &str,
        contract_pair_id: i64,
    ) -> Result<Result<OrderAck, RejectReason>, String> {
        let url = format!(
            "{}/api/v1/order/{order_id}?contract_pair_id={contract_pair_id}",
            self.base_url
        );
        let resp = self
            .http
            .delete(&url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|err| {
                format!(
                    "Travix DELETE /api/v1/order/{order_id}: {}",
                    err.without_url()
                )
            })?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|err| format!("Travix DELETE /api/v1/order body: {err}"))?;
        parse_order_response("DELETE /api/v1/order", status, &body)
    }

    async fn get_text(
        &self,
        path_and_query: &str,
        context: &str,
        token: &str,
    ) -> Result<String, String> {
        let url = format!("{}{path_and_query}", self.base_url);
        let resp = self
            .http
            .get(&url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|err| format!("Travix {context}: {}", err.without_url()))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|err| format!("Travix {context} body: {err}"))?;
        if !status.is_success() {
            return Err(format!("Travix {context} HTTP {status}: {text}"));
        }
        Ok(text)
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        path_and_query: &str,
        context: &str,
        token: &str,
    ) -> Result<T, String> {
        let text = self.get_text(path_and_query, context, token).await?;
        serde_json::from_str(&text).map_err(|err| format!("Travix {context} JSON: {err}"))
    }

    /// List open orders across all markets (when `pair_name` is `None`) or for
    /// one market, paginating up to 20 pages of 100.
    pub(crate) async fn open_orders(
        &self,
        token: &str,
        pair_name: Option<&str>,
    ) -> Result<Vec<OpenOrderRecord>, String> {
        let mut all = Vec::new();
        for page in 1..=20u32 {
            let mut path = format!("/api/v1/order?limit=100&page={page}");
            if let Some(pair) = pair_name {
                path.push_str(&format!("&pair_name={pair}"));
            }
            let parsed: OpenOrdersResponse =
                self.get_json(&path, "GET /api/v1/order", token).await?;
            check_error("GET /api/v1/order", parsed.error.as_ref())?;
            let count = parsed.orders.len();
            all.extend(parsed.orders);
            if count < 100 {
                return Ok(all);
            }
        }
        Err("Travix GET /api/v1/order exceeded 20-page (2000-order) pagination limit".to_string())
    }

    /// Recent terminal evidence only. Failure to find an order on this page
    /// says nothing about whether it was placed or how it ended.
    pub(super) async fn order_history(
        &self,
        token: &str,
        pair: &str,
    ) -> Result<Vec<super::orders::WsOrderUpdate>, String> {
        #[derive(Deserialize)]
        struct History {
            error: Option<ApiError>,
            orders: Vec<super::orders::WsOrderUpdate>,
        }
        let path = format!("/api/v1/order/history?pair_name={pair}&limit=100");
        let history: History = self
            .get_json(&path, "GET /api/v1/order/history", token)
            .await?;
        check_error("GET /api/v1/order/history", history.error.as_ref())?;
        Ok(history.orders)
    }

    pub(crate) async fn recent_trades(
        &self,
        token: &str,
        pair_name: &str,
        limit: u32,
    ) -> Result<Vec<UserTradeRecord>, String> {
        let path = format!("/api/v1/order/trades?pair_name={pair_name}&limit={limit}");
        let parsed: UserTradesResponse = self
            .get_json(&path, "GET /api/v1/order/trades", token)
            .await?;
        check_error("GET /api/v1/order/trades", parsed.error.as_ref())?;
        Ok(parsed.trades)
    }

    pub(crate) async fn positions(&self, token: &str) -> Result<Vec<PositionRecord>, String> {
        let parsed: PositionsResponse = self
            .get_json("/api/v1/position", "GET /api/v1/position", token)
            .await?;
        check_error("GET /api/v1/position", parsed.error.as_ref())?;
        Ok(parsed.positions)
    }

    pub(crate) async fn balances(&self, token: &str) -> Result<Vec<BalanceRecord>, String> {
        let text = self
            .get_text(
                "/api/v1/account/balance",
                "GET /api/v1/account/balance",
                token,
            )
            .await?;
        // Balance endpoint returns either an object `{ balances: [...] }` or a bare array.
        if let Ok(list) = serde_json::from_str::<Vec<BalanceRecord>>(&text) {
            return Ok(list);
        }
        let parsed: BalancesResponse = serde_json::from_str(&text)
            .map_err(|err| format!("Travix GET /api/v1/account/balance JSON: {err}"))?;
        check_error("GET /api/v1/account/balance", parsed.error.as_ref())?;
        Ok(parsed.balances)
    }
}

fn check_error(context: &str, error: Option<&ApiError>) -> Result<(), String> {
    if let Some(err) = error
        && !err.is_ok()
    {
        return Err(format!(
            "Travix {context} error {}: {}",
            err.code, err.message
        ));
    }
    Ok(())
}

fn is_auth_error(code: i64, message: &str) -> bool {
    if matches!(code, 401 | 4001 | 4002 | 4004) {
        return true;
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("unauthorized")
        || lower.contains("token expired")
        || lower.contains("invalid token")
        || lower.contains("jwt")
}

fn parse_order_response(
    context: &str,
    status: reqwest::StatusCode,
    body: &str,
) -> Result<Result<OrderAck, RejectReason>, String> {
    if status.is_server_error() {
        return Err(format!("Travix {context} HTTP {status}: outcome unknown"));
    }
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Ok(Err(RejectReason::RateLimited(format!(
            "Travix {context} HTTP 429: {body}"
        ))));
    }
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(format!("Travix {context} HTTP 401 unauthorized: {body}"));
    }
    if let Ok(parsed) = serde_json::from_str::<OrderAckResponse>(body) {
        if let Some(err) = parsed.error.as_ref()
            && !err.is_ok()
        {
            if is_auth_error(err.code, &err.message) {
                let message = format!("Travix {context} auth error {}: {}", err.code, err.message);
                if context.starts_with("POST ") {
                    return Ok(Err(RejectReason::Reconnecting(message)));
                }
                return Err(message);
            }
            return Ok(Err(classify_reject(err.code, &err.message)));
        }
        if status.is_success() {
            let order_id = parsed
                .order_id
                .map(|v| value_to_string(&v))
                .unwrap_or_default();
            if context.starts_with("POST ") && order_id.is_empty() {
                return Err(format!(
                    "Travix {context} HTTP {status} returned empty order_id: {body}"
                ));
            }
            return Ok(Ok(OrderAck { order_id }));
        }
    }
    if status.is_client_error() {
        return Ok(Err(classify_reject(status.as_u16() as i64, body)));
    }
    Err(format!("Travix {context} HTTP {status}: {body}"))
}

/// Map Travix error codes and rejection messages onto specific `RejectReason`
/// variants so strategy reject policies respond accurately.
pub(crate) fn classify_reject(code: i64, message: &str) -> RejectReason {
    let lower = message.to_ascii_lowercase();
    if code == 429 || lower.contains("rate limit") || lower.contains("too many request") {
        return RejectReason::RateLimited(format!("code {code}: {message}"));
    }
    if lower.contains("post only")
        || lower.contains("post-only")
        || lower.contains("post_only")
        || lower.contains("would cross")
        || lower.contains("immediately match")
        || lower.contains("maker only")
    {
        return RejectReason::PostOnlyWouldCross(format!("code {code}: {message}"));
    }
    if lower.contains("already filled") || lower.contains("order filled") {
        return RejectReason::OrderAlreadyFilled;
    }
    if lower.contains("not found")
        || lower.contains("does not exist")
        || lower.contains("not live")
        || lower.contains("already cancel")
        || lower.contains("not open")
        || lower.contains("unknown order")
    {
        return RejectReason::OrderNotLive(format!("code {code}: {message}"));
    }
    if lower.contains("min notional")
        || lower.contains("minimum notional")
        || lower.contains("min_notional")
        || lower.contains("order value")
    {
        return RejectReason::BelowMinimumValue(format!("code {code}: {message}"));
    }
    if lower.contains("price tick")
        || lower.contains("price_tick")
        || lower.contains("invalid price")
        || lower.contains("price step")
    {
        return RejectReason::InvalidPrice(format!("code {code}: {message}"));
    }
    if lower.contains("quantity step")
        || lower.contains("quantity_step")
        || lower.contains("min_quantity")
        || lower.contains("max_quantity")
        || lower.contains("invalid quantity")
        || lower.contains("invalid size")
    {
        return RejectReason::InvalidSize(format!("code {code}: {message}"));
    }
    RejectReason::VenueError(format!("code {code}: {message}"))
}

/// Travix `POST /api/v1/order` JSON body (snake_case as expected by gateway).
#[derive(Clone, Debug, Serialize)]
pub(crate) struct PlaceOrderBody {
    pub(crate) pair_name: String,
    /// `1` = buy/long, `2` = sell/short.
    pub(crate) side: u8,
    pub(crate) is_market: bool,
    pub(crate) price: String,
    pub(crate) quantity: String,
    pub(crate) lever: u32,
    /// `1` = isolated, `2` = cross.
    pub(crate) margin_type: u8,
    /// `1` = GTC, `2` = IOC, `3` = FOK, `4` = Post-Only.
    pub(crate) time_in_force: u8,
    pub(crate) idempotency_key: String,
    pub(crate) client_order_id: String,
    pub(crate) reduce_only: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct OrderAck {
    pub(crate) order_id: String,
}

#[derive(Debug, Deserialize)]
struct NonceResponse {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default)]
    nonce: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConnectResponse {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default, alias = "userId")]
    user_id: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct OrderAckResponse {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default, alias = "orderId")]
    order_id: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct OpenOrdersResponse {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default)]
    orders: Vec<OpenOrderRecord>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct OpenOrderRecord {
    #[serde(alias = "orderId")]
    pub(crate) order_id: serde_json::Value,
    #[serde(default, alias = "clientOrderId")]
    pub(crate) client_order_id: Option<String>,
    #[serde(default, alias = "pairName")]
    pub(crate) pair_name: String,
    #[serde(default, alias = "contractPairId", alias = "pairId", alias = "pair_id")]
    pub(crate) contract_pair_id: Option<i64>,
    #[serde(
        default,
        alias = "filled_qty",
        alias = "filledQty",
        alias = "filledQuantity"
    )]
    pub(crate) filled_quantity: Option<String>,
}

impl OpenOrderRecord {
    pub(crate) fn order_id_str(&self) -> String {
        value_to_string(&self.order_id)
    }
}

#[derive(Debug, Deserialize)]
struct UserTradesResponse {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default)]
    trades: Vec<UserTradeRecord>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct UserTradeRecord {
    // Separate fields, not aliases: serde rejects a record that carries two
    // names for one field.
    #[serde(default, alias = "matchId")]
    match_id: Option<serde_json::Value>,
    #[serde(default, alias = "tradeId")]
    trade_id: Option<serde_json::Value>,
    #[serde(default)]
    id: Option<serde_json::Value>,
    #[serde(default, alias = "orderId")]
    pub(crate) order_id: Option<serde_json::Value>,
    #[serde(default, alias = "clientOrderId")]
    pub(crate) client_order_id: Option<String>,
    #[serde(default, alias = "pairName")]
    pub(crate) pair_name: String,
    #[serde(default)]
    pub(crate) price: String,
    #[serde(default, alias = "qty")]
    pub(crate) quantity: String,
    // Live trades carry both `fee` and `actual_fee`.
    #[serde(default)]
    fee: Option<String>,
    #[serde(default, alias = "actualFee")]
    pub(crate) actual_fee: Option<String>,
    #[serde(default, alias = "actualRebate")]
    pub(crate) actual_rebate: Option<String>,
    #[serde(default, alias = "feeBalanceDelta")]
    pub(crate) fee_balance_delta: Option<String>,
    #[serde(default, alias = "isMaker")]
    pub(crate) is_maker: Option<bool>,
    #[serde(default, alias = "createdAt", alias = "time")]
    pub(crate) created_at: Option<serde_json::Value>,
}

impl UserTradeRecord {
    /// The venue's ID for this trade: `match_id` on the live API, or the first
    /// other name with a usable value. Empty when there is none.
    pub(crate) fn trade_id_str(&self) -> String {
        [&self.match_id, &self.trade_id, &self.id]
            .into_iter()
            .flatten()
            .map(value_to_string)
            .find(|id| !id.is_empty())
            .unwrap_or_default()
    }

    /// Identifies one order's side of a trade, for deduplication. A match has
    /// two sides, so if two of our own orders trade with each other, both
    /// records could carry the same `match_id`.
    pub(crate) fn dedupe_key(&self) -> Result<String, String> {
        let trade_id = self.trade_id_str();
        let order_id = self.order_id_str();
        if trade_id.is_empty() {
            return Err(format!(
                "Travix trade on order {order_id:?} has no usable trade ID"
            ));
        }
        Ok(format!("{order_id}:{trade_id}"))
    }

    pub(crate) fn order_id_str(&self) -> String {
        self.order_id
            .as_ref()
            .map(value_to_string)
            .unwrap_or_default()
    }

    pub(crate) fn created_at_ms(&self) -> Option<u64> {
        self.created_at
            .as_ref()
            .and_then(value_to_i64)
            .and_then(|v| u64::try_from(v).ok())
    }

    /// Net fee in quote units (positive = paid, negative = maker rebate).
    pub(crate) fn net_fee_quote(&self) -> f64 {
        let fee = self
            .actual_fee
            .as_deref()
            .or(self.fee.as_deref())
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        let rebate = self
            .actual_rebate
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        if fee != 0.0 || rebate != 0.0 {
            return fee - rebate;
        }
        // Fallback: `fee_balance_delta` is negative when fee is deducted and
        // positive when rebated.
        self.fee_balance_delta
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .map_or(0.0, |delta| -delta)
    }
}

#[derive(Debug, Deserialize)]
struct PositionsResponse {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default)]
    positions: Vec<PositionRecord>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct PositionRecord {
    #[serde(default, alias = "pairName")]
    pub(crate) pair_name: String,
    #[serde(default)]
    pub(crate) side: serde_json::Value,
    #[serde(default, alias = "size")]
    pub(crate) quantity: String,
}

impl PositionRecord {
    /// Signed base quantity: positive for long (side 1 / "long" / "buy"),
    /// negative for short (side 2 / "short" / "sell").
    pub(crate) fn signed_quantity(&self) -> Result<f64, String> {
        let qty: f64 = self
            .quantity
            .trim()
            .parse()
            .map_err(|_| format!("invalid Travix position quantity {:?}", self.quantity))?;
        if !qty.is_finite() {
            return Err(format!("non-finite Travix position quantity {qty}"));
        }
        if qty == 0.0 {
            return Ok(0.0);
        }
        match parse_side(&self.side) {
            Some(Side::Buy) => Ok(qty.abs()),
            Some(Side::Sell) => Ok(-qty.abs()),
            None => Err(format!("unknown Travix position side {:?}", self.side)),
        }
    }
}

#[derive(Debug, Deserialize)]
struct BalancesResponse {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default, alias = "list", alias = "accounts")]
    balances: Vec<BalanceRecord>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct BalanceRecord {
    #[serde(default, alias = "coinSymbol", alias = "coin_symbol")]
    pub(crate) symbol: String,
    #[serde(default)]
    pub(crate) balance: String,
    #[serde(default, alias = "availableBalance", alias = "available")]
    pub(crate) available_balance: String,
}

pub(crate) fn parse_side(value: &serde_json::Value) -> Option<Side> {
    if let Some(n) = value.as_i64() {
        return match n {
            1 => Some(Side::Buy),
            2 => Some(Side::Sell),
            _ => None,
        };
    }
    if let Some(s) = value.as_str() {
        let upper = s.trim().to_ascii_uppercase();
        if let Ok(n) = upper.parse::<i64>() {
            return match n {
                1 => Some(Side::Buy),
                2 => Some(Side::Sell),
                _ => None,
            };
        }
        let stripped = upper
            .strip_prefix("TRADING_SIDE_")
            .or_else(|| upper.strip_prefix("POSITION_SIDE_"))
            .unwrap_or(&upper);
        return match stripped {
            "BUY" | "LONG" => Some(Side::Buy),
            "SELL" | "SHORT" => Some(Side::Sell),
            _ => None,
        };
    }
    None
}

pub(crate) fn value_to_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

pub(crate) fn value_to_i64(value: &serde_json::Value) -> Option<i64> {
    match value {
        serde_json::Value::Number(n) => n.as_i64(),
        serde_json::Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

/// Net signed base position across all position records for `pair_name`.
pub(crate) fn net_position_for_pair(
    positions: &[PositionRecord],
    pair_name: &str,
) -> Result<f64, String> {
    let mut net = 0.0;
    for pos in positions {
        if pos.pair_name.eq_ignore_ascii_case(pair_name) {
            net += pos.signed_quantity()?;
        }
    }
    Ok(net)
}

/// Fetch Travix USDC deposited collateral and signed market position in a
/// single login session for `BalanceReader`.
pub(crate) fn read_wallet_balances(
    rest_url: &str,
    pair_name: &str,
    instrument: &str,
    private_key_hex: &str,
) -> Result<Vec<crate::wallet_balances::WalletBalance>, crate::evm::EvmError> {
    let signer =
        TravixSigner::from_private_key_hex(private_key_hex).map_err(crate::evm::EvmError::new)?;
    let rest = RestClient::new(rest_url).map_err(crate::evm::EvmError::new)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| crate::evm::EvmError::new(format!("Travix tokio runtime: {err}")))?;
    runtime.block_on(async {
        let session = rest
            .login(&signer)
            .await
            .map_err(crate::evm::EvmError::new)?;
        let balances = rest
            .balances(&session.token)
            .await
            .map_err(crate::evm::EvmError::new)?;
        let positions = rest
            .positions(&session.token)
            .await
            .map_err(crate::evm::EvmError::new)?;
        format_wallet_balances(&balances, &positions, pair_name, instrument)
            .map_err(crate::evm::EvmError::new)
    })
}

pub(crate) fn format_wallet_balances(
    balances: &[BalanceRecord],
    positions: &[PositionRecord],
    pair_name: &str,
    instrument: &str,
) -> Result<Vec<crate::wallet_balances::WalletBalance>, String> {
    let mut collateral = 0.0;
    let mut collateral_asset = "USDC".to_owned();
    for bal in balances {
        let sym = if bal.symbol.is_empty() {
            "USDC".to_owned()
        } else {
            bal.symbol.to_ascii_uppercase()
        };
        if sym == "USDC" {
            let amount = bal
                .balance
                .parse::<f64>()
                .or_else(|_| bal.available_balance.parse::<f64>())
                .unwrap_or(0.0);
            if amount.is_finite() {
                collateral += amount;
                collateral_asset = sym;
            }
        }
    }
    let position = net_position_for_pair(positions, pair_name)?;
    Ok(vec![
        crate::wallet_balances::WalletBalance {
            asset: collateral_asset,
            amount: collateral.to_string(),
            kind: "deposited collateral".into(),
        },
        crate::wallet_balances::WalletBalance {
            asset: instrument.to_owned(),
            amount: position.to_string(),
            kind: "position".into(),
        },
    ])
}

/// Only `order_id` matters, so the other fields may have any type.
#[test]
fn order_ack_reads_only_the_order_id() {
    for body in [
        r#"{"error":{"code":1,"message":"","details":{}},"order_id":"7","client_order_id":"","status":"CANCELED"}"#,
        r#"{"order_id":"7","client_order_id":null,"status":0}"#,
    ] {
        let ack = parse_order_response("POST /api/v1/order", reqwest::StatusCode::OK, body);
        assert_eq!(ack.unwrap().unwrap().order_id, "7");
    }
}

#[test]
fn server_error_with_a_json_error_requires_recovery() {
    let body = r#"{"error":{"code":500,"message":"unavailable"}}"#;
    assert!(
        parse_order_response("POST /api/v1/order", reqwest::StatusCode::BAD_GATEWAY, body).is_err()
    );
}
