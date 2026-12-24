//! Based REST client for startup checks, order submission/cancel/modify,
//! resting-order cleanup, balance/position reads, listenKey lifecycle,
//! dead-man switch (`countdownCancelAll`), and reconnect recovery.

use super::super::orders::{RestCallResult, RestOrderStatus, RestTrade};
use super::super::signing::BasedSigner;
use super::super::units::OrderUnits;
use super::super::{
    Category, ExchangeInfo, MarketDefinition, exchange_info_url, resolve_trading_symbol,
};
use crate::binance::{parse_perp_position_amt, parse_spot_asset_total};
use crate::worker::now_timestamp_ns;
use serde_json::Value;
use std::sync::Arc;
use crate::binance_compat::ServerClock;
use std::time::Duration;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const DEAD_MAN_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;
/// Based caps `userTrades` / `allOrders` at 500 rows per page (`docs.based.trade/differences`).
const USER_TRADES_PAGE_LIMIT: usize = 500;
const USER_TRADES_MAX_PAGES: usize = 20;

#[derive(Clone)]
pub(super) struct Rest {
    client: reqwest::Client,
    base_url: String,
    category: Category,
    symbol: String,
    signer: Arc<BasedSigner>,
    clock: Arc<ServerClock>,
}

impl Rest {
    pub(super) fn new(
        base_url: &str,
        category: Category,
        symbol: String,
        signer: BasedSigner,
    ) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| format!("Based HTTP client: {e}"))?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_owned(),
            category,
            symbol,
            signer: Arc::new(signer),
            clock: Arc::new(ServerClock::default()),
        })
    }

    pub(super) fn symbol(&self) -> &str {
        &self.symbol
    }

    pub(super) fn adjusted_now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    pub(super) async fn sync_server_time(&self) -> Result<i64, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/time",
            Category::Perp => "/fapi/v1/time",
        };
        self.clock
            .sync(&self.client, "Based", &self.base_url, path)
            .await
    }

    /// Fetch `exchangeInfo` and verify `symbol` is listed and `TRADING`.
    pub(super) async fn fetch_definition(&self) -> Result<MarketDefinition, String> {
        let url = exchange_info_url(&self.base_url, self.category, &self.symbol);
        let resp = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("Based exchangeInfo: {}", e.without_url()))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Based exchangeInfo body: {e}"))?;
        if !status.is_success() {
            return Err(format!("Based exchangeInfo refused ({status}): {text}"));
        }
        let info: ExchangeInfo =
            serde_json::from_str(&text).map_err(|e| format!("Based exchangeInfo JSON: {e}"))?;
        resolve_trading_symbol(&info, self.category, &self.symbol)
    }

    /// Verify One-way position mode (`dualSidePosition == false`).
    pub(super) async fn check_perp_one_way_mode(&self) -> Result<(), String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/fapi/v1/positionSide/dual", &[])
            .await?;
        let dual = json["dualSidePosition"]
            .as_bool()
            .ok_or_else(|| format!("Based positionSide/dual missing dualSidePosition: {json}"))?;
        if dual {
            return Err(
                "Based account is in Hedge mode (dualSidePosition=true); One-way mode is required"
                    .to_owned(),
            );
        }
        Ok(())
    }

    /// Set initial leverage cap for `symbol` (`POST /fapi/v1/leverage`).
    pub(super) async fn set_perp_leverage(&self, leverage: u32) -> Result<(), String> {
        let params = [
            ("symbol", self.symbol.clone()),
            ("leverage", leverage.to_string()),
        ];
        self.signed_request(reqwest::Method::POST, "/fapi/v1/leverage", &params)
            .await?;
        Ok(())
    }

    /// Arm or disarm the per-symbol server-side dead-man switch
    /// (`POST /fapi/v1/countdownCancelAll`). `countdown_ms = 0` disarms it.
    pub(super) async fn countdown_cancel_all(&self, countdown_ms: u64) -> Result<(), String> {
        if self.category != Category::Perp {
            return Ok(());
        }
        let params = [
            ("symbol", self.symbol.clone()),
            ("countdownTime", countdown_ms.to_string()),
        ];
        self.signed_request_with_timeout(
            reqwest::Method::POST,
            "/fapi/v1/countdownCancelAll",
            &params,
            DEAD_MAN_TIMEOUT,
        )
        .await
        .map(|_| ())
    }

    /// Submit one order (`POST /fapi/v1/order` or `/api/v3/order`), returning
    /// `(send_start_ts, send_done_ts, RestCallResult)`.
    pub(super) async fn place_order(
        &self,
        params: &[(&str, String)],
    ) -> (u64, u64, RestCallResult) {
        let path = match self.category {
            Category::Spot => "/api/v3/order",
            Category::Perp => "/fapi/v1/order",
        };
        self.timed_signed_call(reqwest::Method::POST, path, params)
            .await
    }

    /// Cancel one order (`DELETE /fapi/v1/order` or `/api/v3/order`).
    pub(super) async fn cancel_order(
        &self,
        params: &[(&str, String)],
    ) -> (u64, u64, RestCallResult) {
        let path = match self.category {
            Category::Spot => "/api/v3/order",
            Category::Perp => "/fapi/v1/order",
        };
        self.timed_signed_call(reqwest::Method::DELETE, path, params)
            .await
    }

    /// Modify one order (`PUT /fapi/v1/order`, Atlas atomic replace).
    pub(super) async fn modify_order(
        &self,
        params: &[(&str, String)],
    ) -> (u64, u64, RestCallResult) {
        self.timed_signed_call(reqwest::Method::PUT, "/fapi/v1/order", params)
            .await
    }

    /// Cancel all open orders on `self.symbol`, timed for `WorkerOutput::time`.
    pub(super) async fn cancel_all_open_orders_timed(&self) -> (u64, u64, RestCallResult) {
        let path = match self.category {
            Category::Spot => "/api/v3/openOrders",
            Category::Perp => "/fapi/v1/allOpenOrders",
        };
        let params = [("symbol", self.symbol.clone())];
        self.timed_signed_call(reqwest::Method::DELETE, path, &params)
            .await
    }

    /// All open orders on the account across ALL symbols: `(symbol, orderId)`.
    pub(super) async fn all_open_orders(&self) -> Result<Vec<(String, u64)>, String> {
        self.open_orders(&[]).await
    }

    pub(super) async fn open_orders(&self, params: &[(&str, String)]) -> Result<Vec<(String, u64)>, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/openOrders",
            Category::Perp => "/fapi/v1/openOrders",
        };
        let json = self.signed_request(reqwest::Method::GET, path, params).await?;
        let list = json
            .as_array()
            .ok_or_else(|| format!("Based openOrders is not an array: {json}"))?;
        let mut out = Vec::with_capacity(list.len());
        for item in list {
            let sym = item["symbol"]
                .as_str()
                .ok_or_else(|| format!("Based openOrders entry missing symbol: {item}"))?;
            let oid = item["orderId"]
                .as_u64()
                .ok_or_else(|| format!("Based openOrders entry missing orderId: {item}"))?;
            out.push((sym.to_owned(), oid));
        }
        Ok(out)
    }

    /// Cancel all open orders on `self.symbol` (startup / recovery / shutdown).
    pub(super) async fn cancel_all_open_orders(&self) -> Result<(), String> {
        let (_, _, res) = self.cancel_all_open_orders_timed().await;
        match res {
            RestCallResult::Ok(_) => Ok(()),
            RestCallResult::ApiError { code: -2011, .. } => Ok(()),
            RestCallResult::ApiError { code, msg, .. } => {
                Err(format!("Based cancel-all failed ({code}): {msg}"))
            }
            RestCallResult::Transport(err) => Err(format!("Based cancel-all transport: {err}")),
        }
    }

    /// Read signed perpetual position for `self.symbol` in integer steps.
    pub(super) async fn read_perp_position(&self, units: &OrderUnits) -> Result<i128, String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/fapi/v2/account", &[])
            .await?;
        let amt = parse_perp_position_amt(&json, &self.symbol)?;
        units.signed_qty_from_str(amt)
    }

    /// Read total Spot balance for `base`.
    pub(super) async fn read_spot_base_balance(&self, base: &str) -> Result<f64, String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/api/v3/account", &[])
            .await?;
        parse_spot_asset_total(&json, base)
    }

    /// Query one order by `origClientOrderId`. Returns `Ok(None)` on `-2013`.
    pub(super) async fn query_order(
        &self,
        cloid: &str,
        step: f64,
    ) -> Result<Option<RestOrderStatus>, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/order",
            Category::Perp => "/fapi/v1/order",
        };
        let params = [
            ("symbol", self.symbol.clone()),
            ("origClientOrderId", cloid.to_owned()),
        ];
        match self.signed_call_raw(reqwest::Method::GET, path, &params, REQUEST_TIMEOUT).await {
            RestCallResult::Ok(json) => {
                RestOrderStatus::parse(&json, cloid, step).map(Some)
            }
            RestCallResult::ApiError { code: -2013, .. } => Ok(None),
            RestCallResult::ApiError { code, msg, .. } => {
                Err(format!("Based order query failed ({code}): {msg}"))
            }
            RestCallResult::Transport(err) => Err(format!("Based order query transport: {err}")),
        }
    }

    /// Fetch user trades since `start_time_ms` (or `from_id`), paginating at
    /// Based's 500-row page cap.
    pub(super) async fn user_trades(
        &self,
        start_time_ms: u64,
        mut from_id: Option<u64>,
    ) -> Result<Vec<RestTrade>, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/myTrades",
            Category::Perp => "/fapi/v1/userTrades",
        };
        let mut all = Vec::new();
        for _ in 0..USER_TRADES_MAX_PAGES {
            let mut params = vec![
                ("symbol", self.symbol.clone()),
                ("limit", USER_TRADES_PAGE_LIMIT.to_string()),
            ];
            if let Some(fid) = from_id {
                params.push(("fromId", fid.to_string()));
            } else {
                params.push(("startTime", start_time_ms.to_string()));
            }
            let json = self
                .signed_request(reqwest::Method::GET, path, &params)
                .await?;
            let list = json
                .as_array()
                .ok_or_else(|| format!("Based userTrades is not an array: {json}"))?;
            let mut max_id = 0u64;
            for item in list {
                let trade_id = item["id"]
                    .as_u64()
                    .ok_or_else(|| format!("Based trade missing id: {item}"))?;
                let order_id = item["orderId"]
                    .as_u64()
                    .ok_or_else(|| format!("Based trade missing orderId: {item}"))?;
                let price: f64 = item["price"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| format!("Based trade invalid price: {item}"))?;
                let qty_str = item["qty"]
                    .as_str()
                    .ok_or_else(|| format!("Based trade missing qty: {item}"))?
                    .to_owned();
                let commission: f64 = item["commission"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let commission_asset = item["commissionAsset"].as_str().map(str::to_owned);
                let is_maker = item["maker"]
                    .as_bool()
                    .or_else(|| item["isMaker"].as_bool())
                    .unwrap_or(false);
                let time_ms = item["time"].as_u64().unwrap_or(0);
                max_id = max_id.max(trade_id);
                all.push(RestTrade {
                    trade_id,
                    order_id,
                    price,
                    qty_str,
                    commission,
                    commission_asset,
                    is_maker,
                    time_ms,
                });
            }
            if list.len() < USER_TRADES_PAGE_LIMIT {
                break;
            }
            from_id = Some(max_id.saturating_add(1));
        }
        Ok(all)
    }

    /// Create or extend the API key's `listenKey` (`POST /fapi/v1/listenKey`).
    pub(super) async fn create_listen_key(&self) -> Result<String, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/userDataStream",
            Category::Perp => "/fapi/v1/listenKey",
        };
        let url = format!("{}{path}", self.base_url);
        let resp = self
            .client
            .post(&url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await
            .map_err(|e| format!("Based {path}: {}", e.without_url()))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Based {path} body: {e}"))?;
        if !status.is_success() {
            return Err(format!("Based {path} refused ({status}): {text}"));
        }
        let json: Value =
            serde_json::from_str(&text).map_err(|e| format!("Based {path} JSON: {e}"))?;
        json["listenKey"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("Based {path} missing listenKey: {json}"))
    }

    /// Extend the active `listenKey` (`PUT /fapi/v1/listenKey` or `/api/v3/userDataStream`).
    pub(super) async fn keepalive_listen_key(&self, listen_key: &str) -> Result<(), String> {
        let path = match self.category {
            Category::Spot => "/api/v3/userDataStream",
            Category::Perp => "/fapi/v1/listenKey",
        };
        let url = format!("{}{path}", self.base_url);
        let mut req = self
            .client
            .put(&url)
            .header("X-MBX-APIKEY", self.signer.api_key());
        if self.category == Category::Spot {
            req = req.query(&[("listenKey", listen_key)]);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("Based keepalive {path}: {}", e.without_url()))?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Based keepalive {path} refused ({status}): {text}"));
        }
        Ok(())
    }

    /// Delete the API key's `listenKey` on shutdown (`DELETE /fapi/v1/listenKey` or `/api/v3/userDataStream`).
    pub(super) async fn delete_listen_key(&self, listen_key: &str) {
        let path = match self.category {
            Category::Spot => "/api/v3/userDataStream",
            Category::Perp => "/fapi/v1/listenKey",
        };
        let url = format!("{}{path}", self.base_url);
        let mut req = self
            .client
            .delete(&url)
            .header("X-MBX-APIKEY", self.signer.api_key());
        if self.category == Category::Spot {
            req = req.query(&[("listenKey", listen_key)]);
        }
        let _ = req.send().await;
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Value, String> {
        self.signed_request_with_timeout(method, path, params, REQUEST_TIMEOUT)
            .await
    }

    async fn signed_request_with_timeout(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
        timeout: Duration,
    ) -> Result<Value, String> {
        match self.signed_call_raw(method, path, params, timeout).await {
            RestCallResult::Ok(json) => Ok(json),
            RestCallResult::ApiError { status, code, msg } => Err(format!(
                "Based {path} refused (status={status:?}, code={code}): {msg}"
            )),
            RestCallResult::Transport(err) => Err(format!("Based {path}: {err}")),
        }
    }

    /// Sign first, then measure `send_start_ts` right before `.send()` and
    /// `send_done_ts` right after the HTTP response arrives.
    async fn timed_signed_call(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
    ) -> (u64, u64, RestCallResult) {
        let mut all_params = Vec::with_capacity(params.len() + 1);
        all_params.extend_from_slice(params);
        all_params.push(("recvWindow", DEFAULT_RECV_WINDOW_MS.to_string()));
        let query = self.signer.signed_query(&all_params, self.adjusted_now_ms());
        let url = format!("{}{path}?{query}", self.base_url);

        let send_start_ts = now_timestamp_ns();
        let resp = self
            .client
            .request(method, &url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await;
        let send_done_ts = now_timestamp_ns();

        let result = parse_http_response(resp).await;
        (send_start_ts, send_done_ts, result)
    }

    async fn signed_call_raw(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
        timeout: Duration,
    ) -> RestCallResult {
        let mut all_params = Vec::with_capacity(params.len() + 1);
        all_params.extend_from_slice(params);
        all_params.push(("recvWindow", DEFAULT_RECV_WINDOW_MS.to_string()));
        let query = self.signer.signed_query(&all_params, self.adjusted_now_ms());
        let url = format!("{}{path}?{query}", self.base_url);
        let resp = self
            .client
            .request(method, &url)
            .timeout(timeout)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await;
        parse_http_response(resp).await
    }
}

async fn parse_http_response(resp: Result<reqwest::Response, reqwest::Error>) -> RestCallResult {
    let resp = match resp {
        Ok(r) => r,
        Err(e) => return RestCallResult::Transport(e.without_url().to_string()),
    };
    let status = resp.status();
    let text = match resp.text().await {
        Ok(t) => t,
        Err(e) => return RestCallResult::Transport(format!("reading response body: {e}")),
    };
    let parsed: Result<Value, _> = serde_json::from_str(&text);
    if status.is_success() {
        match parsed {
            Ok(json) => {
                if let Some(code) = json["code"].as_i64()
                    && code < 0
                {
                    let msg = json["msg"].as_str().unwrap_or(&text).to_owned();
                    return RestCallResult::ApiError {
                        status: Some(status.as_u16()),
                        code,
                        msg,
                    };
                }
                RestCallResult::Ok(json)
            }
            Err(e) => RestCallResult::Transport(format!("invalid JSON ({status}): {e}")),
        }
    } else {
        let (code, msg) = match parsed {
            Ok(json) => (
                json["code"].as_i64().unwrap_or(status.as_u16() as i64),
                json["msg"].as_str().unwrap_or(&text).to_owned(),
            ),
            Err(_) => (status.as_u16() as i64, text),
        };
        RestCallResult::ApiError {
            status: Some(status.as_u16()),
            code,
            msg,
        }
    }
}
