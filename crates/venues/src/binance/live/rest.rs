//! Binance REST client for startup checks, resting order cleanup, balance /
//! position reads, listenKey lifecycle (USD-M Futures), and reconnect recovery.

use super::super::orders::{RestOrderStatus, RestTrade};
use super::super::signing::BinanceSigner;
use super::super::units::OrderUnits;
use super::super::{
    Category, ExchangeInfo, MarketDefinition, exchange_info_url, parse_perp_position_amt,
    parse_spot_asset_total, resolve_trading_symbol,
};
use crate::binance_compat::ServerClock;
use serde_json::Value;
use std::time::Duration;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;

pub(super) struct Rest {
    client: reqwest::Client,
    base_url: String,
    category: Category,
    symbol: String,
    signer: BinanceSigner,
    clock: ServerClock,
}

impl Rest {
    pub(super) fn new(
        base_url: &str,
        category: Category,
        symbol: String,
        signer: BinanceSigner,
    ) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| format!("Binance HTTP client: {e}"))?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_owned(),
            category,
            symbol,
            signer,
            clock: ServerClock::default(),
        })
    }

    pub(super) fn category(&self) -> Category {
        self.category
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
            .sync(&self.client, "Binance", &self.base_url, path)
            .await
    }

    /// Fetch `exchangeInfo` and validate that `symbol` is listed and `TRADING`.
    pub(super) async fn fetch_definition(&self) -> Result<MarketDefinition, String> {
        let url = exchange_info_url(&self.base_url, self.category, &self.symbol);
        let resp = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("Binance exchangeInfo: {e}"))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Binance exchangeInfo body: {e}"))?;
        if !status.is_success() {
            return Err(format!("Binance exchangeInfo refused ({status}): {text}"));
        }
        let info: ExchangeInfo =
            serde_json::from_str(&text).map_err(|e| format!("Binance exchangeInfo JSON: {e}"))?;
        resolve_trading_symbol(&info, self.category, &self.symbol)
    }

    /// USD-M Futures: verify the account is in One-way position mode (`dualSidePosition == false`).
    pub(super) async fn check_perp_one_way_mode(&self) -> Result<(), String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/fapi/v1/positionSide/dual", &[])
            .await?;
        let dual = json["dualSidePosition"]
            .as_bool()
            .ok_or_else(|| format!("Binance positionSide/dual missing dualSidePosition: {json}"))?;
        if dual {
            return Err(
                "Binance USD-M account is in Hedge mode (dualSidePosition=true); switch to \
                 One-way mode before trading"
                    .to_owned(),
            );
        }
        Ok(())
    }

    /// USD-M Futures: set initial leverage for `symbol`.
    pub(super) async fn set_perp_leverage(&self, leverage: u32) -> Result<(), String> {
        let params = [
            ("symbol", self.symbol.clone()),
            ("leverage", leverage.to_string()),
        ];
        self.signed_request(reqwest::Method::POST, "/fapi/v1/leverage", &params)
            .await?;
        Ok(())
    }

    /// All open orders on the account across ALL symbols: `(symbol, orderId)`.
    pub(super) async fn all_open_orders(&self) -> Result<Vec<(String, u64)>, String> {
        self.open_orders(&[]).await
    }

    pub(super) async fn open_orders(
        &self,
        params: &[(&str, String)],
    ) -> Result<Vec<(String, u64)>, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/openOrders",
            Category::Perp => "/fapi/v1/openOrders",
        };
        let json = self
            .signed_request(reqwest::Method::GET, path, params)
            .await?;
        let list = json
            .as_array()
            .ok_or_else(|| format!("Binance openOrders is not an array: {json}"))?;
        let mut out = Vec::with_capacity(list.len());
        for item in list {
            let sym = item["symbol"]
                .as_str()
                .ok_or_else(|| format!("Binance openOrders entry missing symbol: {item}"))?;
            let oid = item["orderId"]
                .as_u64()
                .ok_or_else(|| format!("Binance openOrders entry missing orderId: {item}"))?;
            out.push((sym.to_owned(), oid));
        }
        Ok(out)
    }

    /// Cancel all open orders on `self.symbol` over REST (`DELETE /api/v3/openOrders`
    /// on Spot, `DELETE /fapi/v1/allOpenOrders` on USD-M Perp).
    /// Treats `-2011` (no open orders on Spot) as success.
    pub(super) async fn cancel_all_open_orders(&self) -> Result<(), String> {
        match self.cancel_all_open_orders_raw().await {
            Ok(()) => Ok(()),
            Err((_, -2011, _)) => Ok(()),
            Err((_, code, msg)) => Err(format!("Binance cancel-all failed ({code}): {msg}")),
        }
    }

    /// Cancel all open orders on `self.symbol`, preserving `(http_status, code, msg)` on refusal.
    pub(super) async fn cancel_all_open_orders_raw(
        &self,
    ) -> Result<(), (Option<u16>, i64, String)> {
        let path = match self.category {
            Category::Spot => "/api/v3/openOrders",
            Category::Perp => "/fapi/v1/allOpenOrders",
        };
        let params = [("symbol", self.symbol.clone())];
        self.signed_request_raw(reqwest::Method::DELETE, path, &params)
            .await
            .map(|_| ())
    }

    /// USD-M Futures: read signed position for `symbol` in integer steps.
    pub(super) async fn read_perp_position(&self, units: &OrderUnits) -> Result<i128, String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/fapi/v2/account", &[])
            .await?;
        let amt = parse_perp_position_amt(&json, &self.symbol)?;
        units.signed_qty_from_str(amt)
    }

    /// Spot: read total (`free + locked`) balance of `base` asset.
    pub(super) async fn read_spot_base_balance(&self, base: &str) -> Result<f64, String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/api/v3/account", &[])
            .await?;
        parse_spot_asset_total(&json, base)
    }

    /// Query one order by `origClientOrderId`. Returns `Ok(None)` if Binance
    /// reports `-2013` (Order does not exist).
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
        match self
            .signed_request_raw(reqwest::Method::GET, path, &params)
            .await
        {
            Ok(json) => RestOrderStatus::parse(&json, cloid, step).map(Some),
            Err((_, -2013, _)) => Ok(None),
            Err((_, code, msg)) => Err(format!("Binance order query failed ({code}): {msg}")),
        }
    }

    /// Fetch account trades for `self.symbol`, paging forward with `fromId`
    /// (`limit=1000`) so sessions with more than 500 trades never miss fills.
    ///
    /// When `from_id` is `Some(id)`, starts at `fromId = id` (without
    /// `startTime`, which Binance rejects alongside `fromId`). Otherwise starts
    /// from `start_time_ms` (clamped inside Binance's 24 h Spot / 7 d USD-M
    /// query window) and switches to `fromId` for any subsequent pages.
    pub(super) async fn user_trades(
        &self,
        start_time_ms: u64,
        from_id: Option<u64>,
    ) -> Result<Vec<RestTrade>, String> {
        const PAGE_LIMIT: usize = 1000;
        const SPOT_MAX_WINDOW_MS: u64 = 23 * 3600 * 1000;
        const PERP_MAX_WINDOW_MS: u64 = 6 * 86_400 * 1000;

        let path = match self.category {
            Category::Spot => "/api/v3/myTrades",
            Category::Perp => "/fapi/v1/userTrades",
        };
        let max_window_ms = match self.category {
            Category::Spot => SPOT_MAX_WINDOW_MS,
            Category::Perp => PERP_MAX_WINDOW_MS,
        };
        let effective_start_ms =
            start_time_ms.max(self.adjusted_now_ms().saturating_sub(max_window_ms));

        let mut all_trades = Vec::new();
        let mut cursor_from_id = from_id;
        loop {
            let params = match cursor_from_id {
                Some(id) => vec![
                    ("symbol", self.symbol.clone()),
                    ("fromId", id.to_string()),
                    ("limit", PAGE_LIMIT.to_string()),
                ],
                None => vec![
                    ("symbol", self.symbol.clone()),
                    ("startTime", effective_start_ms.to_string()),
                    ("limit", PAGE_LIMIT.to_string()),
                ],
            };
            let json = self
                .signed_request(reqwest::Method::GET, path, &params)
                .await?;
            let list = json
                .as_array()
                .ok_or_else(|| format!("Binance trades response is not an array: {json}"))?;
            let mut max_id = None::<u64>;
            for item in list {
                let trade_id = item["id"]
                    .as_u64()
                    .ok_or_else(|| format!("Binance trade missing id: {item}"))?;
                let order_id = item["orderId"]
                    .as_u64()
                    .ok_or_else(|| format!("Binance trade missing orderId: {item}"))?;
                let price: f64 = item["price"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .map_err(|e| format!("Binance trade price: {e}"))?;
                let qty_str = item["qty"].as_str().unwrap_or("0").to_owned();
                let commission: f64 = item["commission"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(0.0);
                let commission_asset = item["commissionAsset"].as_str().map(str::to_owned);
                let is_maker = item["isMaker"]
                    .as_bool()
                    .or_else(|| item["maker"].as_bool())
                    .unwrap_or(false);
                let time_ms = item["time"].as_u64().unwrap_or(0);
                max_id = Some(max_id.map_or(trade_id, |prev| prev.max(trade_id)));
                all_trades.push(RestTrade {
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
            if list.len() < PAGE_LIMIT {
                break;
            }
            let Some(next_id) = max_id.and_then(|id| id.checked_add(1)) else {
                break;
            };
            if cursor_from_id.is_some_and(|prev| next_id <= prev) {
                break;
            }
            cursor_from_id = Some(next_id);
        }
        Ok(all_trades)
    }

    /// USD-M Futures: create a listenKey (`POST /fapi/v1/listenKey`).
    pub(super) async fn create_listen_key(&self) -> Result<String, String> {
        let url = format!("{}/fapi/v1/listenKey", self.base_url);
        let resp = self
            .client
            .post(&url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await
            .map_err(|e| format!("Binance create listenKey: {e}"))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Binance listenKey body: {e}"))?;
        if !status.is_success() {
            return Err(format!(
                "Binance create listenKey refused ({status}): {text}"
            ));
        }
        let json: Value =
            serde_json::from_str(&text).map_err(|e| format!("Binance listenKey JSON: {e}"))?;
        json["listenKey"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("Binance listenKey missing field: {json}"))
    }

    /// USD-M Futures: extend an active listenKey (`PUT /fapi/v1/listenKey`).
    pub(super) async fn keepalive_listen_key(&self) -> Result<(), String> {
        let url = format!("{}/fapi/v1/listenKey", self.base_url);
        let resp = self
            .client
            .put(&url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await
            .map_err(|e| format!("Binance keepalive listenKey: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!(
                "Binance keepalive listenKey refused ({status}): {text}"
            ));
        }
        Ok(())
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Value, String> {
        self.signed_request_raw(method, path, params)
            .await
            .map_err(|(_, code, msg)| format!("Binance {path} failed ({code}): {msg}"))
    }

    async fn signed_request_raw(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Value, (Option<u16>, i64, String)> {
        let mut signed_params = Vec::with_capacity(params.len() + 1);
        signed_params.extend_from_slice(params);
        signed_params.push(("recvWindow", DEFAULT_RECV_WINDOW_MS.to_string()));
        let query = self
            .signer
            .signed_query(&signed_params, self.adjusted_now_ms());
        let url = format!("{}{path}?{query}", self.base_url);
        let resp = self
            .client
            .request(method, &url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await
            .map_err(|e| (None, -1, format!("HTTP error: {}", e.without_url())))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| (None, -1, format!("HTTP body error: {e}")))?;
        if !status.is_success() {
            let status_code = status.as_u16();
            if let Ok(val) = serde_json::from_str::<Value>(&text) {
                let code = val["code"].as_i64().unwrap_or(status_code as i64);
                let msg = val["msg"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| text.clone());
                return Err((Some(status_code), code, msg));
            }
            return Err((Some(status_code), status_code as i64, text));
        }
        serde_json::from_str(&text)
            .map_err(|e| (None, -1, format!("JSON parse error: {e}: {text}")))
    }
}
