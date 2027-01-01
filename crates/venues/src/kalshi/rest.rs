//! Kalshi REST API client supporting both Predictions/Event markets
//! (`trade-api/v2/portfolio/events/orders`, `/markets`, `/portfolio/...`) and
//! Perps/Margin markets (`trade-api/v2/margin/orders`, `/margin/markets`,
//! `/margin/...`).
//!
//! Uses a single persistent `reqwest::Client` and typed `Serialize`/`Deserialize`
//! structs (no `serde_json::Value` DOM trees on the order-entry hot path).

use super::signing::{
    HEADER_ACCESS_KEY, HEADER_ACCESS_SIGNATURE, HEADER_ACCESS_TIMESTAMP, KalshiSigner,
};
use super::units::{KalshiMarketRules, parse_price_ticks};
use super::{
    KalshiCategory, MarketDefinition, PriceRange, SCHEMA_VERSION, canonical_instrument_id,
    canonical_perp_instrument_and_quote,
};
use monte_core::Side;
use monte_execution::RejectReason;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(super) const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

/// Resolved market metadata plus parsed price/size rules.
#[derive(Clone, Debug)]
pub struct KalshiMarketInfo {
    pub asset_class: Option<String>,
    pub definition: MarketDefinition,
    pub rules: KalshiMarketRules,
    pub status: String,
}

/// Self-trade prevention mode on Kalshi V2 / Margin orders.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SelfTradePrevention {
    #[default]
    TakerAtCross,
    Maker,
}

impl SelfTradePrevention {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TakerAtCross => "taker_at_cross",
            Self::Maker => "maker",
        }
    }
}

/// Normalized REST order-create request (typed `Serialize` for hot path).
#[derive(Clone, Debug)]
pub struct KalshiCreateOrderParams<'a> {
    pub ticker: &'a str,
    pub client_order_id: &'a str,
    pub side: Side,
    pub count: String,
    pub price: String,
    pub time_in_force: &'a str,
    pub self_trade_prevention: SelfTradePrevention,
    pub post_only: bool,
    pub cancel_order_on_pause: bool,
    pub reduce_only: bool,
    pub subaccount: Option<u32>,
    pub exchange_index: Option<i32>,
    pub market_version: Option<i32>,
}

/// Normalized REST order-amend request (typed `Serialize` for hot path).
#[derive(Clone, Debug)]
pub struct KalshiAmendOrderParams<'a> {
    pub order_id: &'a str,
    pub ticker: &'a str,
    pub side: Side,
    pub price: String,
    pub count: String,
    pub client_order_id: &'a str,
    pub updated_client_order_id: &'a str,
    pub subaccount: Option<u32>,
    pub exchange_index: Option<i32>,
}

/// Typed create-order response (`POST /portfolio/events/orders` or `POST /margin/orders`).
#[derive(Clone, Debug, Deserialize)]
pub struct KalshiCreateOrderResponse {
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub fill_count: Option<String>,
    #[serde(default)]
    pub remaining_count: Option<String>,
    #[serde(default)]
    pub ts_ms: Option<u64>,
    #[serde(default)]
    pub average_fill_price: Option<String>,
    #[serde(default)]
    pub average_fee_paid: Option<String>,
}

/// Typed cancel-order response (`DELETE .../orders/{order_id}`).
#[derive(Clone, Debug, Deserialize)]
pub struct KalshiCancelOrderResponse {
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub reduced_by: Option<String>,
    #[serde(default)]
    pub ts_ms: Option<u64>,
}

/// Typed amend-order response (`POST .../orders/{order_id}/amend`).
#[derive(Clone, Debug, Deserialize)]
pub struct KalshiAmendOrderResponse {
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub remaining_count: Option<String>,
    #[serde(default)]
    pub fill_count: Option<String>,
    #[serde(default)]
    pub ts_ms: Option<u64>,
}

/// Normalized resting/historical order record from `GET /portfolio/orders` or
/// `GET /margin/orders`.
#[derive(Clone, Debug)]
pub struct KalshiRestOrder {
    pub order_id: String,
    pub client_order_id: Option<String>,
    pub ticker: String,
    pub status: String,
    pub remaining_count: String,
    pub fill_count: String,
    pub exchange_index: Option<i32>,
}

/// Normalized fill record from `GET /portfolio/fills` or `GET /margin/fills`.
#[derive(Clone, Debug)]
pub struct KalshiRestFill {
    pub trade_id: String,
    pub order_id: String,
    pub client_order_id: Option<String>,
    pub ticker: String,
    pub side: Side,
    pub price: String,
    pub count: String,
    pub fee_cost: f64,
    pub is_taker: bool,
    pub ts_ms: Option<u64>,
}

/// Normalized account balance from `GET /portfolio/balance` or `GET /margin/balance`.
#[derive(Clone, Debug)]
pub struct KalshiBalance {
    pub available_dollars: f64,
    pub portfolio_value_dollars: Option<f64>,
}

/// Structured HTTP error from Kalshi REST endpoints.
#[derive(Clone, Debug)]
pub struct KalshiHttpError {
    pub status: u16,
    pub code: String,
    pub message: String,
    pub details: String,
    pub transport_error: Option<String>,
}

impl KalshiHttpError {
    pub fn is_ambiguous(&self) -> bool {
        self.transport_error.is_some() || self.status == 408 || (500..600).contains(&self.status)
    }

    pub fn summary(&self) -> String {
        if let Some(err) = &self.transport_error {
            return format!("transport error: {err}");
        }
        if self.details.is_empty() {
            format!("HTTP {} {} ({})", self.status, self.code, self.message)
        } else {
            format!(
                "HTTP {} {} ({}: {})",
                self.status, self.code, self.message, self.details
            )
        }
    }
}

/// Persistent REST client for Kalshi Event and Margin/Perp APIs.
pub struct KalshiRestClient {
    http: reqwest::Client,
    /// Full base URL including `/trade-api/v2`, with no trailing slash.
    base_url: String,
    /// Signed path prefix extracted from `base_url`, e.g. `/trade-api/v2`.
    base_path: String,
    signer: Option<KalshiSigner>,
}

impl KalshiRestClient {
    pub fn new(base_url: &str, signer: Option<KalshiSigner>) -> Result<Self, String> {
        let trimmed = base_url.trim().trim_end_matches('/').to_owned();
        let parsed = reqwest::Url::parse(&trimmed)
            .map_err(|e| format!("invalid Kalshi REST URL {base_url:?}: {e}"))?;
        let base_path = parsed.path().trim_end_matches('/').to_owned();
        let http = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .pool_max_idle_per_host(4)
            .build()
            .map_err(|e| format!("failed to build Kalshi HTTP client: {e}"))?;
        Ok(Self {
            http,
            base_url: trimmed,
            base_path,
            signer,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn signer(&self) -> Option<&KalshiSigner> {
        self.signer.as_ref()
    }

    fn sign_headers(&self, method: &str, rel_path: &str) -> Result<HeaderMap, KalshiHttpError> {
        let signer = self.signer.as_ref().ok_or_else(|| KalshiHttpError {
            status: 0,
            code: "missing_credentials".to_owned(),
            message: "Kalshi REST client has no signer configured".to_owned(),
            details: String::new(),
            transport_error: Some("missing credentials".to_owned()),
        })?;
        let full_path = format!("{}{}", self.base_path, rel_path);
        let ts_ms = now_unix_ms();
        let auth = signer
            .sign_request(method, &full_path, ts_ms)
            .map_err(|e| KalshiHttpError {
                status: 0,
                code: "signing_error".to_owned(),
                message: e.clone(),
                details: String::new(),
                transport_error: Some(e),
            })?;
        let mut headers = HeaderMap::with_capacity(4);
        headers.insert(
            HEADER_ACCESS_KEY,
            HeaderValue::from_str(&auth.access_key).map_err(header_err)?,
        );
        headers.insert(
            HEADER_ACCESS_TIMESTAMP,
            HeaderValue::from_str(&auth.timestamp_ms).map_err(header_err)?,
        );
        headers.insert(
            HEADER_ACCESS_SIGNATURE,
            HeaderValue::from_str(&auth.signature).map_err(header_err)?,
        );
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Ok(headers)
    }

    /// Fetch and resolve a single Event or Perp market definition (public
    /// endpoint; does not require credentials).
    pub async fn fetch_market(
        &self,
        category: KalshiCategory,
        ticker: &str,
    ) -> Result<KalshiMarketInfo, String> {
        match category {
            KalshiCategory::Event => self.fetch_event_market(ticker).await,
            KalshiCategory::Perp => self.fetch_perp_market(ticker).await,
        }
    }

    async fn fetch_event_market(&self, ticker: &str) -> Result<KalshiMarketInfo, String> {
        let url = format!("{}/markets/{ticker}", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("GET {url} failed: {e}"))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| format!("reading GET {url} body failed: {e}"))?;
        if !status.is_success() {
            return Err(format!("GET {url} returned HTTP {status}: {body}"));
        }
        let envelope: EventMarketEnvelope = serde_json::from_str(&body)
            .map_err(|e| format!("failed to parse Kalshi event market {ticker}: {e}"))?;
        let m = envelope.market;
        let instrument = canonical_instrument_id(KalshiCategory::Event, &m.ticker)?;
        let price_ranges = m.price_ranges.unwrap_or_default();
        let tick_size = derive_finest_tick(&price_ranges, m.tick_size.as_deref());
        let fractional = m.fractional_trading_enabled.unwrap_or(false);
        let min_order_size = if fractional {
            "0.01".to_owned()
        } else {
            "1.00".to_owned()
        };
        let definition = MarketDefinition {
            schema_version: SCHEMA_VERSION,
            instrument,
            category: KalshiCategory::Event,
            ticker: m.ticker,
            market_id: m.market_id,
            event_ticker: m.event_ticker,
            kind: KalshiCategory::Event.kind_str().to_owned(),
            quote: "USD".to_owned(),
            tick_size,
            price_ranges,
            fractional_trading_enabled: fractional,
            min_order_size,
            contract_size: None,
            underlying_multiplier: None,
            exchange_index: m.exchange_index,
            market_version: None,
        };
        let rules = KalshiMarketRules::from_definition(&definition)?;
        Ok(KalshiMarketInfo {
            asset_class: None,
            definition,
            rules,
            status: m.status.unwrap_or_default(),
        })
    }

    async fn fetch_perp_market(&self, ticker: &str) -> Result<KalshiMarketInfo, String> {
        let url = format!("{}/margin/markets/{ticker}", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("GET {url} failed: {e}"))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| format!("reading GET {url} body failed: {e}"))?;
        if !status.is_success() {
            return Err(format!("GET {url} returned HTTP {status}: {body}"));
        }
        let envelope: PerpMarketEnvelope = serde_json::from_str(&body)
            .map_err(|e| format!("failed to parse Kalshi perp market {ticker}: {e}"))?;
        let m = envelope.market;
        let (instrument, quote) = canonical_perp_instrument_and_quote(
            &m.ticker,
            m.asset_class.as_deref(),
            m.underlying_ticker.as_deref(),
        )?;
        let fractional = m.fractional_trading_enabled.unwrap_or(false);
        let min_order_size = m.minimum_quantity.unwrap_or_else(|| {
            if fractional {
                "0.01".to_owned()
            } else {
                "1.00".to_owned()
            }
        });
        let tick_size = m.tick_size.unwrap_or_else(|| "0.0001".to_owned());
        let definition = MarketDefinition {
            schema_version: SCHEMA_VERSION,
            instrument,
            category: KalshiCategory::Perp,
            ticker: m.ticker,
            market_id: m.market_id,
            event_ticker: None,
            kind: KalshiCategory::Perp.kind_str().to_owned(),
            quote,
            tick_size,
            price_ranges: Vec::new(),
            fractional_trading_enabled: fractional,
            min_order_size,
            contract_size: m.contract_size,
            underlying_multiplier: m.underlying_multiplier,
            exchange_index: m.exchange_index,
            market_version: m.market_version,
        };
        let rules = KalshiMarketRules::from_definition(&definition)?;
        Ok(KalshiMarketInfo {
            asset_class: m.asset_class,
            definition,
            rules,
            status: m.status.unwrap_or_default(),
        })
    }

    /// Submit a new order (`POST /portfolio/events/orders` or `POST /margin/orders`),
    /// returning when the send started, strictly after signing, and when the
    /// reply came (`None` on a transport error).
    pub async fn create_order_timed(
        &self,
        category: KalshiCategory,
        params: &KalshiCreateOrderParams<'_>,
        now_ns: fn() -> u64,
    ) -> (
        Option<(u64, Option<u64>)>,
        Result<KalshiCreateOrderResponse, KalshiHttpError>,
    ) {
        if params.post_only
            && params
                .time_in_force
                .eq_ignore_ascii_case("immediate_or_cancel")
        {
            return (
                None,
                Err(KalshiHttpError {
                    status: 0,
                    code: "invalid_parameters".to_owned(),
                    message: "Kalshi IOC order cannot be post_only".to_owned(),
                    details: String::new(),
                    transport_error: None,
                }),
            );
        }
        let rel_path = match category {
            KalshiCategory::Event => "/portfolio/events/orders",
            KalshiCategory::Perp => "/margin/orders",
        };
        let headers = match self.sign_headers("POST", rel_path) {
            Ok(h) => h,
            Err(e) => return (None, Err(e)),
        };
        let body = CreateOrderBody {
            ticker: params.ticker,
            client_order_id: params.client_order_id,
            side: side_to_wire(params.side),
            count: &params.count,
            price: &params.price,
            time_in_force: params.time_in_force,
            self_trade_prevention_type: params.self_trade_prevention.as_str(),
            post_only: params.post_only,
            cancel_order_on_pause: params.cancel_order_on_pause,
            reduce_only: match category {
                KalshiCategory::Perp if params.reduce_only => Some(true),
                _ => None,
            },
            subaccount: Some(params.subaccount.unwrap_or_default()),
            exchange_index: match category {
                KalshiCategory::Event => params.exchange_index,
                KalshiCategory::Perp => None,
            },
            market_version: match category {
                KalshiCategory::Perp => params.market_version,
                KalshiCategory::Event => None,
            },
        };
        let url = format!("{}{}", self.base_url, rel_path);
        let start_ts = now_ns();
        let resp = match self
            .http
            .post(&url)
            .headers(headers)
            .json(&body)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return (Some((start_ts, None)), Err(transport_err(e))),
        };
        let reply_ts = now_ns();
        (
            Some((start_ts, Some(reply_ts))),
            parse_json_response(resp).await,
        )
    }

    /// Cancel an existing order by `order_id`, returning its times as
    /// [`Self::create_order_timed`] does.
    pub async fn cancel_order_timed(
        &self,
        category: KalshiCategory,
        order_id: &str,
        ticker: &str,
        exchange_index: Option<i32>,
        subaccount: Option<u32>,
        now_ns: fn() -> u64,
    ) -> (
        Option<(u64, Option<u64>)>,
        Result<KalshiCancelOrderResponse, KalshiHttpError>,
    ) {
        let rel_path = match category {
            KalshiCategory::Event => format!("/portfolio/events/orders/{order_id}"),
            KalshiCategory::Perp => format!("/margin/orders/{order_id}"),
        };
        let headers = match self.sign_headers("DELETE", &rel_path) {
            Ok(h) => h,
            Err(e) => return (None, Err(e)),
        };
        let mut query: Vec<(&str, String)> = Vec::with_capacity(3);
        if category == KalshiCategory::Event {
            query.push(("market_ticker", ticker.to_owned()));
            if let Some(idx) = exchange_index {
                query.push(("exchange_index", idx.to_string()));
            }
        }
        query.push(("subaccount", subaccount.unwrap_or_default().to_string()));
        let url = format!("{}{}", self.base_url, rel_path);
        let start_ts = now_ns();
        let resp = match self
            .http
            .delete(&url)
            .headers(headers)
            .query(&query)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return (Some((start_ts, None)), Err(transport_err(e))),
        };
        let reply_ts = now_ns();
        (
            Some((start_ts, Some(reply_ts))),
            parse_json_response(resp).await,
        )
    }

    /// Cancel an existing order by `order_id` (used for startup/shutdown sweeps).
    pub async fn cancel_order(
        &self,
        category: KalshiCategory,
        order_id: &str,
        ticker: &str,
        exchange_index: Option<i32>,
        subaccount: Option<u32>,
    ) -> Result<KalshiCancelOrderResponse, KalshiHttpError> {
        let (_, res) = self
            .cancel_order_timed(category, order_id, ticker, exchange_index, subaccount, || 0)
            .await;
        res
    }

    /// Amend an existing order in place (`POST .../orders/{order_id}/amend`),
    /// returning its times as [`Self::create_order_timed`] does.
    pub async fn amend_order_timed(
        &self,
        category: KalshiCategory,
        params: &KalshiAmendOrderParams<'_>,
        now_ns: fn() -> u64,
    ) -> (
        Option<(u64, Option<u64>)>,
        Result<KalshiAmendOrderResponse, KalshiHttpError>,
    ) {
        let rel_path = match category {
            KalshiCategory::Event => format!("/portfolio/events/orders/{}/amend", params.order_id),
            KalshiCategory::Perp => format!("/margin/orders/{}/amend", params.order_id),
        };
        let headers = match self.sign_headers("POST", &rel_path) {
            Ok(h) => h,
            Err(e) => return (None, Err(e)),
        };
        let body = AmendOrderBody {
            ticker: params.ticker,
            side: side_to_wire(params.side),
            price: &params.price,
            count: &params.count,
            client_order_id: params.client_order_id,
            updated_client_order_id: params.updated_client_order_id,
            exchange_index: match category {
                KalshiCategory::Event => params.exchange_index,
                KalshiCategory::Perp => None,
            },
        };
        let query = [(
            "subaccount",
            params.subaccount.unwrap_or_default().to_string(),
        )];
        let url = format!("{}{}", self.base_url, rel_path);
        let start_ts = now_ns();
        let resp = match self
            .http
            .post(&url)
            .headers(headers)
            .query(&query)
            .json(&body)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return (Some((start_ts, None)), Err(transport_err(e))),
        };
        let reply_ts = now_ns();
        (
            Some((start_ts, Some(reply_ts))),
            parse_json_response(resp).await,
        )
    }

    /// List all resting orders (paginated). When `ticker` is `None`, returns
    /// resting orders across all markets (used at startup to refuse starting
    /// when another market has resting orders).
    pub async fn list_open_orders(
        &self,
        category: KalshiCategory,
        ticker: Option<&str>,
        subaccount: Option<u32>,
    ) -> Result<Vec<KalshiRestOrder>, KalshiHttpError> {
        let rel_path = match category {
            KalshiCategory::Event => "/portfolio/orders",
            KalshiCategory::Perp => "/margin/orders",
        };
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..50 {
            let headers = self.sign_headers("GET", rel_path)?;
            let mut query: Vec<(&str, String)> = vec![
                ("status", "resting".to_owned()),
                ("limit", "200".to_owned()),
            ];
            if let Some(t) = ticker {
                query.push(("ticker", t.to_owned()));
            }
            query.push(("subaccount", subaccount.unwrap_or_default().to_string()));
            if let Some(c) = &cursor {
                query.push(("cursor", c.clone()));
            }
            let url = format!("{}{}", self.base_url, rel_path);
            let resp = self
                .http
                .get(&url)
                .headers(headers)
                .query(&query)
                .send()
                .await
                .map_err(transport_err)?;
            let page: RestOrdersEnvelope = parse_json_response(resp).await?;
            for o in page.orders {
                all.push(KalshiRestOrder {
                    order_id: o.order_id,
                    client_order_id: o.client_order_id,
                    ticker: o.ticker.or(o.market_ticker).unwrap_or_default(),
                    status: o.status.unwrap_or_default(),
                    remaining_count: o
                        .remaining_count_fp
                        .or(o.remaining_count)
                        .unwrap_or_else(|| "0.00".to_owned()),
                    fill_count: o
                        .fill_count_fp
                        .or(o.fill_count)
                        .unwrap_or_else(|| "0.00".to_owned()),
                    exchange_index: o.exchange_index,
                });
            }
            match page.cursor {
                Some(next) if !next.is_empty() => cursor = Some(next),
                _ => return Ok(all),
            }
        }
        Err(KalshiHttpError {
            status: 0,
            code: "pagination_limit".to_owned(),
            message: format!("Kalshi {rel_path} exceeded 50 pages without exhausting cursor"),
            details: String::new(),
            transport_error: None,
        })
    }

    /// A fully executed order is absent from resting orders, and REST fills
    /// may identify it only by venue ID. Check ownership before binding it.
    pub(super) async fn fill_client_id(
        &self,
        category: KalshiCategory,
        order_id: &str,
        ticker: &str,
        subaccount: Option<u32>,
    ) -> Result<String, String> {
        #[derive(Deserialize)]
        struct Detail {
            order: RestOrderWire,
        }
        let prefix = match category {
            KalshiCategory::Event => "/portfolio/orders",
            KalshiCategory::Perp => "/margin/orders",
        };
        let path = format!("{prefix}/{order_id}");
        let headers = self.sign_headers("GET", &path).map_err(|e| e.summary())?;
        let response = self
            .http
            .get(format!("{}{path}", self.base_url))
            .headers(headers)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let Detail { order } = parse_json_response(response)
            .await
            .map_err(|e| e.summary())?;
        if order.order_id != order_id
            || order.subaccount.unwrap_or_default() != subaccount.unwrap_or_default()
            || !order
                .ticker
                .or(order.market_ticker)
                .is_some_and(|t| t.eq_ignore_ascii_case(ticker))
        {
            return Err(format!(
                "Kalshi order details mismatch for order {order_id}"
            ));
        }
        order
            .client_order_id
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("missing Kalshi client ID for order {order_id}"))
    }

    /// List fills for `ticker` (paginated), optionally filtered to fills at or
    /// after `min_ts_secs`.
    pub async fn list_fills(
        &self,
        category: KalshiCategory,
        ticker: &str,
        min_ts_secs: Option<i64>,
        subaccount: Option<u32>,
    ) -> Result<Vec<KalshiRestFill>, KalshiHttpError> {
        let rel_path = match category {
            KalshiCategory::Event => "/portfolio/fills",
            KalshiCategory::Perp => "/margin/fills",
        };
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        let mut cursors = std::collections::HashSet::new();
        loop {
            let headers = self.sign_headers("GET", rel_path)?;
            let mut query: Vec<(&str, String)> =
                vec![("ticker", ticker.to_owned()), ("limit", "200".to_owned())];
            if let Some(ts) = min_ts_secs {
                query.push(("min_ts", ts.to_string()));
            }
            query.push(("subaccount", subaccount.unwrap_or_default().to_string()));
            if let Some(c) = &cursor {
                query.push(("cursor", c.clone()));
            }
            let url = format!("{}{}", self.base_url, rel_path);
            let resp = self
                .http
                .get(&url)
                .headers(headers)
                .query(&query)
                .send()
                .await
                .map_err(transport_err)?;
            let page: RestFillsEnvelope = parse_json_response(resp).await?;
            for f in page.fills {
                let side = parse_fill_side(
                    category,
                    f.book_side.as_deref(),
                    f.side.as_deref(),
                    f.action.as_deref(),
                )
                .map_err(|msg| KalshiHttpError {
                    status: 200,
                    code: "decode_error".to_owned(),
                    message: msg,
                    details: String::new(),
                    transport_error: None,
                })?;
                let price = f
                    .yes_price_dollars
                    .or(f.price)
                    .unwrap_or_else(|| "0.0000".to_owned());
                let count = f.count_fp.or(f.count).unwrap_or_else(|| "0.00".to_owned());
                let fee_cost = f
                    .fee_cost
                    .as_deref()
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(0.0);
                let ts_ms = f
                    .ts_ms
                    .or_else(|| {
                        f.created_time
                            .and_then(|t| t.timestamp_millis().try_into().ok())
                    })
                    .or_else(|| f.ts.map(|s| s.saturating_mul(1_000)));
                all.push(KalshiRestFill {
                    trade_id: f.trade_id.or(f.fill_id).unwrap_or_default(),
                    order_id: f.order_id,
                    client_order_id: f.client_order_id,
                    ticker: f.ticker.or(f.market_ticker).unwrap_or_default(),
                    side,
                    price,
                    count,
                    fee_cost,
                    is_taker: f.is_taker.unwrap_or(false),
                    ts_ms,
                });
            }
            let Some(next) = page.cursor.filter(|c| !c.is_empty()) else {
                return Ok(all);
            };
            if !cursors.insert(next.clone()) {
                return Err(KalshiHttpError {
                    status: 200,
                    code: "pagination_loop".into(),
                    message: format!("Kalshi {rel_path} repeated a fill cursor"),
                    details: String::new(),
                    transport_error: None,
                });
            }
            cursor = Some(next);
        }
    }

    /// Read the signed position in contracts for `ticker` (positive = long YES
    /// or long perp, negative = short YES / long NO or short perp).
    pub async fn get_position(
        &self,
        category: KalshiCategory,
        ticker: &str,
        subaccount: Option<u32>,
    ) -> Result<f64, KalshiHttpError> {
        match category {
            KalshiCategory::Event => {
                let rel_path = "/portfolio/positions";
                let headers = self.sign_headers("GET", rel_path)?;
                let mut query: Vec<(&str, String)> = vec![
                    ("ticker", ticker.to_owned()),
                    ("settlement_status", "unsettled".to_owned()),
                ];
                query.push(("subaccount", subaccount.unwrap_or_default().to_string()));
                let url = format!("{}{}", self.base_url, rel_path);
                let resp = self
                    .http
                    .get(&url)
                    .headers(headers)
                    .query(&query)
                    .send()
                    .await
                    .map_err(transport_err)?;
                let body: EventPositionsEnvelope = parse_json_response(resp).await?;
                let Some(entry) = body
                    .market_positions
                    .into_iter()
                    .find(|p| p.ticker.eq_ignore_ascii_case(ticker))
                else {
                    return Ok(0.0);
                };
                match entry.position_fp.as_deref() {
                    None | Some("") => Ok(0.0),
                    Some(raw) => raw.parse::<f64>().map_err(|e| KalshiHttpError {
                        status: 200,
                        code: "decode_error".to_owned(),
                        message: format!("invalid Kalshi event position_fp {raw:?}: {e}"),
                        details: String::new(),
                        transport_error: None,
                    }),
                }
            }
            KalshiCategory::Perp => {
                let rel_path = "/margin/positions";
                let headers = self.sign_headers("GET", rel_path)?;
                let mut query: Vec<(&str, String)> = vec![("ticker", ticker.to_owned())];
                query.push(("subaccount", subaccount.unwrap_or_default().to_string()));
                let url = format!("{}{}", self.base_url, rel_path);
                let resp = self
                    .http
                    .get(&url)
                    .headers(headers)
                    .query(&query)
                    .send()
                    .await
                    .map_err(transport_err)?;
                let body: MarginPositionsEnvelope = parse_json_response(resp).await?;
                let Some(entry) = body
                    .positions
                    .into_iter()
                    .find(|p| p.market_ticker.eq_ignore_ascii_case(ticker))
                else {
                    return Ok(0.0);
                };
                entry.position.parse::<f64>().map_err(|e| KalshiHttpError {
                    status: 200,
                    code: "decode_error".to_owned(),
                    message: format!("invalid Kalshi margin position {:?}: {e}", entry.position),
                    details: String::new(),
                    transport_error: None,
                })
            }
        }
    }

    /// Read available USD balance (and optional portfolio value).
    pub async fn get_balance(
        &self,
        category: KalshiCategory,
        subaccount: Option<u32>,
    ) -> Result<KalshiBalance, KalshiHttpError> {
        let rel_path = match category {
            KalshiCategory::Event => "/portfolio/balance",
            KalshiCategory::Perp => "/margin/balance",
        };
        let headers = self.sign_headers("GET", rel_path)?;
        let subaccount = subaccount.unwrap_or_default();
        let query = match category {
            KalshiCategory::Event => [("subaccount", subaccount.to_string())],
            KalshiCategory::Perp => [("compute_available_balance", "true".to_owned())],
        };
        let url = format!("{}{}", self.base_url, rel_path);
        let resp = self
            .http
            .get(&url)
            .headers(headers)
            .query(&query)
            .send()
            .await
            .map_err(transport_err)?;
        let body: BalanceEnvelope = parse_json_response(resp).await?;
        let available_dollars = match category {
            KalshiCategory::Event => body
                .balance_dollars
                .as_deref()
                .and_then(|s| s.parse::<f64>().ok())
                .or_else(|| body.balance_cents.map(|c| c as f64 / 100.0)),
            KalshiCategory::Perp => body
                .subaccount_balances
                .iter()
                .find(|b| b.subaccount == subaccount)
                .and_then(|b| b.available_balance.parse::<f64>().ok()),
        }
        .filter(|amount| amount.is_finite())
        .ok_or_else(|| KalshiHttpError {
            status: 200,
            code: "decode_error".into(),
            message: format!("missing or invalid available balance for subaccount {subaccount}"),
            details: String::new(),
            transport_error: None,
        })?;
        let portfolio_value_dollars = body
            .portfolio_value_dollars
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        Ok(KalshiBalance {
            available_dollars,
            portfolio_value_dollars,
        })
    }
}

/// Map a Kalshi REST error (`status`, `code`, `details`) to a specific Monte
/// `RejectReason`.
pub fn classify_kalshi_error(err: &KalshiHttpError) -> RejectReason {
    let summary = err.summary();
    if err.status == 429 || err.code.eq_ignore_ascii_case("too_many_requests") {
        return RejectReason::RateLimited(summary);
    }
    let code = err.code.as_str();
    let details_lc = err.details.to_ascii_lowercase();
    let msg_lc = err.message.to_ascii_lowercase();

    match code {
        "invalid_price" => RejectReason::InvalidPrice(summary),
        "invalid_order_size" | "invalid_amend_quantity_for_order" => {
            RejectReason::InvalidSize(summary)
        }
        "not_found" => RejectReason::OrderNotLive(summary),
        "pre_open_cross" => RejectReason::PostOnlyWouldCross(summary),
        "invalid_order" => {
            if details_lc.contains("post only")
                || details_lc.contains("post_only")
                || details_lc.contains("cross")
                || msg_lc.contains("post only")
                || msg_lc.contains("post_only")
            {
                RejectReason::PostOnlyWouldCross(summary)
            } else if details_lc.contains("price") {
                RejectReason::InvalidPrice(summary)
            } else if details_lc.contains("count") || details_lc.contains("size") {
                RejectReason::InvalidSize(summary)
            } else {
                RejectReason::InvalidOrder(summary)
            }
        }
        "invalid_parameters" | "pre_open_order_type_not_allowed" | "order_already_exists" => {
            RejectReason::InvalidOrder(summary)
        }
        "too_many_open_orders" => RejectReason::NoFreeSlot(summary),
        // These 404s say nothing about whether an order is live.
        "insufficient_shard_balance" | "market_not_found" => RejectReason::VenueError(summary),
        _ if err.status == 404 => RejectReason::OrderNotLive(summary),
        _ => RejectReason::VenueError(summary),
    }
}

pub fn side_to_wire(side: Side) -> &'static str {
    match side {
        Side::Buy => "bid",
        Side::Sell => "ask",
    }
}

pub fn parse_fill_side(
    category: KalshiCategory,
    book_side: Option<&str>,
    side: Option<&str>,
    action: Option<&str>,
) -> Result<Side, String> {
    if let Some(bs) = book_side {
        if bs.eq_ignore_ascii_case("bid") || bs.eq_ignore_ascii_case("buy") {
            return Ok(Side::Buy);
        }
        if bs.eq_ignore_ascii_case("ask") || bs.eq_ignore_ascii_case("sell") {
            return Ok(Side::Sell);
        }
    }
    if let Some(s) = side {
        if s.eq_ignore_ascii_case("bid") || s.eq_ignore_ascii_case("buy") {
            return Ok(Side::Buy);
        }
        if s.eq_ignore_ascii_case("ask") || s.eq_ignore_ascii_case("sell") {
            return Ok(Side::Sell);
        }
    }
    match category {
        KalshiCategory::Perp => Err(format!(
            "unrecognized Kalshi perp fill side: book_side={book_side:?} side={side:?}"
        )),
        KalshiCategory::Event => {
            // Legacy event contract fills: buy YES or sell NO => Buy YES; sell YES or buy NO => Sell YES.
            let is_yes = match side {
                Some(s) if s.eq_ignore_ascii_case("yes") => true,
                Some(s) if s.eq_ignore_ascii_case("no") => false,
                other => {
                    return Err(format!(
                        "unrecognized Kalshi event fill side: book_side={book_side:?} side={other:?} action={action:?}"
                    ));
                }
            };
            let is_buy = match action {
                None => true,
                Some(a) if a.eq_ignore_ascii_case("buy") => true,
                Some(a) if a.eq_ignore_ascii_case("sell") => false,
                other => {
                    return Err(format!(
                        "unrecognized Kalshi event fill action: action={other:?}"
                    ));
                }
            };
            Ok(if is_yes == is_buy {
                Side::Buy
            } else {
                Side::Sell
            })
        }
    }
}

fn derive_finest_tick(ranges: &[PriceRange], fallback: Option<&str>) -> String {
    let mut best: Option<(i64, String)> = None;
    for r in ranges {
        if let Ok(ticks) = parse_price_ticks(&r.step) {
            if ticks > 0 && best.as_ref().is_none_or(|(b, _)| ticks < *b) {
                best = Some((ticks, r.step.clone()));
            }
        }
    }
    if let Some((_, step)) = best {
        return step;
    }
    fallback
        .filter(|s| parse_price_ticks(s).is_ok_and(|t| t > 0))
        .unwrap_or("0.0100")
        .to_owned()
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn header_err(e: reqwest::header::InvalidHeaderValue) -> KalshiHttpError {
    KalshiHttpError {
        status: 0,
        code: "invalid_header".to_owned(),
        message: e.to_string(),
        details: String::new(),
        transport_error: Some(e.to_string()),
    }
}

fn transport_err(e: reqwest::Error) -> KalshiHttpError {
    KalshiHttpError {
        status: 0,
        code: "transport_error".to_owned(),
        message: e.to_string(),
        details: String::new(),
        transport_error: Some(e.to_string()),
    }
}

async fn parse_json_response<T: for<'de> Deserialize<'de>>(
    resp: reqwest::Response,
) -> Result<T, KalshiHttpError> {
    let status = resp.status().as_u16();
    let text = resp.text().await.map_err(transport_err)?;
    if !(200..300).contains(&status) {
        let parsed = serde_json::from_str::<KalshiErrorEnvelope>(&text).ok();
        let (code, message, details) = match parsed {
            Some(env) => {
                if let Some(inner) = env.error {
                    (
                        inner.code.unwrap_or_default(),
                        inner.message.unwrap_or_default(),
                        inner.details.unwrap_or_default(),
                    )
                } else {
                    (
                        env.code.unwrap_or_default(),
                        env.message.unwrap_or_else(|| text.clone()),
                        env.details.unwrap_or_default(),
                    )
                }
            }
            None => (String::new(), text, String::new()),
        };
        return Err(KalshiHttpError {
            status,
            code,
            message,
            details,
            transport_error: None,
        });
    }
    serde_json::from_str(&text).map_err(|e| KalshiHttpError {
        status,
        code: "decode_error".to_owned(),
        message: format!("failed to decode Kalshi response: {e}; body={text}"),
        details: String::new(),
        transport_error: Some(e.to_string()),
    })
}

#[derive(Serialize)]
struct CreateOrderBody<'a> {
    ticker: &'a str,
    client_order_id: &'a str,
    side: &'a str,
    count: &'a str,
    price: &'a str,
    time_in_force: &'a str,
    self_trade_prevention_type: &'a str,
    post_only: bool,
    cancel_order_on_pause: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    reduce_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subaccount: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    exchange_index: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    market_version: Option<i32>,
}

#[derive(Serialize)]
struct AmendOrderBody<'a> {
    ticker: &'a str,
    side: &'a str,
    price: &'a str,
    count: &'a str,
    client_order_id: &'a str,
    updated_client_order_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    exchange_index: Option<i32>,
}

#[derive(Deserialize)]
struct KalshiErrorEnvelope {
    #[serde(default)]
    error: Option<KalshiErrorInner>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    details: Option<String>,
}

#[derive(Deserialize)]
struct KalshiErrorInner {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    details: Option<String>,
}

#[derive(Deserialize)]
struct EventMarketEnvelope {
    market: EventMarketWire,
}

#[derive(Deserialize)]
struct EventMarketWire {
    ticker: String,
    #[serde(default)]
    market_id: Option<String>,
    #[serde(default)]
    event_ticker: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    tick_size: Option<String>,
    #[serde(default)]
    price_ranges: Option<Vec<PriceRange>>,
    #[serde(default)]
    fractional_trading_enabled: Option<bool>,
    #[serde(default)]
    exchange_index: Option<i32>,
}

#[derive(Deserialize)]
struct PerpMarketEnvelope {
    market: PerpMarketWire,
}

#[derive(Deserialize)]
struct PerpMarketWire {
    ticker: String,
    #[serde(default)]
    market_id: Option<String>,
    #[serde(default)]
    asset_class: Option<String>,
    #[serde(default)]
    underlying_ticker: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    tick_size: Option<String>,
    #[serde(default)]
    minimum_quantity: Option<String>,
    #[serde(default)]
    fractional_trading_enabled: Option<bool>,
    #[serde(default)]
    contract_size: Option<String>,
    #[serde(default)]
    underlying_multiplier: Option<String>,
    #[serde(default)]
    exchange_index: Option<i32>,
    #[serde(default)]
    market_version: Option<i32>,
}

#[derive(Deserialize)]
struct RestOrdersEnvelope {
    #[serde(default)]
    orders: Vec<RestOrderWire>,
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Deserialize)]
struct RestOrderWire {
    #[serde(alias = "subaccount_number")]
    subaccount: Option<u32>,
    order_id: String,
    #[serde(default)]
    client_order_id: Option<String>,
    #[serde(default)]
    ticker: Option<String>,
    #[serde(default)]
    market_ticker: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    remaining_count_fp: Option<String>,
    #[serde(default)]
    remaining_count: Option<String>,
    #[serde(default)]
    fill_count_fp: Option<String>,
    #[serde(default)]
    fill_count: Option<String>,
    #[serde(default)]
    exchange_index: Option<i32>,
}

#[derive(Deserialize)]
struct RestFillsEnvelope {
    #[serde(default)]
    fills: Vec<RestFillWire>,
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Deserialize)]
struct RestFillWire {
    #[serde(default)]
    trade_id: Option<String>,
    #[serde(default)]
    fill_id: Option<String>,
    order_id: String,
    #[serde(default)]
    client_order_id: Option<String>,
    #[serde(default)]
    ticker: Option<String>,
    #[serde(default)]
    market_ticker: Option<String>,
    #[serde(default)]
    book_side: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    yes_price_dollars: Option<String>,
    #[serde(default)]
    price: Option<String>,
    #[serde(default)]
    count_fp: Option<String>,
    #[serde(default)]
    count: Option<String>,
    #[serde(default, alias = "fees")]
    fee_cost: Option<String>,
    created_time: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    is_taker: Option<bool>,
    #[serde(default)]
    ts_ms: Option<u64>,
    #[serde(default)]
    ts: Option<u64>,
}

#[derive(Deserialize)]
struct EventPositionsEnvelope {
    #[serde(default)]
    market_positions: Vec<EventPositionWire>,
}

#[derive(Deserialize)]
struct EventPositionWire {
    ticker: String,
    #[serde(default)]
    position_fp: Option<String>,
}

#[derive(Deserialize)]
struct MarginPositionsEnvelope {
    #[serde(default)]
    positions: Vec<MarginPositionWire>,
}

#[derive(Deserialize)]
struct MarginPositionWire {
    market_ticker: String,
    position: String,
}

#[derive(Deserialize)]
struct BalanceEnvelope {
    #[serde(default, rename = "balance")]
    balance_cents: Option<i64>,
    #[serde(default)]
    balance_dollars: Option<String>,
    #[serde(default)]
    subaccount_balances: Vec<MarginSubaccountBalance>,
    #[serde(default)]
    portfolio_value_dollars: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MarginSubaccountBalance {
    subaccount: u32,
    available_balance: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn post_only_ioc_is_refused_before_signing() {
        let client = KalshiRestClient::new("http://localhost", None).unwrap();
        let params = KalshiCreateOrderParams {
            ticker: "KXTEST",
            client_order_id: "test",
            side: Side::Buy,
            count: "1.00".into(),
            price: "0.5000".into(),
            time_in_force: "immediate_or_cancel",
            self_trade_prevention: SelfTradePrevention::default(),
            post_only: true,
            cancel_order_on_pause: false,
            reduce_only: false,
            subaccount: None,
            exchange_index: None,
            market_version: None,
        };
        for category in [KalshiCategory::Event, KalshiCategory::Perp] {
            let (timing, result) = client
                .create_order_timed(category, &params, || panic!("unexpected send"))
                .await;
            let error = result.unwrap_err();
            assert_eq!(timing, None);
            assert!(!error.is_ambiguous());
            assert!(matches!(
                classify_kalshi_error(&error),
                RejectReason::InvalidOrder(_)
            ));
        }
    }

    #[test]
    fn classifies_kalshi_reject_codes() {
        let make = |status: u16, code: &str, details: &str| KalshiHttpError {
            status,
            code: code.to_owned(),
            message: String::new(),
            details: details.to_owned(),
            transport_error: None,
        };
        assert!(matches!(
            classify_kalshi_error(&make(400, "invalid_price", "")),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            classify_kalshi_error(&make(400, "invalid_order_size", "")),
            RejectReason::InvalidSize(_)
        ));
        assert!(matches!(
            classify_kalshi_error(&make(400, "invalid_order", "post only cross")),
            RejectReason::PostOnlyWouldCross(_)
        ));
        assert!(matches!(
            classify_kalshi_error(&make(400, "insufficient_balance", "")),
            RejectReason::VenueError(_)
        ));
        assert!(matches!(
            classify_kalshi_error(&make(404, "not_found", "")),
            RejectReason::OrderNotLive(_)
        ));
        for code in ["insufficient_shard_balance", "market_not_found"] {
            assert!(matches!(
                classify_kalshi_error(&make(404, code, "")),
                RejectReason::VenueError(_)
            ));
        }
        assert!(matches!(
            classify_kalshi_error(&make(429, "too_many_requests", "")),
            RejectReason::RateLimited(_)
        ));
        assert!(matches!(
            classify_kalshi_error(&make(409, "market_inactive", "")),
            RejectReason::VenueError(_)
        ));
        assert!(matches!(
            classify_kalshi_error(&make(400, "too_many_open_orders", "")),
            RejectReason::NoFreeSlot(_)
        ));
    }
}
