//! Extended REST client, API envelopes, and blocking balance fetchers.

use super::budget::RequestBudget;
use super::orders::{WsOrder, WsTrade, map_rest_error};
use super::signing::{MAINNET_DOMAIN, StarknetDomain, TESTNET_DOMAIN};
use super::{
    DEFAULT_REST_URL, DEFAULT_WS_URL, MarketInfo, MarketsResponse, TESTNET_REST_URL,
    TESTNET_WS_URL, USER_AGENT,
};
use crate::wallet_balances::WalletBalance;
use monte_execution::RejectReason;
use reqwest::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtendedNetwork {
    Mainnet,
    Testnet,
}

impl ExtendedNetwork {
    pub fn rest_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_REST_URL,
            Self::Testnet => TESTNET_REST_URL,
        }
    }

    pub fn ws_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_WS_URL,
            Self::Testnet => TESTNET_WS_URL,
        }
    }

    pub fn starknet_domain(self) -> &'static StarknetDomain {
        match self {
            Self::Mainnet => &MAINNET_DOMAIN,
            Self::Testnet => &TESTNET_DOMAIN,
        }
    }
}

#[derive(Clone)]
pub(super) struct RestClient {
    http: reqwest::Client,
    base_url: String,
    api_key: String,
    pub(super) budget: RequestBudget,
}

impl RestClient {
    pub(super) fn new(
        base_url: &str,
        api_key: &str,
        budget: RequestBudget,
    ) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .timeout(HTTP_TIMEOUT)
            .build()
            .map_err(|err| format!("build Extended HTTP client: {err}"))?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            api_key: api_key.to_owned(),
            budget,
        })
    }

    /// Start a request, counting it against the rate limit.
    fn request(&self, method: Method, url: &str) -> reqwest::RequestBuilder {
        self.budget.record();
        self.http
            .request(method, url)
            .header("X-Api-Key", &self.api_key)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    pub(super) async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<T, String> {
        let url = self.url(path);
        let resp = self
            .request(Method::GET, &url)
            .send()
            .await
            .map_err(|err| format!("GET {url}: {err}"))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|err| format!("read {url}: {err}"))?;
        if !status.is_success() {
            return Err(format!("GET {url} returned HTTP {status}: {body}"));
        }
        serde_json::from_str(&body).map_err(|err| format!("parse {url}: {err} (body: {body})"))
    }

    /// Counted when called, not when first polled, so requests started
    /// together all count against the limit. The future owns what it needs.
    pub(super) fn post_raw(
        &self,
        path: &str,
        body: &Value,
    ) -> impl Future<Output = Result<(u16, String), String>> + Send + use<> {
        let url = self.url(path);
        send_raw(
            self.request(Method::POST, &url).json(body),
            format!("POST {url}"),
        )
    }

    /// Counted when called, like [`Self::post_raw`].
    pub(super) fn delete_raw(
        &self,
        path: &str,
    ) -> impl Future<Output = Result<(u16, String), String>> + Send + use<> {
        let url = self.url(path);
        send_raw(self.request(Method::DELETE, &url), format!("DELETE {url}"))
    }

    pub(super) async fn patch_json(&self, path: &str, body: &Value) -> Result<(), String> {
        let url = self.url(path);
        let resp = self
            .request(Method::PATCH, &url)
            .json(body)
            .send()
            .await
            .map_err(|err| format!("PATCH {url}: {err}"))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|err| format!("read {url}: {err}"))?;
        if !status.is_success() {
            return Err(format!("PATCH {url} returned HTTP {status}: {text}"));
        }
        Ok(())
    }

    pub(super) async fn fetch_market(&self, market_name: &str) -> Result<MarketInfo, String> {
        let parsed: MarketsResponse = self
            .get_json(&format!("/api/v1/info/markets?market={market_name}"))
            .await?;
        if parsed.status != "OK" {
            return Err(format!(
                "Extended markets returned status {}",
                parsed.status
            ));
        }
        parsed
            .data
            .into_iter()
            .find(|m| m.name == market_name)
            .ok_or_else(|| format!("Extended lists no market {market_name}"))
    }

    pub(super) async fn fetch_account_info(&self) -> Result<AccountInfoData, String> {
        let resp: ApiEnvelope<AccountInfoData> = self.get_json("/api/v1/user/account/info").await?;
        resp.into_data("account/info")
    }

    pub(super) async fn fetch_fees(&self, market_name: &str) -> Result<(String, String), String> {
        let resp: ApiEnvelope<Vec<FeeRow>> = self
            .get_json(&format!("/api/v1/user/fees?market={market_name}"))
            .await?;
        let rows = resp.into_data("user/fees")?;
        if let Some(row) = rows.into_iter().find(|r| r.market == market_name) {
            return Ok((row.maker_fee_rate, row.taker_fee_rate));
        }
        // Fallback to Tier 1 crypto perp / spot defaults if market row is omitted.
        Ok(("0.00000".to_owned(), "0.00055".to_owned()))
    }

    pub(super) async fn fetch_open_orders(
        &self,
        market: Option<&str>,
    ) -> Result<Vec<WsOrder>, String> {
        let path = match market {
            Some(m) => format!("/api/v1/user/orders?market={m}"),
            None => "/api/v1/user/orders".to_owned(),
        };
        let resp: ApiEnvelope<Vec<WsOrder>> = self.get_json(&path).await?;
        resp.into_data("user/orders")
    }

    /// The 100 orders that ended last. By default Extended sorts by order ID.
    pub(super) async fn fetch_order_history(&self, market: &str) -> Result<Vec<WsOrder>, String> {
        let resp: ApiEnvelope<Vec<WsOrder>> = self
            .get_json(&format!(
                "/api/v1/user/orders/history?market={market}&sort=UPDATED_AT&limit=100"
            ))
            .await?;
        resp.into_data("user/orders/history")
    }

    pub(super) async fn fetch_trades(&self, market: &str) -> Result<Vec<WsTrade>, String> {
        let resp: ApiEnvelope<Vec<WsTrade>> = self
            .get_json(&format!("/api/v1/user/trades?market={market}&limit=100"))
            .await?;
        resp.into_data("user/trades")
    }

    pub(super) async fn fetch_perp_position(&self, market: &str) -> Result<f64, String> {
        let resp: ApiEnvelope<Vec<PositionRow>> = self
            .get_json(&format!("/api/v1/user/positions?market={market}"))
            .await?;
        let rows = resp.into_data("user/positions")?;
        let mut net = 0.0;
        for row in rows {
            if row.market != market {
                continue;
            }
            let size: f64 = row
                .size
                .parse()
                .map_err(|err| format!("invalid Extended position size {:?}: {err}", row.size))?;
            match row.side.as_str() {
                "LONG" => net += size,
                "SHORT" => net -= size,
                other => return Err(format!("unknown Extended position side {other:?}")),
            }
        }
        Ok(net)
    }

    pub(super) async fn mass_cancel_market(&self, market: &str) -> Result<(), String> {
        let (status, text) = self
            .post_raw(
                "/api/v1/user/order/massCancel",
                &json!({ "markets": [market] }),
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(format!("massCancel HTTP {status}: {text}"));
        }
        Ok(())
    }

    pub(super) async fn set_deadmanswitch(&self, countdown_secs: u64) -> Result<(), String> {
        let url = self.url(&format!(
            "/api/v1/user/deadmanswitch?countdownTime={countdown_secs}"
        ));
        let resp = self
            .request(Method::POST, &url)
            .send()
            .await
            .map_err(|err| format!("POST {url}: {err}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("deadmanswitch HTTP {status}: {text}"));
        }
        Ok(())
    }
}

async fn send_raw(request: reqwest::RequestBuilder, what: String) -> Result<(u16, String), String> {
    let resp = request
        .send()
        .await
        .map_err(|err| format!("{what}: {err}"))?;
    let status = resp.status().as_u16();
    let text = resp
        .text()
        .await
        .map_err(|err| format!("read {what}: {err}"))?;
    Ok((status, text))
}

fn none<T>() -> Option<T> {
    None
}

#[derive(Deserialize)]
pub(super) struct ApiEnvelope<T> {
    pub(super) status: String,
    #[serde(default = "none")]
    pub(super) data: Option<T>,
    #[serde(default)]
    pub(super) error: Option<ApiErrorBody>,
}

impl<T> ApiEnvelope<T> {
    pub(super) fn into_data(self, endpoint: &str) -> Result<T, String> {
        if self.status != "OK" {
            let msg = self
                .error
                .map(|e| format!("code={} {}", e.code, e.message))
                .unwrap_or_else(|| self.status.clone());
            return Err(format!("Extended {endpoint} error: {msg}"));
        }
        self.data
            .ok_or_else(|| format!("Extended {endpoint} returned OK with missing data"))
    }
}

#[derive(Deserialize)]
pub(super) struct ApiErrorBody {
    pub(super) code: i64,
    #[serde(default)]
    pub(super) message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AccountInfoData {
    #[serde(default)]
    pub(super) status: String,
    pub(super) l2_key: String,
    l2_vault: Value,
}

impl AccountInfoData {
    pub(super) fn vault_u32(&self) -> Result<u32, String> {
        match &self.l2_vault {
            Value::Number(n) => n
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| format!("invalid Extended l2Vault {n}")),
            Value::String(s) => s
                .trim()
                .parse::<u32>()
                .map_err(|err| format!("invalid Extended l2Vault {s:?}: {err}")),
            other => Err(format!("unexpected Extended l2Vault JSON {other}")),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct FeeRow {
    pub(super) market: String,
    pub(super) maker_fee_rate: String,
    pub(super) taker_fee_rate: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PositionRow {
    pub(super) market: String,
    pub(super) side: String,
    pub(super) size: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PlaceOrderData {
    pub(super) id: u64,
}

/// Read Extended collateral wallet balance (excluding unrealized PnL) and optional perp position.
pub fn fetch_extended_balance_blocking(
    rest_url: &str,
    api_key: &str,
    market: Option<&str>,
) -> Result<(f64, Option<f64>), String> {
    let client = reqwest::blocking::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(HTTP_TIMEOUT)
        .build()
        .map_err(|err| format!("build Extended blocking HTTP client: {err}"))?;
    let base = rest_url.trim_end_matches('/');

    // GET /api/v1/user/balance returns 404 when balance is 0.
    let bal_url = format!("{base}/api/v1/user/balance");
    let bal_resp = client
        .get(&bal_url)
        .header("X-Api-Key", api_key)
        .send()
        .map_err(|err| format!("GET {bal_url}: {err}"))?;
    let wallet_balance = if bal_resp.status().as_u16() == 404 {
        0.0
    } else if !bal_resp.status().is_success() {
        return Err(format!("GET {bal_url} returned HTTP {}", bal_resp.status()));
    } else {
        #[derive(Deserialize)]
        struct BalData {
            balance: String,
        }
        let body = bal_resp.text().map_err(|e| e.to_string())?;
        let env: ApiEnvelope<BalData> =
            serde_json::from_str(&body).map_err(|e| format!("parse {bal_url}: {e}"))?;
        let data = env.into_data("user/balance")?;
        data.balance
            .parse::<f64>()
            .map_err(|e| format!("invalid Extended balance {:?}: {e}", data.balance))?
    };

    let position = if let Some(market_name) = market {
        let pos_url = format!("{base}/api/v1/user/positions?market={market_name}");
        let pos_resp = client
            .get(&pos_url)
            .header("X-Api-Key", api_key)
            .send()
            .map_err(|err| format!("GET {pos_url}: {err}"))?;
        if !pos_resp.status().is_success() {
            return Err(format!("GET {pos_url} returned HTTP {}", pos_resp.status()));
        }
        let body = pos_resp.text().map_err(|e| e.to_string())?;
        let env: ApiEnvelope<Vec<PositionRow>> =
            serde_json::from_str(&body).map_err(|e| format!("parse {pos_url}: {e}"))?;
        let rows = env.into_data("user/positions")?;
        let mut net = 0.0;
        for row in rows {
            if row.market != market_name {
                continue;
            }
            let sz: f64 = row
                .size
                .parse()
                .map_err(|e| format!("invalid Extended position size {:?}: {e}", row.size))?;
            match row.side.as_str() {
                "LONG" => net += sz,
                "SHORT" => net -= sz,
                other => return Err(format!("unknown Extended position side {other:?}")),
            }
        }
        Some(net)
    } else {
        None
    };

    Ok((wallet_balance, position))
}

/// Read Extended account's base spot balance for `asset` (e.g. `"BTC"`).
pub fn fetch_extended_spot_balance_blocking(
    rest_url: &str,
    api_key: &str,
    asset: &str,
) -> Result<f64, String> {
    let client = reqwest::blocking::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(HTTP_TIMEOUT)
        .build()
        .map_err(|err| format!("build Extended blocking HTTP client: {err}"))?;
    let url = format!(
        "{}/api/v1/user/spot/balances",
        rest_url.trim_end_matches('/')
    );
    let resp = client
        .get(&url)
        .header("X-Api-Key", api_key)
        .send()
        .map_err(|err| format!("GET {url}: {err}"))?;
    if resp.status().as_u16() == 404 {
        return Ok(0.0);
    }
    if !resp.status().is_success() {
        return Err(format!("GET {url} returned HTTP {}", resp.status()));
    }
    #[derive(Deserialize)]
    struct SpotBalRow {
        asset: String,
        balance: String,
    }
    let body = resp.text().map_err(|e| e.to_string())?;
    let env: ApiEnvelope<Vec<SpotBalRow>> =
        serde_json::from_str(&body).map_err(|e| format!("parse {url}: {e}"))?;
    let rows = env.into_data("user/spot/balances")?;
    for row in rows {
        if row.asset.eq_ignore_ascii_case(asset) {
            return row
                .balance
                .parse::<f64>()
                .map_err(|e| format!("invalid Extended spot balance {:?}: {e}", row.balance));
        }
    }
    Ok(0.0)
}

/// Parameters needed to read Extended account balances and positions.
#[derive(Clone, Debug)]
pub struct ExtendedBalanceParams {
    pub rest_url: String,
    pub api_key: String,
    pub market_name: String,
    pub instrument: String,
    pub base: String,
    pub is_perp: bool,
}

/// Read Extended balances and optional perp position for wallet telemetry.
///
/// Spot returns `[base, USDC]` so `venue_position::AccountRead::BaseBalance`
/// reads `balances[0]` as the base balance and `WalletSnapshot::value_deposits`
/// values `base * mark + quote`. Perpetuals return `USDC` with
/// `kind: "deposited collateral"` plus the signed perp position.
pub fn read_extended_wallet_balances(
    params: &ExtendedBalanceParams,
) -> Result<Vec<WalletBalance>, String> {
    let market_filter = params.is_perp.then_some(params.market_name.as_str());
    let (wallet_balance, position) =
        fetch_extended_balance_blocking(&params.rest_url, &params.api_key, market_filter)?;
    if params.is_perp {
        let mut out = vec![WalletBalance {
            asset: "USDC".into(),
            amount: wallet_balance.to_string(),
            kind: "deposited collateral".into(),
        }];
        if let Some(pos) = position {
            out.push(WalletBalance {
                asset: params.instrument.clone(),
                amount: pos.to_string(),
                kind: "position".into(),
            });
        }
        Ok(out)
    } else {
        let spot_bal =
            fetch_extended_spot_balance_blocking(&params.rest_url, &params.api_key, &params.base)?;
        Ok(vec![
            WalletBalance {
                asset: params.base.clone(),
                amount: spot_bal.to_string(),
                kind: "deposited".into(),
            },
            WalletBalance {
                asset: "USDC".into(),
                amount: wallet_balance.to_string(),
                kind: "deposited".into(),
            },
        ])
    }
}

/// Select the non-negative fee upper bound to sign on Extended orders
/// (`max(maker, taker, 0)`), avoiding signing failures on negative maker rebates.
pub(super) fn select_max_fee_rate(maker: &str, taker: &str) -> Result<String, String> {
    let m: f64 = maker
        .trim()
        .parse()
        .map_err(|e| format!("invalid Extended makerFeeRate {maker:?}: {e}"))?;
    let t: f64 = taker
        .trim()
        .parse()
        .map_err(|e| format!("invalid Extended takerFeeRate {taker:?}: {e}"))?;
    if !m.is_finite() || !t.is_finite() {
        return Err(format!(
            "non-finite Extended fee rates maker={maker:?} taker={taker:?}"
        ));
    }
    if m.max(t) <= 0.0 {
        Ok("0".to_owned())
    } else if t >= m {
        Ok(taker.trim().to_owned())
    } else {
        Ok(maker.trim().to_owned())
    }
}

pub(super) fn parse_rest_reject(
    http_status: u16,
    body: &str,
    is_replace: bool,
    is_cancel: bool,
) -> Option<RejectReason> {
    if let Ok(env) = serde_json::from_str::<ApiEnvelope<Value>>(body) {
        if env.status == "OK" && (200..300).contains(&http_status) {
            return None;
        }
        let code = env.error.as_ref().map(|e| e.code);
        let msg = env
            .error
            .as_ref()
            .map(|e| e.message.as_str())
            .unwrap_or(body);
        return Some(map_rest_error(
            http_status,
            code,
            msg,
            is_replace,
            is_cancel,
        ));
    }
    if (200..300).contains(&http_status) {
        return None;
    }
    Some(map_rest_error(
        http_status,
        None,
        body,
        is_replace,
        is_cancel,
    ))
}
