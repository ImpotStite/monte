//! QFEX REST client for authenticated account queries (`GET /user/positions`)
//! and wallet telemetry.

use crate::qfex::signing::{QfexCredentials, build_rest_auth_headers, random_nonce_hex};
use crate::wallet_balances::WalletBalance;
use serde::Deserialize;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// One position entry from `GET /user/positions`.
#[allow(dead_code)]
#[derive(Clone, Debug, Deserialize)]
pub struct UserPosition {
    pub symbol: String,
    pub position: f64,
    #[serde(default)]
    pub average_price: f64,
    #[serde(default)]
    pub realised_pnl: f64,
    #[serde(default)]
    pub unrealised_pnl: f64,
    #[serde(default)]
    pub net_funding: f64,
    #[serde(default)]
    pub open_orders: i64,
    #[serde(default)]
    pub open_quantity: f64,
    #[serde(default)]
    pub leverage: f64,
    #[serde(default)]
    pub margin: f64,
    #[serde(default)]
    pub maintenance_margin: f64,
}

/// Account balance snapshot from `GET /user/positions`.
#[allow(dead_code)]
#[derive(Clone, Debug, Default, Deserialize)]
pub struct UserBalance {
    #[serde(default)]
    pub available_balance: f64,
    #[serde(default)]
    pub deposit: f64,
    #[serde(default)]
    pub net_deposits: f64,
    #[serde(default)]
    pub order_margin: f64,
    #[serde(default)]
    pub position_margin: f64,
    #[serde(default)]
    pub realised_pnl: f64,
    #[serde(default)]
    pub unrealised_pnl: f64,
    #[serde(default)]
    pub net_funding: f64,
    #[serde(default)]
    pub builder_rewards: f64,
}

/// Response body of `GET /user/positions`.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct UserPositionsResponse {
    #[serde(default)]
    pub balance: UserBalance,
    #[serde(default)]
    pub positions: Option<Vec<UserPosition>>,
}

impl UserPositionsResponse {
    /// Signed base position for `venue_symbol`, summing cross and any linked
    /// isolated entries (or `0.0` when absent).
    pub fn position_for(&self, venue_symbol: &str) -> f64 {
        self.positions
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter(|p| p.symbol == venue_symbol)
            .map(|p| p.position)
            .sum()
    }
}

/// Authenticated QFEX REST client (HMAC-SHA256 headers).
#[derive(Clone)]
pub struct QfexRestClient {
    http: reqwest::Client,
    base_url: String,
    creds: QfexCredentials,
}

impl QfexRestClient {
    pub fn new(base_url: impl Into<String>, creds: QfexCredentials) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|err| format!("failed to build QFEX REST client: {err}"))?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            creds,
        })
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// `GET /user/positions`: returns the authenticated account's cached
    /// positions and balance snapshot.
    pub async fn fetch_user_positions(&self) -> Result<UserPositionsResponse, String> {
        let url = format!("{}/user/positions", self.base_url);
        let nonce = random_nonce_hex();
        let unix_ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|err| format!("system clock before UNIX_EPOCH: {err}"))?
            .as_secs();
        let headers = build_rest_auth_headers(&self.creds, &nonce, unix_ts);
        let mut req = self
            .http
            .get(&url)
            .header(reqwest::header::USER_AGENT, "monte-order-entry");
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| format!("QFEX GET /user/positions failed: {err}"))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|err| format!("QFEX GET /user/positions body read failed: {err}"))?;
        if !status.is_success() {
            return Err(format!(
                "QFEX GET /user/positions returned {status}: {body}"
            ));
        }
        serde_json::from_str(&body)
            .map_err(|err| format!("bad QFEX /user/positions JSON: {err}: {body}"))
    }

    /// Format account balances and target instrument position for wallet
    /// telemetry (`BalanceReader`).
    pub async fn fetch_wallet_balances(
        &self,
        venue_symbol: &str,
        instrument: &str,
    ) -> Result<Vec<WalletBalance>, String> {
        let data = self.fetch_user_positions().await?;
        let position = data.position_for(venue_symbol);
        let b = &data.balance;
        let equity = b.available_balance + b.order_margin + b.position_margin;
        Ok(vec![
            WalletBalance {
                asset: "USD".to_string(),
                amount: format!("{:.6}", b.available_balance),
                kind: "available".to_string(),
            },
            WalletBalance {
                asset: "USD".to_string(),
                amount: format!("{equity:.6}"),
                kind: "equity".to_string(),
            },
            WalletBalance {
                asset: "USD".to_string(),
                amount: format!("{:.6}", b.position_margin + b.order_margin),
                kind: "margin_used".to_string(),
            },
            WalletBalance {
                asset: instrument.to_string(),
                amount: format!("{position}"),
                kind: "position".to_string(),
            },
        ])
    }
}

/// Parameters for reading QFEX wallet balances over REST.
#[derive(Clone, Debug)]
pub struct QfexBalanceParams {
    pub rest_url: String,
    pub venue_symbol: String,
    pub instrument: String,
    pub credentials: QfexCredentials,
}

/// Blocking helper for `BalanceReader` (`wallet_balances.rs`).
pub(crate) fn read_wallet_balances_blocking(
    params: &QfexBalanceParams,
) -> Result<Vec<WalletBalance>, crate::evm::EvmError> {
    let client = QfexRestClient::new(&params.rest_url, params.credentials.clone())
        .map_err(crate::evm::EvmError::new)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| crate::evm::EvmError::new(format!("tokio runtime error: {err}")))?;
    rt.block_on(client.fetch_wallet_balances(&params.venue_symbol, &params.instrument))
        .map_err(crate::evm::EvmError::new)
}

/// Blocking helper to fetch the starting position for one QFEX symbol.
pub fn fetch_position_blocking(
    rest_url: &str,
    venue_symbol: &str,
    credentials: &QfexCredentials,
) -> Result<f64, String> {
    let client = QfexRestClient::new(rest_url, credentials.clone())?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| format!("tokio runtime error: {err}"))?;
    let resp = rt.block_on(client.fetch_user_positions())?;
    Ok(resp.position_for(venue_symbol))
}

/// Blocking helper to fetch a single QFEX `MarketDefinition` from `/refdata`.
pub fn fetch_definition_blocking(
    rest_url: &str,
    venue_symbol: &str,
) -> Result<crate::qfex::MarketDefinition, String> {
    let http = reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|err| format!("failed to build QFEX HTTP client: {err}"))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| format!("tokio runtime error: {err}"))?;
    rt.block_on(crate::qfex::resolve_market(&http, rest_url, venue_symbol))
}
