//! Lighter's REST API for one account: reads, and sending signed batches.

use super::super::orders::{OutgoingBatch, RATE_LIMITED, SendReply, TOO_MANY_REQUESTS};
use serde_json::Value;
use std::time::Duration;

/// Bounds each read.
const READ_TIMEOUT: Duration = Duration::from_secs(15);
/// Bounds a send: past it, whether the batch arrived is unknown.
const SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// The most orders `accountInactiveOrders` returns at once.
const INACTIVE_ORDERS_PAGE: u32 = 100;
/// The most trades `trades` returns at once.
const TRADES_PAGE: u32 = 100;

#[derive(Debug)]
pub(in crate::lighter) struct RateLimited;

#[derive(Clone)]
pub(crate) struct Rest {
    client: reqwest::Client,
    rest_url: String,
    pub(crate) account_index: i64,
    pub(crate) api_key_index: u8,
}

impl Rest {
    pub(crate) fn new(
        rest_url: &str,
        account_index: i64,
        api_key_index: u8,
    ) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(READ_TIMEOUT)
            .tcp_nodelay(true)
            .tcp_keepalive(Some(Duration::from_secs(30)))
            .tcp_keepalive_interval(Some(Duration::from_secs(10)))
            .build()
            .map_err(|error| format!("cannot build the Lighter REST client: {error}"))?;
        Ok(Self {
            client,
            rest_url: rest_url.trim_end_matches('/').to_owned(),
            account_index,
            api_key_index,
        })
    }

    /// GET `path` with `query`, authorized by `auth` where given. A reply
    /// whose `code` is not 200 is an error.
    pub(crate) async fn get(
        &self,
        path: &str,
        query: &[(&str, String)],
        auth: Option<&str>,
    ) -> Result<Value, String> {
        let url = format!("{}/api/v1/{path}", self.rest_url);
        let mut request = self.client.get(&url).query(query);
        if let Some(auth) = auth {
            request = request.header("authorization", auth);
        }
        let response = request
            .send()
            .await
            .map_err(|error| format!("Lighter {path}: {}", error.without_url()))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|error| format!("Lighter {path}: {}", error.without_url()))?;
        let body: Value = serde_json::from_str(&text)
            .map_err(|_| format!("Lighter {path} ({status}): {text}"))?;
        if !status.is_success() || body.get("code").is_some_and(|code| code != 200) {
            return Err(format!("Lighter {path} refused ({status}): {text}"));
        }
        Ok(body)
    }

    /// Send `batch`. `Err` means its outcome is unknown: the request may or
    /// may not have reached the venue.
    pub(crate) async fn send(&self, batch: &OutgoingBatch) -> Result<SendReply, String> {
        let (path, fields) = batch.request();
        let url = format!("{}/api/v1/{path}", self.rest_url);
        let response = self
            .client
            .post(&url)
            .timeout(SEND_TIMEOUT)
            .form(&fields)
            .send()
            .await
            .map_err(|error| format!("Lighter {path}: {}", error.without_url()))?;
        let status = response.status();
        // A gateway can fail after forwarding the transaction. Keep its
        // hash eligible for recovery even if the error body looks definitive.
        let unknown = || format!("Lighter {path} ({status}): unknown submission outcome");
        if !status.is_success() && !status.is_client_error() {
            return Err(unknown());
        }
        let text = response.text().await.unwrap_or_default();
        let body = serde_json::from_str::<Value>(&text).unwrap_or(Value::Null);
        let code = match body["code"].as_i64() {
            // A 429 is definitive even if the response body is unreadable.
            _ if status == reqwest::StatusCode::TOO_MANY_REQUESTS => RATE_LIMITED,
            Some(200) if status.is_success() => return Ok(SendReply::Accepted(body)),
            // Lighter application errors use five-digit codes. An HTTP
            // status echoed by an intermediary is not a venue refusal.
            Some(code @ 10000..=99999) => code,
            _ => return Err(unknown()),
        };
        Ok(SendReply::Refused {
            code: Some(code),
            message: body["message"]
                .as_str()
                .map_or_else(|| format!("{status}: {text}"), str::to_owned),
        })
    }

    pub(super) async fn maker_only_indexes(&self, auth: &str) -> Result<Vec<u8>, String> {
        let body = self
            .get(
                "getMakerOnlyApiKeys",
                &[("account_index", self.account_index.to_string())],
                Some(auth),
            )
            .await?;
        serde_json::from_value(body["api_key_indexes"].clone())
            .map_err(|_| "Lighter returned invalid maker-only indexes".to_string())
    }

    /// The API key's next transaction nonce.
    pub(crate) async fn next_nonce(&self) -> Result<i64, String> {
        let reply = self
            .get(
                "nextNonce",
                &[
                    ("account_index", self.account_index.to_string()),
                    ("api_key_index", self.api_key_index.to_string()),
                ],
                None,
            )
            .await?;
        reply["nonce"]
            .as_i64()
            .ok_or_else(|| format!("Lighter nextNonce: unexpected reply {reply}"))
    }

    /// The public key the venue holds for the API key, lowercase hex without
    /// `0x`.
    pub(crate) async fn api_key_public(&self) -> Result<String, String> {
        let reply = self
            .get(
                "apikeys",
                &[
                    ("account_index", self.account_index.to_string()),
                    ("api_key_index", self.api_key_index.to_string()),
                ],
                None,
            )
            .await?;
        reply["api_keys"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|key| key["api_key_index"].as_u64() == Some(u64::from(self.api_key_index)))
            .and_then(|key| key["public_key"].as_str())
            .map(|key| key.trim_start_matches("0x").to_ascii_lowercase())
            .ok_or_else(|| {
                format!(
                    "Lighter account {} has no API key {}",
                    self.account_index, self.api_key_index
                )
            })
    }

    /// The account, as `account` describes it: its positions and collateral.
    pub(crate) async fn account(&self) -> Result<Value, String> {
        self.get(
            "account",
            &[
                ("by", "index".to_owned()),
                ("value", self.account_index.to_string()),
            ],
            None,
        )
        .await
    }

    /// The account's resting orders, on `market_index` or, with `None`, on
    /// every market.
    pub(crate) async fn active_orders(
        &self,
        market_index: Option<i64>,
        auth: &str,
    ) -> Result<Vec<Value>, String> {
        let mut query = vec![("account_index", self.account_index.to_string())];
        if let Some(market) = market_index {
            query.push(("market_id", market.to_string()));
        }
        let reply = self.get("accountActiveOrders", &query, Some(auth)).await?;
        orders_of(&reply, "accountActiveOrders")
    }

    /// Optional evidence for an unresolved submission. A missing transaction,
    /// a failed lookup or a reply for another hash proves nothing.
    pub(in crate::lighter) async fn transaction(
        &self,
        hash: &str,
    ) -> Result<Option<Value>, RateLimited> {
        let url = format!("{}/api/v1/tx", self.rest_url);
        let request = self
            .client
            .get(url)
            .query(&[("by", "hash"), ("value", hash)])
            .timeout(Duration::from_millis(250));
        let Ok(response) = request.send().await else {
            return Ok(None);
        };
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(RateLimited);
        }
        let Ok(tx) = response.json::<Value>().await else {
            return Ok(None);
        };
        if matches!(tx["code"].as_i64(), Some(RATE_LIMITED | TOO_MANY_REQUESTS)) {
            return Err(RateLimited);
        }
        let returned = tx["hash"].as_str().unwrap_or_default();
        Ok((status.is_success()
            && tx["code"] == 200
            && returned.strip_prefix("0x").unwrap_or(returned) == hash)
            .then_some(tx))
    }

    /// The account's most recently ended orders on `market_index`.
    pub(crate) async fn inactive_orders(
        &self,
        market_index: i64,
        auth: &str,
    ) -> Result<Vec<Value>, String> {
        let reply = self
            .get(
                "accountInactiveOrders",
                &[
                    ("account_index", self.account_index.to_string()),
                    ("market_id", market_index.to_string()),
                    ("limit", INACTIVE_ORDERS_PAGE.to_string()),
                ],
                Some(auth),
            )
            .await?;
        orders_of(&reply, "accountInactiveOrders")
    }

    /// The account's trades on `market_index` from `since_ms` on, newest
    /// first, every page.
    pub(crate) async fn trades_since(
        &self,
        market_index: i64,
        since_ms: u64,
        auth: &str,
    ) -> Result<Vec<Value>, String> {
        let mut trades = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut query = vec![
                ("account_index", self.account_index.to_string()),
                ("market_id", market_index.to_string()),
                ("sort_by", "timestamp".to_owned()),
                ("limit", TRADES_PAGE.to_string()),
            ];
            if let Some(cursor) = &cursor {
                query.push(("cursor", cursor.clone()));
            }
            let reply = self.get("trades", &query, Some(auth)).await?;
            let page = reply["trades"]
                .as_array()
                .ok_or_else(|| format!("Lighter trades: unexpected reply {reply}"))?;
            let reached = page
                .iter()
                .filter_map(|trade| trade["timestamp"].as_u64())
                .any(|ms| ms < since_ms);
            trades.extend(
                page.iter()
                    .filter(|trade| trade["timestamp"].as_u64().is_none_or(|ms| ms >= since_ms))
                    .cloned(),
            );
            cursor = reply["next_cursor"]
                .as_str()
                .filter(|cursor| !cursor.is_empty())
                .map(str::to_owned);
            if reached || page.len() < TRADES_PAGE as usize || cursor.is_none() {
                return Ok(trades);
            }
        }
    }
}

fn orders_of(reply: &Value, path: &str) -> Result<Vec<Value>, String> {
    reply["orders"]
        .as_array()
        .cloned()
        .ok_or_else(|| format!("Lighter {path}: unexpected reply {reply}"))
}
