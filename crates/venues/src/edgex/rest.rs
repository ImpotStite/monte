//! V2 authenticates the sorted field values, independently of JSON key order.
use super::{REST, signing::Fields};
use crate::{signing::hmac, wallet_balances::WalletBalance, worker::now_timestamp_ns};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, Request, StatusCode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::Sha256;
use std::time::Duration;

#[derive(Clone)]
pub struct Account {
    pub account_id: u64,
    pub contract_id: u64,
    pub instrument: String,
    pub api_key: String,
    pub secret: String,
    pub passphrase: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Assets {
    position_list: Vec<Position>,
    collateral_list: Vec<Collateral>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Position {
    contract_id: String,
    open_size: String,
    #[serde(default)]
    is_liquidating: bool,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Collateral {
    coin_id: String,
    amount: String,
}

impl Assets {
    pub fn position(&self, id: &str) -> Result<f64, String> {
        let Some(p) = self.position_list.iter().find(|p| p.contract_id == id) else {
            return Ok(0.);
        };
        if p.is_liquidating {
            return Err("EdgeX liquidation".into());
        }
        p.open_size
            .parse::<f64>()
            .ok()
            .filter(|s| s.is_finite())
            .ok_or_else(|| "invalid position".into())
    }
}
pub struct BalanceSession {
    rt: tokio::runtime::Runtime,
    rest: Rest,
}

impl BalanceSession {
    pub fn new(account: Account) -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            rt,
            rest: Rest::new(account)?,
        })
    }

    pub(crate) fn balances(&self) -> Result<Vec<WalletBalance>, String> {
        let assets: Assets = self
            .rt
            .block_on(self.rest.get("account/getAccountAsset", &[]))?;
        let mut rows = vec![WalletBalance {
            asset: self.rest.account.instrument.clone(),
            amount: assets.position(&self.rest.contract)?.to_string(),
            kind: "position".into(),
        }];
        rows.extend(
            assets
                .collateral_list
                .into_iter()
                .filter(|c| c.coin_id == "1000")
                .map(|c| WalletBalance {
                    asset: "USDC".into(),
                    amount: c.amount,
                    kind: "collateral".into(),
                }),
        );
        Ok(rows)
    }
}

#[derive(Deserialize)]
pub(super) struct Reply<T> {
    pub code: String,
    pub msg: Option<String>,
    pub data: Option<T>,
}
impl<T> Reply<T> {
    pub fn check(self) -> Result<T, String> {
        if self.code != "SUCCESS" {
            return Err(format!("{} {}", self.code, self.msg.unwrap_or_default()));
        }
        self.data.ok_or("empty EdgeX response".into())
    }
}
#[derive(Clone)]
pub(super) struct Rest {
    pub http: Client,
    pub account: Account,
    pub contract: String,
    secret: String,
    pub base: String,
}
pub(super) fn signature(secret: &str, ts: &str, method: &str, path: &str, body: &str) -> String {
    hex::encode(hmac::<Sha256>(
        secret.as_bytes(),
        format!("{ts}{method}{path}{body}").as_bytes(),
    ))
}
pub(super) fn canonical(fields: &Fields) -> String {
    let mut text = String::with_capacity(512);
    for (key, value) in fields {
        if !text.is_empty() {
            text.push('&');
        }
        text.push_str(key);
        text.push('=');
        text.push_str(value);
    }
    text
}
impl Rest {
    pub fn new(account: Account) -> Result<Self, String> {
        let http = Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            http,
            contract: account.contract_id.to_string(),
            secret: STANDARD.encode(&account.secret),
            account,
            base: REST.into(),
        })
    }
    fn request(&self, method: &str, endpoint: &str, canonical: &str) -> reqwest::RequestBuilder {
        let path = format!("/api/v2/private/{endpoint}");
        let ts = (now_timestamp_ns() / 1_000_000).to_string();
        let url = format!("{}{path}", self.base);
        let builder = if method == "GET" {
            self.http.get(url)
        } else {
            self.http.post(url)
        };
        builder
            .header("X-edgeX-Api-Key", &self.account.api_key)
            .header("X-edgeX-Passphrase", &self.account.passphrase)
            .header(
                "X-edgeX-Signature",
                signature(&self.secret, &ts, method, &path, canonical),
            )
            .header("X-edgeX-Timestamp", ts)
    }
    pub async fn execute<T: DeserializeOwned>(&self, request: Request) -> Result<Reply<T>, String> {
        let create = request.url().path().ends_with("/createOrder");
        let response = self
            .http
            .execute(request)
            .await
            .map_err(|e| e.to_string())?;
        let status = response.status();
        // A refused create is a 400 whose body names the reason in `code`.
        let refused = create && status == StatusCode::BAD_REQUEST;
        if !status.is_success() && !refused {
            return Err(format!("EdgeX HTTP {status}"));
        }
        response
            .json()
            .await
            .map_err(|e| format!("invalid EdgeX response, HTTP {status}: {e}"))
    }
    pub async fn get<T: DeserializeOwned>(
        &self,
        endpoint: &str,
        params: &[(&str, &str)],
    ) -> Result<T, String> {
        // Sign raw values, then URL-encode the wire query (including opaque cursors).
        let account = self.account.account_id.to_string();
        let mut fields = vec![("accountId", account.as_str())];
        fields.extend_from_slice(params);
        fields.sort_unstable_by_key(|(key, _)| *key);
        let query = fields
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let request = self
            .request("GET", endpoint, &query)
            .query(&fields)
            .build()
            .map_err(|e| e.to_string())?;
        self.execute(request).await?.check()
    }
    pub fn create(&self, fields: &Fields) -> Result<Request, String> {
        self.request("POST", "order/createOrder", &canonical(fields))
            .json(fields)
            .build()
            .map_err(|e| e.to_string())
    }
    pub fn cancel(&self, client: Option<&str>) -> Result<Request, String> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Cancel<'a> {
            account_id: String,
            #[serde(skip_serializing_if = "Option::is_none")]
            client_order_id_list: Option<[&'a str; 1]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            filter_contract_id_list: Option<[&'a str; 1]>,
        }
        let account_id = self.account.account_id.to_string();
        let (path, key, v) = match client {
            Some(id) => ("order/cancelOrderByClientOrderId", "clientOrderIdList", id),
            None => (
                "order/cancelAllOrder",
                "filterContractIdList",
                self.contract.as_str(),
            ),
        };
        self.request("POST", path, &format!("accountId={account_id}&{key}={v}"))
            .json(&Cancel {
                account_id,
                client_order_id_list: client.map(|id| [id]),
                filter_contract_id_list: client.is_none().then_some([&self.contract]),
            })
            .build()
            .map_err(|e| e.to_string())
    }
}
