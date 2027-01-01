//! Arcus account reads, and the signed requests sent outside the trading
//! session: cancels while starting or stopping, and the dead-man switch.
use super::MarketInfo;
use super::signing::{ArcusAccount, ArcusKey, RequestClock, action_message, cancel_message};
use super::wire::{Answer, ApiError, CancelPayload, FillRow, OrderRow, ThrottleScope, answer};
use crate::wallet_balances::WalletBalance;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// The venue's largest page.
pub(super) const PAGE: usize = 1_000;
/// Far more than an account does in the few minutes any listing covers.
const MAX_ROWS: usize = 100_000;
/// The venue refuses a signature more than 30 s from its clock.
const MAX_CLOCK_SKEW_NS: u64 = 5_000_000_000;

/// The IP allowance every request shares, the trading socket's included.
/// Nothing may be sent before the instant it holds.
#[derive(Clone, Default)]
pub(super) struct IpLimit(Arc<Mutex<Option<Instant>>>);

impl IpLimit {
    pub(super) fn until(&self) -> Option<Instant> {
        let until = *self.0.lock().expect("not poisoned");
        until.filter(|&until| until > Instant::now())
    }

    pub(super) fn throttled(&self, wait: Duration) {
        let mut until = self.0.lock().expect("not poisoned");
        *until = (*until).max(Some(Instant::now() + wait));
    }
}

#[derive(Clone)]
pub(super) struct Rest {
    http: reqwest::Client,
    base: String,
    pub(super) account: ArcusAccount,
    pub(super) key: ArcusKey,
    pub(super) clock: Arc<RequestClock>,
    pub(super) ip: IpLimit,
}

#[derive(Deserialize)]
struct Position {
    size: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiKeyRow {
    api_key: String,
    account_index: Option<u8>,
    #[serde(default)]
    all_subaccounts: bool,
    status: String,
    /// Epoch milliseconds.
    valid_until: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SwitchPayload<'a> {
    account_index: u8,
    address: &'a str,
    market_id: u32,
    /// Epoch microseconds. Without one the request disarms the switch.
    #[serde(skip_serializing_if = "Option::is_none")]
    time: Option<u64>,
}

/// Read the account's equity and its position in `market`. Both are public.
pub(crate) fn read_balances(
    rest_url: &str,
    account: &ArcusAccount,
    market: &str,
    instrument: &str,
) -> Result<Vec<WalletBalance>, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("cannot start the async runtime: {error}"))?;
    // These reads are not signed, so the key goes unused.
    let rest = Rest::new(rest_url, account.clone(), ArcusKey::unused())?;
    runtime.block_on(async {
        let market = rest.market(market).await?;
        Ok(vec![
            WalletBalance {
                asset: "USDG".into(),
                amount: rest.equity().await?,
                kind: "deposited collateral".into(),
            },
            WalletBalance {
                asset: instrument.to_owned(),
                amount: rest.position(market.market_id).await?,
                kind: "position".into(),
            },
        ])
    })
}

impl Rest {
    pub(super) fn new(base: &str, account: ArcusAccount, key: ArcusKey) -> Result<Self, String> {
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent("monte-order-entry")
                .timeout(REQUEST_TIMEOUT)
                .build()
                .map_err(|error| format!("cannot build the Arcus HTTP client: {error}"))?,
            base: base.trim_end_matches('/').to_owned(),
            account,
            key,
            clock: Arc::default(),
            ip: IpLimit::default(),
        })
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<(u16, String), String> {
        while let Some(until) = self.ip.until() {
            sleep_until(until).await;
        }
        let fail = |error: reqwest::Error| format!("Arcus request failed: {}", error.without_url());
        let response = request.send().await.map_err(fail)?;
        let status = response.status().as_u16();
        let body = response.text().await.map_err(fail)?;
        Ok((status, body))
    }

    /// Read what a reply means, and hold later requests back if it is a
    /// throttle on the IP.
    fn answer(&self, status: u16, body: &str) -> Answer {
        let error = if (200..300).contains(&status) {
            ApiError::default()
        } else {
            serde_json::from_str(body).unwrap_or_else(|_| ApiError {
                message: body.chars().take(200).collect(),
                ..ApiError::default()
            })
        };
        let answer = answer(status, error, None);
        if let Answer::Throttled(ThrottleScope::Ip, wait, _) = answer {
            self.ip.throttled(wait);
        }
        answer
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, String> {
        let what = path.split('?').next().unwrap_or(path);
        let (status, body) = self
            .send(self.http.get(format!("{}{path}", self.base)))
            .await?;
        match self.answer(status, &body) {
            Answer::Acknowledged(_) => {
                serde_json::from_str(&body).map_err(|error| format!("bad Arcus {what}: {error}"))
            }
            refused => Err(format!("Arcus {what} refused: {refused:?}")),
        }
    }

    async fn post(
        &self,
        path: &str,
        body: String,
        timestamp: u64,
        signature: String,
    ) -> Result<Answer, String> {
        let request = self
            .http
            .post(format!("{}{path}", self.base))
            .header("Content-Type", "application/json")
            .header("X-API-Key", self.key.api_key())
            .header("X-Timestamp", timestamp)
            .header("X-Signature", signature)
            .body(body);
        let (status, body) = self.send(request).await?;
        Ok(self.answer(status, &body))
    }

    fn account_query(&self) -> String {
        format!(
            "address={}&accountIndex={}",
            self.account.address(),
            self.account.index
        )
    }

    pub(super) async fn market(&self, name: &str) -> Result<MarketInfo, String> {
        let listed: super::Markets = self.get("/v1/markets").await?;
        listed
            .markets
            .into_iter()
            .find(|market| market.market_display_name == name)
            .ok_or_else(|| format!("Arcus lists no {name}"))
    }

    /// Refuse to start on a clock the venue would refuse signatures from, or
    /// that would set the dead-man switch to the wrong time.
    pub(super) async fn check_clock(&self) -> Result<(), String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Time {
            time_ns: u64,
        }
        let before = crate::worker::now_timestamp_ns();
        let Time { time_ns } = self.get("/v1/time").await?;
        let after = crate::worker::now_timestamp_ns();
        if time_ns + MAX_CLOCK_SKEW_NS < before || time_ns > after + MAX_CLOCK_SKEW_NS {
            return Err(format!(
                "this host's clock is {} ms from Arcus's",
                (i128::from(before) - i128::from(time_ns)) / 1_000_000
            ));
        }
        Ok(())
    }

    /// Check the key trades this account. Returns when it expires, in epoch
    /// milliseconds.
    pub(super) async fn check_key(&self) -> Result<Option<u64>, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ApiKeys {
            api_keys: Vec<ApiKeyRow>,
        }
        let path = format!("/v1/apiKeys?address={}", self.account.address());
        let listed: ApiKeys = self.get(&path).await?;
        let key = listed
            .api_keys
            .into_iter()
            .find(|row| row.api_key.eq_ignore_ascii_case(self.key.api_key()))
            .ok_or("the Arcus account address has no such API key")?;
        if key.status != "ACTIVE" {
            return Err(format!("the Arcus API key is {}", key.status));
        }
        if !key.all_subaccounts && key.account_index != Some(self.account.index) {
            return Err(format!(
                "the Arcus API key trades account index {:?}, not {}",
                key.account_index, self.account.index
            ));
        }
        Ok(key.valid_until)
    }

    /// Every open order on the account, in any market, newest first.
    pub(super) async fn open_orders(&self) -> Result<Vec<OrderRow>, String> {
        self.pages("openOrders", None, |row: &OrderRow| {
            (row.order_id.clone(), row.created_at)
        })
        .await
    }

    /// Every order updated since `from_us`, newest first.
    pub(super) async fn orders_since(&self, from_us: u64) -> Result<Vec<OrderRow>, String> {
        self.pages("orders", Some(from_us), |row: &OrderRow| {
            (row.order_id.clone(), row.updated_at)
        })
        .await
    }

    /// Every fill since `from_us`, newest first.
    pub(super) async fn fills_since(&self, from_us: u64) -> Result<Vec<FillRow>, String> {
        self.pages("fills", Some(from_us), |row: &FillRow| {
            (row.trade_id.clone(), Some(row.created_at))
        })
        .await
    }

    /// Walk a newest-first listing back in time. `to` is inclusive, so the
    /// last rows of a page repeat on the next.
    async fn pages<T: DeserializeOwned>(
        &self,
        listing: &str,
        from_us: Option<u64>,
        key: impl Fn(&T) -> (String, Option<u64>),
    ) -> Result<Vec<T>, String> {
        #[derive(Deserialize)]
        struct Page<T> {
            #[serde(alias = "orders", alias = "fills")]
            rows: Vec<T>,
        }
        let mut rows = Vec::new();
        let mut seen = HashSet::new();
        let mut to_us = None;
        loop {
            let mut path = format!("/v1/{listing}?{}&limit={PAGE}", self.account_query());
            if let Some(from) = from_us {
                path.push_str(&format!("&from={from}"));
            }
            if let Some(to) = to_us {
                path.push_str(&format!("&to={to}"));
            }
            let page: Page<T> = self.get(&path).await?;
            let full = page.rows.len() >= PAGE;
            if rows.len() + page.rows.len() > MAX_ROWS {
                return Err(format!("the Arcus {listing} listing is too long"));
            }
            let oldest = page.rows.iter().filter_map(|row| key(row).1).min();
            rows.extend(page.rows.into_iter().filter(|row| seen.insert(key(row).0)));
            if !full {
                return Ok(rows);
            }
            if oldest.is_none() || oldest == to_us {
                return Err(format!("cannot page Arcus {listing} past {to_us:?}"));
            }
            to_us = oldest;
        }
    }

    /// The account's signed position in `market_id`, as the venue writes it.
    pub(super) async fn position(&self, market_id: u32) -> Result<String, String> {
        #[derive(Deserialize)]
        struct Positions {
            positions: HashMap<String, Position>,
        }
        let path = format!("/v1/positions?{}", self.account_query());
        let mut listed: Positions = self.get(&path).await?;
        Ok(listed
            .positions
            .remove(&market_id.to_string())
            .map_or_else(|| "0".into(), |position| position.size))
    }

    /// The account's value in USDG: its balance plus every open position at
    /// the mark. The balance alone moves by a position's full notional.
    async fn equity(&self) -> Result<String, String> {
        #[derive(Deserialize)]
        struct Account {
            equity: String,
        }
        let path = format!("/v1/account?{}", self.account_query());
        self.get::<Account>(&path)
            .await
            .map(|account| account.equity)
    }

    pub(super) async fn cancel(&self, market_id: u32, order_id: &str) -> Result<Answer, String> {
        let timestamp = self.clock.next();
        let message = cancel_message(&self.account, market_id, order_id, timestamp, None);
        let body = CancelPayload {
            account_index: self.account.index,
            address: self.account.address(),
            market_id,
            order_id,
        };
        let body = serde_json::to_string(&body).expect("serializes to a String");
        self.post("/v1/cancelOrder", body, timestamp, self.key.sign(&message))
            .await
    }

    /// Have the venue cancel every order in the market at `at_us` (epoch
    /// microseconds) unless this is sent again first, or disarm it.
    pub(super) async fn set_switch(
        &self,
        market_id: u32,
        at_us: Option<u64>,
    ) -> Result<(), String> {
        let body = SwitchPayload {
            account_index: self.account.index,
            address: self.account.address(),
            market_id,
            time: at_us,
        };
        let body = serde_json::to_string(&body).expect("serializes to a String");
        let timestamp = self.clock.next();
        let signature = self
            .key
            .sign(&action_message("scheduleCancel", &body, timestamp));
        match self
            .post("/v1/scheduleCancel", body, timestamp, signature)
            .await?
        {
            Answer::Acknowledged(_) => Ok(()),
            refused => Err(format!("Arcus scheduleCancel refused: {refused:?}")),
        }
    }
}
