//! A Solana JSON-RPC 2.0 client with the calls order entry needs, a
//! blockhash cache, and fanout sends to extra endpoints.

use super::pubkey::decode_base58_32;
use super::{Pubkey, Result, Signature, SolanaError, Transaction};
use base64::Engine as _;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
/// A blockhash stays valid for about 150 slots (~60 s); refetching well
/// inside that leaves room for the transaction to land.
pub const DEFAULT_BLOCKHASH_TTL: Duration = Duration::from_secs(15);
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);
/// Every request carries this id; a reply with another one is not ours.
const REQUEST_ID: u64 = 1;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Commitment {
    Processed,
    #[default]
    Confirmed,
    Finalized,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct BlockhashInfo {
    pub blockhash: [u8; 32],
    pub last_valid_block_height: u64,
    pub context_slot: u64,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SendTransactionOptions {
    pub skip_preflight: bool,
    pub preflight_commitment: Commitment,
    /// How often the node retries the send; `None` leaves it to the node.
    pub max_retries: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignatureStatus {
    pub slot: u64,
    /// Legacy RPCs report an explicit null once rooted. An omitted field
    /// gives no evidence of finality.
    #[serde(default, deserialize_with = "present_confirmations")]
    pub confirmations: Option<Option<u64>>,
    /// The transaction error, if it failed on chain.
    pub err: Option<Value>,
    pub confirmation_status: Option<Commitment>,
}

fn present_confirmations<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Option<u64>>, D::Error> {
    Option::<u64>::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountInfo {
    pub lamports: u64,
    pub owner: Pubkey,
    pub data: Vec<u8>,
    pub executable: bool,
    pub rent_epoch: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WithContext<T> {
    context: Context,
    value: T,
}

#[derive(Deserialize)]
struct Context {
    slot: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawBlockhash {
    blockhash: String,
    last_valid_block_height: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawAccount {
    lamports: u64,
    owner: Pubkey,
    data: (String, String),
    executable: bool,
    rent_epoch: u64,
}

#[derive(Deserialize)]
struct RpcErrorBody {
    code: i64,
    message: String,
    data: Option<Value>,
}

#[derive(Clone)]
pub struct SolanaRpcClient {
    http: reqwest::Client,
    url: String,
}

/// Prints only the scheme, host and port: RPC providers put API keys in the
/// path or query.
impl fmt::Debug for SolanaRpcClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SolanaRpcClient")
            .field("url", &redacted_url(&self.url))
            .finish_non_exhaustive()
    }
}

fn redacted_url(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(parsed) => match (parsed.host_str(), parsed.port()) {
            (Some(host), Some(port)) => format!("{}://{host}:{port}/<redacted>", parsed.scheme()),
            (Some(host), None) => format!("{}://{host}/<redacted>", parsed.scheme()),
            (None, _) => "<redacted>".to_string(),
        },
        Err(_) => "<redacted>".to_string(),
    }
}

impl SolanaRpcClient {
    pub fn new(url: impl Into<String>) -> Result<Self> {
        Self::with_timeout(url, DEFAULT_TIMEOUT)
    }

    /// `timeout` bounds each request, connection included. Redirects are not
    /// followed, so a request (and its API key) only reaches `url`.
    pub fn with_timeout(url: impl Into<String>, timeout: Duration) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .tcp_keepalive(TCP_KEEPALIVE)
            .build()
            .map_err(|err| SolanaError::Transport(err.without_url().to_string()))?;
        Ok(Self {
            http,
            url: url.into(),
        })
    }

    /// The full endpoint URL, which may hold an API key: never log it.
    pub fn url(&self) -> &str {
        &self.url
    }

    pub async fn get_latest_blockhash(&self, commitment: Commitment) -> Result<BlockhashInfo> {
        let result: WithContext<RawBlockhash> = self
            .call("getLatestBlockhash", json!([{ "commitment": commitment }]))
            .await?;
        let blockhash = decode_base58_32(&result.value.blockhash, "blockhash")
            .map_err(|err| SolanaError::Decode(err.to_string()))?;
        Ok(BlockhashInfo {
            blockhash,
            last_valid_block_height: result.value.last_valid_block_height,
            context_slot: result.context.slot,
        })
    }

    /// Send a signed transaction. The node must answer with the
    /// transaction's own signature.
    ///
    /// A `Transport` or `Decode` error leaves it unknown whether the node
    /// accepted the transaction: reconcile its signature before re-signing.
    pub async fn send_transaction(
        &self,
        tx: &Transaction,
        opts: SendTransactionOptions,
    ) -> Result<Signature> {
        let expected = expected_signature(tx)?;
        send(&self.http, &self.url, &tx.to_base64(), expected, opts).await
    }

    /// Send to this endpoint and every `extra_urls` one at once. Returns the
    /// first signature any endpoint accepts. Sends still in flight on return
    /// run to completion.
    ///
    /// If every endpoint fails, the error is an `Rpc` rejection only when
    /// every endpoint rejected the transaction (a `BlockhashNotFound` one if
    /// any endpoint gave it). Otherwise some endpoint may have accepted it,
    /// and the error is a `Transport` one (or `Decode` if none was
    /// `Transport`), this endpoint's if it qualifies.
    pub async fn send_transaction_fanout(
        &self,
        tx: &Transaction,
        opts: SendTransactionOptions,
        extra_urls: &[String],
    ) -> Result<Signature> {
        if extra_urls.is_empty() {
            return self.send_transaction(tx, opts).await;
        }
        let expected = expected_signature(tx)?;
        let tx_base64 = tx.to_base64();
        let mut sends: FuturesUnordered<_> = std::iter::once(&self.url)
            .chain(extra_urls)
            .enumerate()
            .map(|(index, url)| {
                let http = self.http.clone();
                let url = url.clone();
                let tx = tx_base64.clone();
                let task =
                    tokio::spawn(async move { send(&http, &url, &tx, expected, opts).await });
                async move { (index, task.await) }
            })
            .collect();
        let mut errors = Vec::with_capacity(extra_urls.len() + 1);
        while let Some((index, joined)) = sends.next().await {
            let result = joined.unwrap_or_else(|err| Err(SolanaError::Transport(err.to_string())));
            match result {
                Ok(signature) => return Ok(signature),
                Err(err) => errors.push((index, err)),
            }
        }
        Err(fanout_error(errors))
    }

    /// One status per signature, in order; `None` for a signature the node
    /// does not know.
    pub async fn get_signature_statuses(
        &self,
        signatures: &[Signature],
        search_history: bool,
    ) -> Result<Vec<Option<SignatureStatus>>> {
        self.signature_statuses_at(signatures, search_history)
            .await
            .map(|(_, statuses)| statuses)
    }

    pub(crate) async fn signature_statuses_at(
        &self,
        signatures: &[Signature],
        search_history: bool,
    ) -> Result<(u64, Vec<Option<SignatureStatus>>)> {
        let encoded: Vec<String> = signatures.iter().map(ToString::to_string).collect();
        let result: WithContext<Vec<Option<Value>>> = self
            .call(
                "getSignatureStatuses",
                json!([encoded, { "searchTransactionHistory": search_history }]),
            )
            .await?;
        if result.value.len() != signatures.len() {
            return Err(SolanaError::Decode(format!(
                "getSignatureStatuses: {} statuses for {} signatures",
                result.value.len(),
                signatures.len()
            )));
        }
        let statuses = result
            .value
            .into_iter()
            .map(|status| {
                let Some(status) = status else {
                    return Ok(None);
                };
                // A status without `err` must not read as a success.
                if status.get("err").is_none() {
                    return Err(SolanaError::Decode(
                        "getSignatureStatuses: a status without an err field".to_string(),
                    ));
                }
                serde_json::from_value(status)
                    .map(Some)
                    .map_err(|err| SolanaError::Decode(format!("getSignatureStatuses: {err}")))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((result.context.slot, statuses))
    }

    /// Read both values from one confirmed bank, even behind a load balancer.
    pub(crate) async fn confirmed_height_and_slot(&self) -> Result<(u64, u64)> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct EpochInfo {
            block_height: u64,
            absolute_slot: u64,
        }
        let info: EpochInfo = self
            .call(
                "getEpochInfo",
                json!([{"commitment": Commitment::Confirmed}]),
            )
            .await?;
        Ok((info.block_height, info.absolute_slot))
    }

    pub async fn get_account_info(
        &self,
        pubkey: &Pubkey,
        commitment: Commitment,
    ) -> Result<Option<AccountInfo>> {
        let result: WithContext<Option<RawAccount>> = self
            .call(
                "getAccountInfo",
                json!([pubkey, { "encoding": "base64", "commitment": commitment }]),
            )
            .await?;
        let Some(raw) = result.value else {
            return Ok(None);
        };
        if raw.data.1 != "base64" {
            return Err(SolanaError::Decode(format!(
                "account data in {:?}, expected base64",
                raw.data.1
            )));
        }
        let data = base64::engine::general_purpose::STANDARD
            .decode(&raw.data.0)
            .map_err(|err| SolanaError::Decode(format!("account data: {err}")))?;
        Ok(Some(AccountInfo {
            lamports: raw.lamports,
            owner: raw.owner,
            data,
            executable: raw.executable,
            rent_epoch: raw.rent_epoch,
        }))
    }

    pub async fn get_balance(&self, pubkey: &Pubkey, commitment: Commitment) -> Result<u64> {
        let result: WithContext<u64> = self
            .call("getBalance", json!([pubkey, { "commitment": commitment }]))
            .await?;
        Ok(result.value)
    }

    pub async fn get_slot(&self, commitment: Commitment) -> Result<u64> {
        self.call("getSlot", json!([{ "commitment": commitment }]))
            .await
    }

    /// Recent prioritization fees (in micro-lamports per compute unit) for the
    /// writable accounts in `accounts`.
    pub async fn get_recent_prioritization_fees(&self, accounts: &[Pubkey]) -> Result<Vec<u64>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct FeeEntry {
            prioritization_fee: u64,
        }
        let encoded: Vec<String> = accounts.iter().map(ToString::to_string).collect();
        let entries: Vec<FeeEntry> = self
            .call("getRecentPrioritizationFees", json!([encoded]))
            .await?;
        Ok(entries.into_iter().map(|e| e.prioritization_fee).collect())
    }

    /// The chain's block height, which a blockhash's
    /// `last_valid_block_height` is compared with.
    pub async fn get_block_height(&self, commitment: Commitment) -> Result<u64> {
        self.call("getBlockHeight", json!([{ "commitment": commitment }]))
            .await
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T> {
        call(&self.http, &self.url, method, params).await
    }
}

fn expected_signature(tx: &Transaction) -> Result<Signature> {
    tx.signatures
        .first()
        .copied()
        .ok_or_else(|| SolanaError::Sign("the transaction has no signatures".to_string()))
}

/// The error to report when every fanout send failed. Anything but a
/// definite `Rpc` rejection may mean the transaction was accepted, and wins.
fn fanout_error(mut errors: Vec<(usize, SolanaError)>) -> SolanaError {
    errors.sort_by_key(|(index, _)| *index);
    let first = |pred: &dyn Fn(&SolanaError) -> bool| errors.iter().position(|(_, err)| pred(err));
    let pick = first(&|err| matches!(err, SolanaError::Transport(_)))
        .or_else(|| first(&|err| !matches!(err, SolanaError::Rpc { .. })))
        .or_else(|| first(&SolanaError::is_blockhash_not_found))
        .unwrap_or(0);
    errors.swap_remove(pick).1
}

async fn send(
    http: &reqwest::Client,
    url: &str,
    tx_base64: &str,
    expected: Signature,
    opts: SendTransactionOptions,
) -> Result<Signature> {
    let mut config = json!({
        "encoding": "base64",
        "skipPreflight": opts.skip_preflight,
        "preflightCommitment": opts.preflight_commitment,
    });
    if let Some(max_retries) = opts.max_retries {
        config["maxRetries"] = json!(max_retries);
    }
    let signature: String = call(http, url, "sendTransaction", json!([tx_base64, config])).await?;
    let signature: Signature = signature
        .parse()
        .map_err(|err: SolanaError| SolanaError::Decode(err.to_string()))?;
    if signature != expected {
        return Err(SolanaError::Decode(format!(
            "sendTransaction returned {signature}, expected {expected}"
        )));
    }
    Ok(signature)
}

async fn call<T: DeserializeOwned>(
    http: &reqwest::Client,
    url: &str,
    method: &str,
    params: Value,
) -> Result<T> {
    let body = json!({ "jsonrpc": "2.0", "id": REQUEST_ID, "method": method, "params": params });
    let response = http
        .post(url)
        .json(&body)
        .send()
        .await
        .map_err(|err| SolanaError::Transport(format!("{method}: {}", err.without_url())))?;
    let status = response.status();
    let bytes = response
        .bytes()
        .await
        .map_err(|err| SolanaError::Transport(format!("{method}: {}", err.without_url())))?;
    let mut envelope: Value = serde_json::from_slice(&bytes).map_err(|err| {
        SolanaError::Transport(format!("{method}: HTTP {status}, not JSON: {err}"))
    })?;
    let is_json_rpc_2 = envelope.get("jsonrpc").is_some_and(|v| v == "2.0");
    if !is_json_rpc_2 {
        return Err(if status.is_success() {
            SolanaError::Decode(format!("{method}: the reply is not JSON-RPC 2.0"))
        } else {
            SolanaError::Transport(format!("{method}: HTTP {status}"))
        });
    }
    if envelope.get("id").and_then(Value::as_u64) != Some(REQUEST_ID) {
        return Err(SolanaError::Decode(format!(
            "{method}: the reply id is {}, expected {REQUEST_ID}",
            envelope.get("id").unwrap_or(&Value::Null)
        )));
    }
    if let Some(error) = envelope.get("error") {
        if envelope.get("result").is_some() {
            return Err(SolanaError::Decode(format!(
                "{method}: both result and error"
            )));
        }
        let error = RpcErrorBody::deserialize(error)
            .map_err(|_| SolanaError::Decode(format!("{method}: a malformed error")))?;
        return Err(SolanaError::Rpc {
            code: error.code,
            message: error.message,
            data: error.data,
        });
    }
    if !status.is_success() {
        return Err(SolanaError::Transport(format!("{method}: HTTP {status}")));
    }
    let result = envelope
        .get_mut("result")
        .map(Value::take)
        .ok_or_else(|| SolanaError::Decode(format!("{method}: no result")))?;
    serde_json::from_value(result).map_err(|err| SolanaError::Decode(format!("{method}: {err}")))
}

/// The latest blockhash, refetched only once it is older than the TTL or
/// invalidated, so signing an order rarely waits on the node. Concurrent
/// callers share one fetch.
#[derive(Debug)]
pub struct BlockhashCache {
    ttl: Duration,
    commitment: Commitment,
    state: Mutex<CacheState>,
    /// Held across a fetch so only one runs at a time; `state` is never held
    /// across an await.
    refresh_gate: tokio::sync::Mutex<()>,
}

#[derive(Debug, Default)]
struct CacheState {
    /// The blockhash and when its fetch started.
    cached: Option<(BlockhashInfo, Instant)>,
    /// Bumped by every invalidation, so a fetch that overlaps one does not
    /// put back a blockhash fetched before it.
    generation: u64,
    /// The context slot of the newest blockhash cached, kept across
    /// invalidations so the cache never moves back to an older one.
    newest_slot: Option<u64>,
}

impl Default for BlockhashCache {
    fn default() -> Self {
        Self::new(DEFAULT_BLOCKHASH_TTL, Commitment::Confirmed)
    }
}

impl BlockhashCache {
    pub fn new(ttl: Duration, commitment: Commitment) -> Self {
        Self {
            ttl,
            commitment,
            state: Mutex::new(CacheState::default()),
            refresh_gate: tokio::sync::Mutex::new(()),
        }
    }

    /// The cached blockhash if it is fresh, else one fetched from `rpc`.
    pub async fn get(&self, rpc: &SolanaRpcClient) -> Result<BlockhashInfo> {
        if let Some(info) = self.fresh() {
            return Ok(info);
        }
        let _gate = self.refresh_gate.lock().await;
        // Another caller may have fetched one while this one waited.
        if let Some(info) = self.fresh() {
            return Ok(info);
        }
        self.fetch(rpc).await
    }

    /// Fetch a blockhash now and cache it.
    pub async fn refresh(&self, rpc: &SolanaRpcClient) -> Result<BlockhashInfo> {
        let _gate = self.refresh_gate.lock().await;
        self.fetch(rpc).await
    }

    /// The cached blockhash if it is younger than the TTL.
    pub fn fresh(&self) -> Option<BlockhashInfo> {
        self.lock()
            .cached
            .filter(|(_, fetched)| fetched.elapsed() < self.ttl)
            .map(|(info, _)| info)
    }

    /// Drop the cached blockhash.
    pub fn invalidate(&self) {
        let mut state = self.lock();
        state.cached = None;
        state.generation += 1;
    }

    /// Drop the cached blockhash if it is `blockhash`, as after a
    /// `BlockhashNotFound` rejection of a transaction that used it. A newer
    /// blockhash cached meanwhile is kept.
    pub fn invalidate_if(&self, blockhash: [u8; 32]) {
        let mut state = self.lock();
        if state
            .cached
            .is_some_and(|(info, _)| info.blockhash == blockhash)
        {
            state.cached = None;
            state.generation += 1;
        }
    }

    /// Fetch with the refresh gate held. The result is cached unless an
    /// invalidation overlapped the fetch or a newer blockhash is known.
    async fn fetch(&self, rpc: &SolanaRpcClient) -> Result<BlockhashInfo> {
        let generation = self.lock().generation;
        let started = Instant::now();
        let info = rpc.get_latest_blockhash(self.commitment).await?;
        let mut state = self.lock();
        let newest = state
            .newest_slot
            .is_none_or(|slot| info.context_slot >= slot);
        if state.generation == generation && newest {
            state.cached = Some((info, started));
            state.newest_slot = Some(info.context_slot);
        }
        Ok(info)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState> {
        // The guarded value is plain data, valid even if a holder panicked.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Convert `getRecentPrioritizationFees` samples (in micro-lamports per CU)
/// into a total SIMD-0385 v1 priority fee in lamports, clamped to
/// `max_priority_fee_lamports`.
///
/// Uses the 75th percentile of non-zero recent slots (0 if every slot was 0),
/// scaled by `compute_unit_limit / 1_000_000` rounded up.
pub fn recommended_priority_fee_lamports(
    samples_micro_lamports_per_cu: &[u64],
    compute_unit_limit: u32,
    max_priority_fee_lamports: u64,
) -> u64 {
    let mut nonzero: Vec<u64> = samples_micro_lamports_per_cu
        .iter()
        .copied()
        .filter(|&fee| fee > 0)
        .collect();
    if nonzero.is_empty() {
        return 0;
    }
    nonzero.sort_unstable();
    let idx = (nonzero.len() - 1) * 3 / 4;
    let p75_micro_lamports = nonzero[idx];
    let total = (u128::from(p75_micro_lamports) * u128::from(compute_unit_limit))
        .div_ceil(1_000_000)
        .min(u128::from(u64::MAX)) as u64;
    total.min(max_priority_fee_lamports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::{mock_rpc, mock_rpc_with_status};
    use crate::solana::{SolanaSigner, compute_budget};

    fn ok(result: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": 1, "result": result })
    }

    fn blockhash_reply(blockhash: [u8; 32], slot: u64) -> Value {
        ok(json!({
            "context": { "slot": slot },
            "value": {
                "blockhash": Pubkey(blockhash).to_string(),
                "lastValidBlockHeight": 1_000 + slot,
            },
        }))
    }

    fn signature_reply(signature: &Signature) -> Value {
        ok(json!(signature.to_string()))
    }

    fn rpc_error(code: i64, message: &str) -> Value {
        json!({ "jsonrpc": "2.0", "id": 1, "error": { "code": code, "message": message } })
    }

    fn blockhash_not_found() -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "error": {
                "code": -32002,
                "message": "Transaction simulation failed: Blockhash not found",
                "data": { "err": "BlockhashNotFound", "logs": [] },
            },
        })
    }

    fn signed_tx() -> Transaction {
        let payer = SolanaSigner::from_seed([1; 32]);
        Transaction::new_signed(
            &payer,
            &[compute_budget::set_compute_unit_price(1)],
            [7; 32],
        )
        .unwrap()
    }

    /// Join a mock server without blocking the current-thread runtime, which
    /// may still need to drive a send the server is waiting for.
    async fn join(server: std::thread::JoinHandle<Vec<Value>>) -> Vec<Value> {
        tokio::task::spawn_blocking(move || server.join().unwrap())
            .await
            .unwrap()
    }

    #[test]
    fn debug_never_prints_the_url_path_or_query() {
        let rpc = SolanaRpcClient::new("https://rpc.example.com:8899/v2/SECRETKEY?api-key=SECRET2")
            .unwrap();
        let shown = format!("{rpc:?}");
        assert!(!shown.contains("SECRET"), "{shown}");
        assert!(shown.contains("https://rpc.example.com:8899"), "{shown}");
        let unparsable = SolanaRpcClient::new("not a url SECRET").unwrap();
        assert!(!format!("{unparsable:?}").contains("SECRET"));
    }

    #[tokio::test]
    async fn get_latest_blockhash_decodes_the_hash_and_heights() {
        let (url, server) = mock_rpc(vec![("getLatestBlockhash", blockhash_reply([4; 32], 77))]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let info = rpc
            .get_latest_blockhash(Commitment::Finalized)
            .await
            .unwrap();
        assert_eq!(
            info,
            BlockhashInfo {
                blockhash: [4; 32],
                last_valid_block_height: 1_077,
                context_slot: 77,
            }
        );
        assert_eq!(
            join(server).await,
            vec![json!([{ "commitment": "finalized" }])]
        );
    }

    #[tokio::test]
    async fn send_transaction_passes_the_options_and_checks_the_signature() {
        let tx = signed_tx();
        let (url, server) = mock_rpc(vec![
            ("sendTransaction", signature_reply(&tx.signature())),
            ("sendTransaction", signature_reply(&tx.signature())),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let opts = SendTransactionOptions {
            skip_preflight: true,
            preflight_commitment: Commitment::Processed,
            max_retries: Some(0),
        };
        assert_eq!(
            rpc.send_transaction(&tx, opts).await.unwrap(),
            tx.signature()
        );
        let defaults = SendTransactionOptions::default();
        rpc.send_transaction(&tx, defaults).await.unwrap();
        let encoded = tx.to_base64();
        assert_eq!(
            join(server).await,
            vec![
                json!([encoded, {
                    "encoding": "base64",
                    "skipPreflight": true,
                    "preflightCommitment": "processed",
                    "maxRetries": 0,
                }]),
                json!([encoded, {
                    "encoding": "base64",
                    "skipPreflight": false,
                    "preflightCommitment": "confirmed",
                }]),
            ]
        );
    }

    #[tokio::test]
    async fn a_send_answered_with_another_signature_is_a_decode_error() {
        let (url, server) = mock_rpc(vec![(
            "sendTransaction",
            signature_reply(&Signature([3; 64])),
        )]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let err = rpc
            .send_transaction(&signed_tx(), SendTransactionOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, SolanaError::Decode(_)), "{err:?}");
        join(server).await;
    }

    #[tokio::test]
    async fn a_blockhash_not_found_rejection_is_recognized() {
        let (url, server) = mock_rpc(vec![("sendTransaction", blockhash_not_found())]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let err = rpc
            .send_transaction(&signed_tx(), SendTransactionOptions::default())
            .await
            .unwrap_err();
        assert!(err.is_blockhash_not_found(), "{err:?}");
        assert!(matches!(err, SolanaError::Rpc { code: -32002, .. }));
        join(server).await;
        let rpc_err = |message: &str, data: Option<Value>| SolanaError::Rpc {
            code: -32002,
            message: message.to_string(),
            data,
        };
        assert!(rpc_err("BLOCKHASH NOT FOUND", None).is_blockhash_not_found());
        assert!(rpc_err("failed: BlockhashNotFound", None).is_blockhash_not_found());
        assert!(rpc_err("failed", Some(json!("BlockhashNotFound"))).is_blockhash_not_found());
        let other = rpc_err(
            "Transaction simulation failed: insufficient funds",
            Some(json!({ "err": { "InstructionError": [0, "Custom"] } })),
        );
        assert!(!other.is_blockhash_not_found());
    }

    #[tokio::test]
    async fn fanout_succeeds_when_only_an_extra_endpoint_accepts() {
        let tx = signed_tx();
        let (primary, primary_server) = mock_rpc(vec![("sendTransaction", blockhash_not_found())]);
        let (extra, extra_server) =
            mock_rpc(vec![("sendTransaction", signature_reply(&tx.signature()))]);
        let rpc = SolanaRpcClient::new(primary).unwrap();
        let sent = rpc
            .send_transaction_fanout(&tx, SendTransactionOptions::default(), &[extra])
            .await
            .unwrap();
        assert_eq!(sent, tx.signature());
        join(primary_server).await;
        join(extra_server).await;
    }

    #[tokio::test]
    async fn fanout_prefers_a_blockhash_rejection_when_every_endpoint_refuses() {
        let (primary, primary_server) = mock_rpc(vec![(
            "sendTransaction",
            rpc_error(-32005, "node is behind"),
        )]);
        let (extra, extra_server) = mock_rpc(vec![("sendTransaction", blockhash_not_found())]);
        let rpc = SolanaRpcClient::new(primary).unwrap();
        let err = rpc
            .send_transaction_fanout(&signed_tx(), SendTransactionOptions::default(), &[extra])
            .await
            .unwrap_err();
        assert!(err.is_blockhash_not_found(), "{err:?}");
        join(primary_server).await;
        join(extra_server).await;
    }

    #[tokio::test]
    async fn fanout_reports_a_transport_error_if_any_endpoint_may_have_accepted() {
        // The primary rejects outright; the extra endpoint's reply is lost,
        // so the transaction may have landed and must not be re-signed.
        let (primary, primary_server) = mock_rpc(vec![("sendTransaction", blockhash_not_found())]);
        let (extra, extra_server) = mock_rpc_with_status(vec![(
            "sendTransaction",
            502,
            json!({ "message": "bad gateway" }),
        )]);
        let rpc = SolanaRpcClient::new(primary).unwrap();
        let err = rpc
            .send_transaction_fanout(&signed_tx(), SendTransactionOptions::default(), &[extra])
            .await
            .unwrap_err();
        assert!(matches!(err, SolanaError::Transport(_)), "{err:?}");
        join(primary_server).await;
        join(extra_server).await;
    }

    #[tokio::test]
    async fn an_http_error_with_a_json_rpc_error_keeps_the_rpc_error() {
        let (url, server) =
            mock_rpc_with_status(vec![("getSlot", 429, rpc_error(-32429, "rate limited"))]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let err = rpc.get_slot(Commitment::Confirmed).await.unwrap_err();
        assert!(
            matches!(err, SolanaError::Rpc { code: -32429, .. }),
            "{err:?}"
        );
        join(server).await;
    }

    #[tokio::test]
    async fn an_http_error_is_a_transport_error_even_with_a_result() {
        let (url, server) = mock_rpc_with_status(vec![("getSlot", 503, ok(json!(5)))]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let err = rpc.get_slot(Commitment::Confirmed).await.unwrap_err();
        assert!(matches!(err, SolanaError::Transport(_)), "{err:?}");
        join(server).await;
    }

    #[tokio::test]
    async fn a_reply_that_is_not_our_json_rpc_2_envelope_is_rejected() {
        let (url, server) = mock_rpc(vec![
            ("getSlot", json!({ "jsonrpc": "1.0", "id": 1, "result": 5 })),
            ("getSlot", json!({ "jsonrpc": "2.0", "id": 2, "result": 5 })),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        for _ in 0..2 {
            let err = rpc.get_slot(Commitment::Confirmed).await.unwrap_err();
            assert!(matches!(err, SolanaError::Decode(_)), "{err:?}");
        }
        join(server).await;
    }

    #[tokio::test]
    async fn mismatched_or_conflicting_send_errors_are_ambiguous() {
        let tx = signed_tx();
        let mut wrong_id = blockhash_not_found();
        wrong_id["id"] = json!(2);
        let mut conflicting = blockhash_not_found();
        conflicting["result"] = json!(tx.signature().to_string());
        let (url, server) = mock_rpc(vec![
            ("sendTransaction", wrong_id),
            ("sendTransaction", conflicting),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        for _ in 0..2 {
            let err = rpc
                .send_transaction(&tx, SendTransactionOptions::default())
                .await
                .unwrap_err();
            assert!(matches!(err, SolanaError::Decode(_)), "{err:?}");
            assert!(!err.is_blockhash_not_found());
        }
        join(server).await;
    }

    #[tokio::test]
    async fn signature_statuses_keep_unknown_signatures_as_none() {
        let (url, server) = mock_rpc(vec![(
            "getSignatureStatuses",
            ok(json!({
                "context": { "slot": 5 },
                "value": [
                    { "slot": 4, "confirmations": null, "err": null, "confirmationStatus": "finalized", "status": { "Ok": null } },
                    null,
                    { "slot": 5, "confirmations": 1, "err": { "InstructionError": [0, { "Custom": 6 }] }, "confirmationStatus": "processed" },
                ],
            })),
        )]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let signatures = [Signature([1; 64]), Signature([2; 64]), Signature([3; 64])];
        let statuses = rpc.get_signature_statuses(&signatures, true).await.unwrap();
        assert_eq!(
            statuses,
            vec![
                Some(SignatureStatus {
                    slot: 4,
                    confirmations: Some(None),
                    err: None,
                    confirmation_status: Some(Commitment::Finalized),
                }),
                None,
                Some(SignatureStatus {
                    slot: 5,
                    confirmations: Some(Some(1)),
                    err: Some(json!({ "InstructionError": [0, { "Custom": 6 }] })),
                    confirmation_status: Some(Commitment::Processed),
                }),
            ]
        );
        let params = join(server).await;
        assert_eq!(params[0][0][1], json!(signatures[1].to_string()));
        assert_eq!(params[0][1], json!({ "searchTransactionHistory": true }));
    }

    #[tokio::test]
    async fn malformed_signature_statuses_never_read_as_confirmed() {
        let status = json!({ "slot": 4, "confirmations": null, "confirmationStatus": "finalized" });
        let (url, server) = mock_rpc(vec![
            // `err` missing: must not look like a success.
            (
                "getSignatureStatuses",
                ok(json!({ "context": { "slot": 5 }, "value": [status] })),
            ),
            // One status for two signatures.
            (
                "getSignatureStatuses",
                ok(json!({ "context": { "slot": 5 }, "value": [null] })),
            ),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let err = rpc
            .get_signature_statuses(&[Signature([1; 64])], false)
            .await
            .unwrap_err();
        assert!(matches!(err, SolanaError::Decode(_)), "{err:?}");
        let err = rpc
            .get_signature_statuses(&[Signature([1; 64]), Signature([2; 64])], false)
            .await
            .unwrap_err();
        assert!(matches!(err, SolanaError::Decode(_)), "{err:?}");
        join(server).await;
    }

    #[tokio::test]
    async fn account_info_decodes_base64_data_and_a_missing_account() {
        let owner = Pubkey([6; 32]);
        let (url, server) = mock_rpc(vec![
            (
                "getAccountInfo",
                ok(json!({
                    "context": { "slot": 1 },
                    "value": {
                        "data": ["AQID", "base64"],
                        "executable": false,
                        "lamports": 2_039_280,
                        "owner": owner.to_string(),
                        "rentEpoch": u64::MAX,
                        "space": 3,
                    },
                })),
            ),
            (
                "getAccountInfo",
                ok(json!({ "context": { "slot": 1 }, "value": null })),
            ),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let account = Pubkey([7; 32]);
        let info = rpc
            .get_account_info(&account, Commitment::Processed)
            .await
            .unwrap();
        assert_eq!(
            info,
            Some(AccountInfo {
                lamports: 2_039_280,
                owner,
                data: vec![1, 2, 3],
                executable: false,
                rent_epoch: u64::MAX,
            })
        );
        assert_eq!(
            rpc.get_account_info(&account, Commitment::Processed)
                .await
                .unwrap(),
            None
        );
        let params = join(server).await;
        assert_eq!(
            params[0],
            json!([account.to_string(), { "encoding": "base64", "commitment": "processed" }])
        );
    }

    #[tokio::test]
    async fn balance_and_slot_read_their_values() {
        let (url, server) = mock_rpc(vec![
            (
                "getBalance",
                ok(json!({ "context": { "slot": 1 }, "value": 42 })),
            ),
            ("getSlot", ok(json!(123))),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let balance = rpc
            .get_balance(&Pubkey([1; 32]), Commitment::Confirmed)
            .await
            .unwrap();
        assert_eq!(balance, 42);
        assert_eq!(rpc.get_slot(Commitment::Processed).await.unwrap(), 123);
        join(server).await;
    }

    #[tokio::test]
    async fn the_blockhash_cache_refetches_only_when_stale_or_invalidated() {
        let (url, server) = mock_rpc(vec![
            ("getLatestBlockhash", blockhash_reply([1; 32], 1)),
            ("getLatestBlockhash", blockhash_reply([2; 32], 2)),
            ("getLatestBlockhash", blockhash_reply([3; 32], 3)),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let cache = BlockhashCache::new(Duration::from_secs(3_600), Commitment::Confirmed);
        assert_eq!(cache.fresh(), None);
        assert_eq!(cache.get(&rpc).await.unwrap().blockhash, [1; 32]);
        // Served from the cache: the server has only two more replies.
        assert_eq!(cache.get(&rpc).await.unwrap().blockhash, [1; 32]);
        cache.invalidate();
        assert_eq!(cache.get(&rpc).await.unwrap().blockhash, [2; 32]);
        // A rejection of an older blockhash keeps the newer one cached.
        cache.invalidate_if([1; 32]);
        assert_eq!(cache.fresh().map(|info| info.blockhash), Some([2; 32]));
        cache.invalidate_if([2; 32]);
        assert_eq!(cache.fresh(), None);
        assert_eq!(cache.get(&rpc).await.unwrap().blockhash, [3; 32]);
        join(server).await;

        let stale = BlockhashCache::new(Duration::ZERO, Commitment::Confirmed);
        stale.lock().cached = Some((
            BlockhashInfo {
                blockhash: [1; 32],
                last_valid_block_height: 0,
                context_slot: 0,
            },
            Instant::now(),
        ));
        assert_eq!(stale.fresh(), None);
    }

    #[tokio::test]
    async fn the_blockhash_cache_never_moves_back_to_an_older_slot() {
        let (url, server) = mock_rpc(vec![
            ("getLatestBlockhash", blockhash_reply([2; 32], 20)),
            ("getLatestBlockhash", blockhash_reply([1; 32], 10)),
        ]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let cache = BlockhashCache::new(Duration::from_secs(3_600), Commitment::Confirmed);
        cache.refresh(&rpc).await.unwrap();
        // A lagging node's older blockhash is returned but not cached.
        assert_eq!(cache.refresh(&rpc).await.unwrap().blockhash, [1; 32]);
        assert_eq!(cache.fresh().map(|info| info.blockhash), Some([2; 32]));
        join(server).await;
    }

    #[tokio::test]
    async fn concurrent_cache_misses_share_one_fetch() {
        // One reply only: a second fetch would fail.
        let (url, server) = mock_rpc(vec![("getLatestBlockhash", blockhash_reply([5; 32], 5))]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let cache = BlockhashCache::new(Duration::from_secs(3_600), Commitment::Confirmed);
        let (a, b) = tokio::join!(cache.get(&rpc), cache.get(&rpc));
        assert_eq!(a.unwrap().blockhash, [5; 32]);
        assert_eq!(b.unwrap().blockhash, [5; 32]);
        join(server).await;
    }

    #[tokio::test]
    async fn a_json_rpc_error_keeps_its_code_and_message() {
        let (url, server) = mock_rpc(vec![("getSlot", rpc_error(-32601, "Method not found"))]);
        let rpc = SolanaRpcClient::new(url).unwrap();
        let err = rpc.get_slot(Commitment::Confirmed).await.unwrap_err();
        assert_eq!(
            err,
            SolanaError::Rpc {
                code: -32601,
                message: "Method not found".to_string(),
                data: None,
            }
        );
        join(server).await;
    }

    #[test]
    fn recommended_priority_fee_scales_p75_and_clamps_to_ceiling() {
        assert_eq!(recommended_priority_fee_lamports(&[], 400_000, 100_000), 0);
        assert_eq!(
            recommended_priority_fee_lamports(&[0, 0, 0], 400_000, 100_000),
            0
        );
        // Non-zero sorted: [10_000, 20_000, 30_000, 100_000], idx = 3*3/4 = 2 -> 30_000
        // 30_000 * 400_000 / 1_000_000 = 12_000 lamports.
        assert_eq!(
            recommended_priority_fee_lamports(
                &[0, 100_000, 10_000, 30_000, 20_000],
                400_000,
                100_000
            ),
            12_000
        );
        // Ceiling clamps spikes.
        assert_eq!(
            recommended_priority_fee_lamports(&[1_000_000], 400_000, 50_000),
            50_000
        );
    }
}
