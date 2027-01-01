//! Kuru Relay (<https://docs.kuru.io/api/relay/rest>): log the trading EOA
//! in, then submit signed wallet intents over Relay's websocket
//! ([`super::relay_socket`]), which Relay broadcasts with its own gas.
//!
//! Login is REST, the only way Relay offers: it signs Relay's challenge with
//! `personal_sign` and exchanges it for a JWT scoped to the traded account
//! (`uid`). An unscoped token gets the wallet-only quota of one request a
//! second; a scoped one gets the account's 250. The token opens the socket,
//! is renewed before it expires, and is never logged.
//!
//! `BROADCAST` only means Relay scheduled the transaction; the caller polls
//! its receipt like any other send.

use super::relay_socket::{RelaySocket, socket_url};
use crate::evm::EvmError;
use crate::evm::eip712::personal_message_digest;
use crate::evm::signer::EvmLocalSigner;
use monte_core::Timestamp;
use serde_json::{Value, json};
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) const MAINNET_URL: &str = "https://relay.mainnet.kuru.io";
pub(crate) const TESTNET_URL: &str = "https://relay.testnet.kuru.io";
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
/// Probe idle connections, so a NAT or firewall on the path does not forget
/// one silently and a dead one is found while idle, not when an order is
/// written to it.
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);
/// Log in again once a token has less than this left, so a send never races
/// its expiry.
const TOKEN_RENEW_MARGIN: Duration = Duration::from_secs(120);

/// Relay's base URL: `KURU_RELAY_URL`, else the one for `chain_id`.
pub(crate) fn base_url(configured: Option<String>, chain_id: u64) -> Result<String, String> {
    if let Some(url) = configured.filter(|url| !url.trim().is_empty()) {
        return Ok(url.trim().trim_end_matches('/').to_owned());
    }
    match chain_id {
        crate::evm::chains::MONAD_CHAIN_ID => Ok(MAINNET_URL.to_owned()),
        crate::evm::chains::MONAD_TESTNET_CHAIN_ID => Ok(TESTNET_URL.to_owned()),
        _ => Err(format!(
            "no Kuru Relay is known for chain {chain_id}; set KURU_RELAY_URL"
        )),
    }
}

/// Structured status from Relay's submission reply, when Relay answered with
/// one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReplyStatus {
    Rejected,
    Unknown,
}

/// Where a [`RelayError`] originated, so untrusted server JSON `code` fields
/// from REST `/auth/*` or WebSocket replies cannot spoof local or transport
/// control codes (`SIGNING_CLOSED`, `CONNECT`, upgrade 401, `TRANSPORT`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ErrorOrigin {
    /// Produced locally before or after a send (`SIGNING_CLOSED`, `CONNECT`, `TRANSPORT`).
    Local,
    /// Returned by REST `/auth/challenge` or `/auth/token` before any intent was sent.
    RestLogin,
    /// Returned by the `/relay/ws` HTTP upgrade handshake before any intent was written.
    WsUpgrade,
    /// Structured `REJECTED` or `UNKNOWN` reply to a WebSocket submission.
    WsReply(ReplyStatus),
}

/// Documented pre-broadcast `REJECTED` codes that may be re-signed and resent
/// for non-Batch intents. Every other `REJECTED` code and every `UNKNOWN`
/// reply is settled from the chain rather than resent.
const RESENDABLE_REJECTION_CODES: &[&str] = &["RATE_LIMITED"];

/// A Relay refusal, by its stable `code`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RelayError {
    pub code: String,
    pub message: String,
    pub http_status: Option<u16>,
    pub origin: ErrorOrigin,
    pub retryable: bool,
    pub retry_after: Option<Duration>,
    /// For `UNKNOWN`: the transaction Relay may have broadcast.
    pub candidate_tx_hash: Option<String>,
}

impl RelayError {
    pub(super) fn transport(message: String) -> Self {
        Self {
            code: "TRANSPORT".to_owned(),
            message,
            http_status: None,
            origin: ErrorOrigin::Local,
            retryable: false,
            retry_after: None,
            candidate_tx_hash: None,
        }
    }

    /// A failure before anything reached Relay (`CONNECT`): retryable, since
    /// Relay saw nothing.
    ///
    /// Every other failure of a submission (a timeout, a close once sent) may
    /// come after Relay received the intent and broadcast it. Relay does not
    /// deduplicate intents, so a resend could broadcast a second copy, and
    /// whichever lands second fails with `NonceTooLow`; if that is the copy
    /// we poll, an order that rests reads as rejected. Those become `TRANSPORT`
    /// errors settled from the chain as lost replies (fatal only if the chain
    /// cannot tell).
    pub(super) fn connect(message: String) -> Self {
        Self {
            code: "CONNECT".to_owned(),
            retryable: true,
            ..Self::transport(message)
        }
    }

    /// Produced locally when [`super::shutdown::SigningGate`] is closed.
    pub(super) fn signing_closed() -> Self {
        Self {
            code: super::shutdown::SIGNING_CLOSED.to_owned(),
            message: "the shutdown sweep has stopped signing".to_owned(),
            http_status: None,
            origin: ErrorOrigin::Local,
            retryable: false,
            retry_after: None,
            candidate_tx_hash: None,
        }
    }

    /// A pre-send failure while logging in over REST (`/auth/*`): no intent
    /// was written, so it is never a lost reply.
    pub(super) fn rest_login(message: String) -> Self {
        Self {
            origin: ErrorOrigin::RestLogin,
            ..Self::transport(message)
        }
    }

    /// A pre-send failure while constructing or opening `/relay/ws`: no intent
    /// was written, so it is never a lost reply.
    pub(super) fn ws_upgrade(message: String) -> Self {
        Self {
            origin: ErrorOrigin::WsUpgrade,
            ..Self::transport(message)
        }
    }

    /// A failed login `send` to `path`, with the error's whole cause chain.
    /// A login sends nothing on chain, so only a connection that was never
    /// set up is retried; non-connect login transport failures carry
    /// [`ErrorOrigin::RestLogin`] so they are never treated as a lost intent.
    fn from_send(path: &str, error: &reqwest::Error) -> Self {
        let message = format!("{path}: {}", error_chain(error));
        if error.is_connect() {
            Self::connect(message)
        } else {
            Self {
                origin: ErrorOrigin::RestLogin,
                ..Self::transport(message)
            }
        }
    }

    pub(crate) fn is_signing_closed(&self) -> bool {
        self.origin == ErrorOrigin::Local && self.code == super::shutdown::SIGNING_CLOSED
    }

    pub(crate) fn is_connect(&self) -> bool {
        matches!(self.origin, ErrorOrigin::Local | ErrorOrigin::WsUpgrade) && self.code == "CONNECT"
    }

    pub(crate) fn is_authentication(&self) -> bool {
        self.code == "AUTHENTICATION_FAILED"
    }

    /// An HTTP 401 refusing the `/relay/ws` upgrade, before any signed intent
    /// was written to the socket.
    pub(crate) fn is_upgrade_authentication(&self) -> bool {
        self.origin == ErrorOrigin::WsUpgrade
            && self.code == "AUTHENTICATION_FAILED"
            && self.http_status == Some(401)
    }

    /// A `REJECTED` submission reply whose code is on the documented
    /// pre-broadcast allowlist and marked retryable.
    pub(crate) fn is_allowlisted_rejection(&self) -> bool {
        self.origin == ErrorOrigin::WsReply(ReplyStatus::Rejected)
            && self.retryable
            && RESENDABLE_REJECTION_CODES.contains(&self.code.as_str())
    }

    /// A non-transient `REJECTED` submission reply (e.g., `INVALID_SIGNATURE`,
    /// `UNAUTHORIZED`, `NONCE_TOO_LOW`, or `RATE_LIMITED` with
    /// `retryable: false`). Still checked on chain in case Relay broadcast it
    /// anyway, but fatal once the chain confirms it never ran.
    pub(crate) fn is_permanent_rejection(&self) -> bool {
        self.origin == ErrorOrigin::WsReply(ReplyStatus::Rejected)
            && !self.is_allowlisted_rejection()
            && !self.is_authentication()
            && !self.retryable
    }
}

impl fmt::Display for RelayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Kuru Relay {}", self.code)?;
        if let Some(status) = self.http_status {
            write!(f, " (HTTP {status})")?;
        }
        write!(f, ": {}", self.message)
    }
}

impl From<EvmError> for RelayError {
    fn from(error: EvmError) -> Self {
        Self::transport(error.to_string())
    }
}

/// What Relay did with a submission it did not refuse.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Submitted {
    /// Scheduled for broadcast as `tx_hash`.
    Broadcast { tx_hash: String },
    /// Relay cannot tell whether the node took `tx_hash`
    /// (`BROADCAST_RESULT_UNKNOWN`); its receipt is the only answer.
    Unknown { tx_hash: String },
}

impl Submitted {
    pub(crate) fn tx_hash(&self) -> &str {
        match self {
            Self::Broadcast { tx_hash } | Self::Unknown { tx_hash } => tx_hash,
        }
    }
}

#[derive(Clone)]
struct Session {
    token: String,
    expires_at: SystemTime,
}

/// Whether the token is scoped to the account the socket is opened for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Login {
    /// Scoped (`uid`), for the account's quota.
    Account,
    /// Wallet-only, as onboarding must before the EOA has `TRADE` on the
    /// account.
    Wallet,
}

/// A key's socket. A clone opens its own, as the shutdown sweep's does.
#[derive(Default)]
struct SocketSlot(Option<RelaySocket>);

impl Clone for SocketSlot {
    fn clone(&self) -> Self {
        Self(None)
    }
}

/// A logged-in trading EOA.
#[derive(Clone)]
pub(crate) struct RelayClient {
    http: reqwest::blocking::Client,
    base_url: String,
    signer: EvmLocalSigner,
    /// The traded account: the socket's `account_id`, and with
    /// [`Login::Account`] the token's `uid`.
    account_id: u64,
    login: Login,
    session: Option<Session>,
    socket: SocketSlot,
    /// When the last submission's write to the socket returned; `None` if it
    /// was not written.
    written_ts: Option<Timestamp>,
}

impl RelayClient {
    pub(crate) fn new(
        base_url: String,
        signer: EvmLocalSigner,
        account_id: u64,
        login: Login,
    ) -> Result<Self, RelayError> {
        let http = reqwest::blocking::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .tcp_keepalive(TCP_KEEPALIVE)
            .build()
            .map_err(|error| RelayError::transport(error.to_string()))?;
        Ok(Self {
            http,
            base_url,
            signer,
            account_id,
            login,
            session: None,
            socket: SocketSlot::default(),
            written_ts: None,
        })
    }

    pub(crate) fn signer(&self) -> &EvmLocalSigner {
        &self.signer
    }

    /// When the last submission's write to the socket returned; `None` if it
    /// was not written.
    pub(super) fn written_ts(&self) -> Option<Timestamp> {
        self.written_ts
    }

    /// Log in unless the current token has a while left.
    pub(crate) fn ensure_session(&mut self) -> Result<(), RelayError> {
        let fresh = self.session.as_ref().is_some_and(|session| {
            session
                .expires_at
                .duration_since(SystemTime::now())
                .is_ok_and(|left| left > TOKEN_RENEW_MARGIN)
        });
        if fresh { Ok(()) } else { self.login() }
    }

    /// A client already holding a long-lived token, so tests can skip login.
    #[cfg(test)]
    pub(crate) fn with_test_session(mut self) -> Self {
        self.session = Some(Session {
            token: "jwt-test".to_owned(),
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        });
        self
    }

    /// Forget the token and its socket, so the next send logs in again and
    /// opens a socket on the new token.
    pub(crate) fn drop_session(&mut self) {
        self.session = None;
        self.socket = SocketSlot::default();
    }

    fn login(&mut self) -> Result<(), RelayError> {
        let wallet = self.signer.address_hex();
        let challenge = self.post("/auth/challenge", None, &json!({ "wallet": wallet }))?;
        let field = |value: &Value, name: &str| -> Result<String, RelayError> {
            value[name]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| RelayError::rest_login(format!("Relay login response has no {name}")))
        };
        let message = field(&challenge, "message")?;
        let signature = self
            .signer
            .sign_digest(&personal_message_digest(message.as_bytes()))
            .map_err(|error| RelayError::rest_login(error.to_string()))?;
        let mut exchange = json!({
            "challengeId": field(&challenge, "challengeId")?,
            "signature": format!("0x{}", hex::encode(signature)),
        });
        if self.login == Login::Account {
            exchange["uid"] = json!(self.account_id.to_string());
        }
        let token = self.post("/auth/token", None, &exchange)?;
        if !field(&token, "wallet")?.eq_ignore_ascii_case(&wallet) {
            return Err(RelayError::rest_login(
                "Relay issued a token for a different wallet".to_owned(),
            ));
        }
        let expires_at = parse_timestamp(&field(&token, "expiresAt")?)?;
        let access_token = field(&token, "accessToken")?;
        if access_token.bytes().any(|b| b < 0x20 || b == 0x7f) {
            return Err(RelayError::rest_login(
                "Relay token is not a valid header".to_owned(),
            ));
        }
        self.session = Some(Session {
            token: access_token,
            expires_at,
        });
        Ok(())
    }

    /// Submit `payload` as `method` on the socket, under a new message ID.
    #[cfg(test)]
    pub(crate) fn submit(
        &mut self,
        method: &str,
        payload: &Value,
    ) -> Result<Submitted, RelayError> {
        self.submit_with_fees(method, payload, Default::default())
    }

    pub(super) fn submit_with_fees(
        &mut self,
        method: &str,
        payload: &Value,
        fees: crate::kuru::KuruRelayFees,
    ) -> Result<Submitted, RelayError> {
        self.send_envelope(method, payload, Value::Null, fees)
    }

    /// Submit with a signed EIP-7702 `authorization7702`.
    pub(crate) fn submit_with_authorization(
        &mut self,
        method: &str,
        payload: &Value,
        authorization7702: Value,
    ) -> Result<Submitted, RelayError> {
        self.send_envelope(method, payload, authorization7702, Default::default())
    }

    fn send_envelope(
        &mut self,
        method: &str,
        payload: &Value,
        authorization7702: Value,
        fees: crate::kuru::KuruRelayFees,
    ) -> Result<Submitted, RelayError> {
        self.written_ts = None;
        let token = self.token()?;
        // The socket's JWT names the wallet, so unlike REST there is no
        // `wallet`, and Relay assigns the `requestId`.
        let mut message = json!({
            "id": uuid_v7(now_ms(), rand::random()),
            "method": method,
            "payload": payload,
            "authorization7702": authorization7702,
        });
        if let Some(priority) = fees.prio_fee_wei {
            message["prioFeeWei"] = Value::String(priority.to_string());
        }
        if let Some(bid) = fees.fastlane_bid_wei {
            message["fastlaneBidWei"] = Value::String(bid.to_string());
        }
        let mut written = None;
        let reply = self.socket()?.request(&token, message, &mut written);
        self.written_ts = written;
        submitted(&reply?)
    }

    /// Between intents: renew the token if it is due, and keep the socket
    /// open on it ([`RelaySocket::keep_alive`]).
    pub(crate) fn keep_alive(&mut self) -> Result<(), RelayError> {
        let token = self.token()?;
        self.socket()?.keep_alive(&token)
    }

    /// The current token, logging in first if it is due.
    fn token(&mut self) -> Result<String, RelayError> {
        self.ensure_session()?;
        self.session
            .as_ref()
            .map(|session| session.token.clone())
            .ok_or_else(|| RelayError::rest_login("Relay login left no token".to_owned()))
    }

    fn socket(&mut self) -> Result<&mut RelaySocket, RelayError> {
        if self.socket.0.is_none() {
            let url = socket_url(&self.base_url, self.account_id);
            self.socket.0 = Some(RelaySocket::new(url)?);
        }
        Ok(self.socket.0.as_mut().expect("socket was just set"))
    }

    #[cfg(test)]
    pub(crate) fn socket_is_open(&self) -> bool {
        self.socket.0.as_ref().is_some_and(RelaySocket::is_open)
    }

    /// POST a login request, turning any refusal into a [`RelayError`].
    fn post(&self, path: &str, token: Option<&str>, body: &Value) -> Result<Value, RelayError> {
        let mut request = self
            .http
            .post(format!("{}{path}", self.base_url))
            .json(body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .map_err(|error| RelayError::from_send(path, &error))?;
        let status = response.status();
        let text = response.text().map_err(|error| RelayError {
            origin: ErrorOrigin::RestLogin,
            ..RelayError::transport(format!("{path}: {}", error_chain(&error)))
        })?;
        let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let refused = !status.is_success()
            || matches!(value["status"].as_str(), Some("REJECTED" | "UNKNOWN"));
        if !refused {
            return Ok(value);
        }
        Err(RelayError {
            code: value["code"].as_str().unwrap_or("HTTP_ERROR").to_owned(),
            message: value["message"]
                .as_str()
                .map_or_else(|| truncate(&text, 200), str::to_owned),
            http_status: Some(status.as_u16()),
            origin: ErrorOrigin::RestLogin,
            retryable: value["retryable"].as_bool().unwrap_or(false),
            retry_after: value["retryAfterMs"].as_u64().map(Duration::from_millis),
            candidate_tx_hash: tx_hash(&value["candidateTxHash"]),
        })
    }
}

/// Relay's reply to a submission. A refusal is a [`RelayError`], including
/// an `UNKNOWN` result, whose candidate hash [`RelayError::unknown_broadcast`]
/// recovers for the caller to poll.
fn submitted(reply: &Value) -> Result<Submitted, RelayError> {
    let status = reply["status"].as_str();
    if let (Some("BROADCAST"), Some(tx_hash)) = (status, tx_hash(&reply["txHash"])) {
        return Ok(Submitted::Broadcast { tx_hash });
    }
    let (reply_status, code) = match (status, reply["code"].as_str()) {
        (Some("REJECTED"), Some(code)) => (ReplyStatus::Rejected, code),
        (Some("UNKNOWN"), Some(code)) => (ReplyStatus::Unknown, code),
        (Some("UNKNOWN"), None) => (ReplyStatus::Unknown, "BROADCAST_RESULT_UNKNOWN"),
        _ => {
            return Err(RelayError::transport(format!(
                "unexpected Relay response: {reply}"
            )));
        }
    };
    Err(RelayError {
        code: code.to_owned(),
        message: reply["message"].as_str().unwrap_or_default().to_owned(),
        http_status: None,
        origin: ErrorOrigin::WsReply(reply_status),
        retryable: reply["retryable"].as_bool().unwrap_or(false),
        retry_after: reply["retryAfterMs"].as_u64().map(Duration::from_millis),
        // The REST reply's `candidateTxHash` is the socket reply's `txHash`.
        candidate_tx_hash: tx_hash(&reply["candidateTxHash"]).or_else(|| tx_hash(&reply["txHash"])),
    })
}

impl RelayError {
    /// No trustworthy proof that the signed intent was not broadcast: a
    /// local failure once the message may have been sent (`TRANSPORT`), or any
    /// `UNKNOWN` or `REJECTED` submission reply (since Relay already received
    /// the signed intent and could have broadcast it anyway). REST login and
    /// pre-send `CONNECT` / upgrade errors never wrote the intent, so they are
    /// not lost replies.
    pub(crate) fn reply_lost(&self) -> bool {
        matches!(self.origin, ErrorOrigin::WsReply(_))
            || (self.origin == ErrorOrigin::Local
                && matches!(self.code.as_str(), "TRANSPORT" | "BROADCAST_RESULT_UNKNOWN"))
    }

    /// The candidate transaction of an `UNKNOWN` `BROADCAST_RESULT_UNKNOWN`
    /// result: it may have been broadcast, so it is polled rather than
    /// reported failed.
    pub(crate) fn unknown_broadcast(&self) -> Option<Submitted> {
        (self.origin == ErrorOrigin::WsReply(ReplyStatus::Unknown)
            && self.code == "BROADCAST_RESULT_UNKNOWN")
            .then(|| self.candidate_tx_hash.clone())
            .flatten()
            .map(|tx_hash| Submitted::Unknown { tx_hash })
    }
}

/// A transaction hash from Relay's reply, if it is one: `0x` and 32 bytes of
/// hex. Anything else names no transaction to poll.
fn tx_hash(value: &Value) -> Option<String> {
    let hash = value.as_str()?;
    let digits = hash.strip_prefix("0x")?;
    (digits.len() == 64 && digits.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| hash.to_owned())
}

/// `error` and each of its sources, joined by `: `, so a log line shows the
/// root cause (refused, reset, TLS, ...) and not only reqwest's summary.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut chain = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        chain.push_str(": ");
        chain.push_str(&cause.to_string());
        source = cause.source();
    }
    chain
}

fn truncate(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

fn parse_timestamp(value: &str) -> Result<SystemTime, RelayError> {
    let parsed = chrono::DateTime::parse_from_rfc3339(value)
        .map_err(|error| RelayError::rest_login(format!("bad Relay expiresAt {value}: {error}")))?;
    let millis = u64::try_from(parsed.timestamp_millis()).unwrap_or(0);
    Ok(UNIX_EPOCH + Duration::from_millis(millis))
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// A lowercase UUIDv7: the millisecond time, then version, variant, and
/// `random`'s bits.
fn uuid_v7(now_ms: u64, random: [u8; 16]) -> String {
    let mut bytes = random;
    bytes[..6].copy_from_slice(&now_ms.to_be_bytes()[2..]);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    let hex = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

#[cfg(test)]
pub(crate) mod tests {
    pub(crate) use super::super::relay_mock::{dropping_relay, mock_relay};
    use super::*;
    use std::time::Instant;

    /// A URL nothing listens on, so every connect is refused. Port 1 is
    /// outside the ephemeral range, so unlike a freed ephemeral port it
    /// cannot be handed to another test's mock.
    pub(crate) const UNBOUND_URL: &str = "http://127.0.0.1:1";

    pub(crate) fn signer() -> EvmLocalSigner {
        EvmLocalSigner::from_private_key_hex(&format!("{:064x}", 1)).unwrap()
    }

    pub(crate) const WALLET: &str = "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf";

    pub(crate) fn login_script(expires_at: &str) -> Vec<(&'static str, u16, Value)> {
        login_script_with(expires_at, "jwt-1")
    }

    /// A login that issues `token`.
    pub(crate) fn login_script_with(
        expires_at: &str,
        token: &str,
    ) -> Vec<(&'static str, u16, Value)> {
        vec![
            (
                "/auth/challenge",
                200,
                json!({"challengeId": "8c4a11c6eb574d16972fac2a8c85a6dc", "message": "sign me", "expiresAt": "2099-01-01T00:00:00Z"}),
            ),
            (
                "/auth/token",
                200,
                json!({"accessToken": token, "tokenType": "Bearer", "expiresAt": expires_at, "wallet": WALLET}),
            ),
        ]
    }

    /// A well-formed transaction hash: `byte` repeated 32 times.
    pub(crate) fn hash(byte: &str) -> String {
        format!("0x{}", byte.repeat(32))
    }

    /// Relay's socket reply scheduling `tx_hash`.
    pub(crate) fn broadcast(tx_hash: &str) -> (&'static str, u16, Value) {
        (
            "/relay",
            200,
            json!({"status": "BROADCAST", "requestId": "018f5ef2-88a1-7b41-a826-4b679010f87f", "txHash": tx_hash, "sponsorAddress": WALLET, "sponsorNonce": "1", "transactionType": "DYNAMIC_FEE", "retryable": false}),
        )
    }

    /// Relay's socket reply refusing a submission with `code`.
    pub(crate) fn rejected(code: &str, retryable: bool) -> (&'static str, u16, Value) {
        (
            "/relay",
            200,
            json!({"status": "REJECTED", "code": code, "message": "no", "retryable": retryable}),
        )
    }

    #[test]
    fn logs_in_over_rest_then_submits_on_one_socket() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(broadcast(&hash("aa")));
        script.push(broadcast(&hash("bb")));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        let first = client.submit("wallet.execute_batch", &json!({})).unwrap();
        let second = client.submit("wallet.execute_batch", &json!({})).unwrap();

        assert_eq!(first.tx_hash(), hash("aa"));
        assert_eq!(second.tx_hash(), hash("bb"));
        let received = server.join().unwrap();
        assert_eq!(received[0].path, "/auth/challenge");
        assert_eq!(received[0].body, json!({"wallet": WALLET}));
        assert_eq!(received[1].body["uid"], "77");
        assert_eq!(
            received[1].body["challengeId"],
            "8c4a11c6eb574d16972fac2a8c85a6dc"
        );
        let signature = signer()
            .sign_digest(&personal_message_digest(b"sign me"))
            .unwrap();
        assert_eq!(
            received[1].body["signature"],
            format!("0x{}", hex::encode(signature))
        );
        // One login and one socket serve both sends.
        for send in &received[2..] {
            assert_eq!(send.path, "/relay");
            assert_eq!(send.socket, Some(0));
            assert_eq!(send.upgrade.as_deref(), Some("/relay/ws?account_id=77"));
            assert_eq!(send.authorization.as_deref(), Some("Bearer jwt-1"));
            assert_eq!(send.body["method"], "wallet.execute_batch");
            assert_eq!(send.body["authorization7702"], Value::Null);
            // The socket's token names the wallet; Relay assigns the request ID.
            assert_eq!(send.body.get("wallet"), None);
            assert_eq!(send.body.get("requestId"), None);
            assert_eq!(send.body.get("prioFeeWei"), None);
            assert_eq!(send.body.get("fastlaneBidWei"), None);
        }
        assert_ne!(received[2].body["id"], received[3].body["id"]);
    }

    #[test]
    fn a_renewed_token_opens_a_new_socket() {
        let soon = chrono::Utc::now() + chrono::Duration::seconds(30);
        let mut script = login_script_with(&soon.to_rfc3339(), "jwt-1");
        script.push(broadcast(&hash("aa")));
        script.extend(login_script_with("2099-01-01T00:00:00Z", "jwt-2"));
        script.push(broadcast(&hash("bb")));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        client.submit("wallet.execute_batch", &json!({})).unwrap();
        client.submit("wallet.execute_batch", &json!({})).unwrap();

        let received = server.join().unwrap();
        assert_eq!(received[2].socket, Some(0));
        assert_eq!(received[2].authorization.as_deref(), Some("Bearer jwt-1"));
        assert_eq!(received[5].socket, Some(1));
        assert_eq!(received[5].authorization.as_deref(), Some("Bearer jwt-2"));
    }

    #[test]
    fn relay_fees_are_independent_and_do_not_leak_between_submissions() {
        use crate::kuru::KuruRelayFees;
        use std::num::NonZeroU128;

        let mut script = login_script("2099-01-01T00:00:00Z");
        for byte in ["aa", "bb", "cc"] {
            script.push(broadcast(&hash(byte)));
        }
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();
        let payload = json!({"header": {"nonce": "7"}});
        for (priority, bid) in [(45_000_000_000, 0), (0, u128::MAX), (0, 0)] {
            let fees = KuruRelayFees {
                prio_fee_wei: NonZeroU128::new(priority),
                fastlane_bid_wei: NonZeroU128::new(bid),
            };
            client
                .submit_with_fees("wallet.execute_replace_by_slot_packed", &payload, fees)
                .unwrap();
        }
        let received = server.join().unwrap();
        let sends = &received[2..];
        assert_eq!(sends[0].body["prioFeeWei"], "45000000000");
        assert!(sends[0].body.get("fastlaneBidWei").is_none());
        assert_eq!(sends[1].body["fastlaneBidWei"], u128::MAX.to_string());
        assert!(sends[1].body.get("prioFeeWei").is_none());
        assert!(sends[2].body.get("prioFeeWei").is_none());
        assert!(sends[2].body.get("fastlaneBidWei").is_none());
        for send in sends {
            assert_eq!(send.body["payload"], payload);
        }
    }

    #[test]
    fn a_socket_relay_closed_between_intents_is_replaced_before_the_send() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(broadcast(&hash("aa")));
        script.push(("close", 0, Value::Null));
        script.push(broadcast(&hash("bb")));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        client.submit("wallet.execute_batch", &json!({})).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        let second = client.submit("wallet.execute_batch", &json!({})).unwrap();

        assert_eq!(second.tx_hash(), hash("bb"));
        let received = server.join().unwrap();
        assert_eq!(received[3].socket, Some(1));
    }

    #[test]
    fn outcomes_and_other_messages_before_the_reply_are_skipped() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            200,
            json!([
                {"type": "transaction.outcome", "id": "earlier", "status": "CONFIRMED", "txHash": hash("99")},
                {"id": "someone-else", "status": "BROADCAST", "txHash": hash("98"), "retryable": false},
                "not json",
                {"status": "BROADCAST", "txHash": hash("aa"), "retryable": false},
            ]),
        ));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        let submitted = client.submit("wallet.execute_batch", &json!({})).unwrap();

        assert_eq!(submitted.tx_hash(), hash("aa"));
        server.join().unwrap();
    }

    #[test]
    fn keep_alive_logs_in_and_opens_the_socket() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(broadcast(&hash("aa")));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        client.keep_alive().unwrap();
        assert!(client.socket_is_open());
        client.submit("wallet.execute_batch", &json!({})).unwrap();

        assert_eq!(server.join().unwrap()[2].socket, Some(0));
    }

    #[test]
    fn refusals_carry_their_code_and_retry_advice() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "RATE_LIMITED", "message": "slow down", "retryable": true, "retryAfterMs": 250}),
        ));
        script.push((
            "/relay",
            200,
            json!({"status": "UNKNOWN", "code": "BROADCAST_RESULT_UNKNOWN", "message": "?", "retryable": false, "txHash": hash("cc")}),
        ));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        let limited = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(limited.code, "RATE_LIMITED");
        assert_eq!(limited.origin, ErrorOrigin::WsReply(ReplyStatus::Rejected));
        assert!(limited.retryable);
        assert!(limited.is_allowlisted_rejection());
        assert!(!limited.is_permanent_rejection());
        assert_eq!(limited.retry_after, Some(Duration::from_millis(250)));
        assert_eq!(limited.unknown_broadcast(), None);
        assert!(limited.reply_lost());

        let unknown = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(unknown.origin, ErrorOrigin::WsReply(ReplyStatus::Unknown));
        assert!(!unknown.is_allowlisted_rejection());
        assert!(!unknown.is_permanent_rejection());
        assert!(unknown.reply_lost());
        assert_eq!(
            unknown.unknown_broadcast(),
            Some(Submitted::Unknown {
                tx_hash: hash("cc")
            })
        );
        server.join().unwrap();
    }

    #[test]
    fn unknown_any_code_and_non_allowlisted_rejected_are_reply_lost_and_not_allowlisted() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            200,
            json!({"status": "UNKNOWN", "code": "RATE_LIMITED", "message": "ambiguous", "retryable": true, "txHash": hash("dd")}),
        ));
        script.push((
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "INTERNAL_ERROR", "message": "oops", "retryable": true}),
        ));
        script.push((
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "RATE_LIMITED", "message": "banned", "retryable": false}),
        ));
        script.push((
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "AUTHENTICATION_FAILED", "message": "expired", "retryable": false}),
        ));
        script.push((
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "SIGNING_CLOSED", "message": "spoof", "retryable": false}),
        ));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        let unknown_rl = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(
            unknown_rl.origin,
            ErrorOrigin::WsReply(ReplyStatus::Unknown)
        );
        assert!(!unknown_rl.is_allowlisted_rejection());
        assert!(!unknown_rl.is_permanent_rejection());
        assert_eq!(unknown_rl.unknown_broadcast(), None);
        assert!(unknown_rl.reply_lost());

        let internal = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(internal.origin, ErrorOrigin::WsReply(ReplyStatus::Rejected));
        assert!(!internal.is_allowlisted_rejection());
        assert!(!internal.is_permanent_rejection());
        assert!(internal.reply_lost());

        let non_retryable_rl = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(non_retryable_rl.code, "RATE_LIMITED");
        assert!(!non_retryable_rl.is_allowlisted_rejection());
        assert!(non_retryable_rl.is_permanent_rejection());
        assert!(non_retryable_rl.reply_lost());

        let ws_auth = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert!(ws_auth.is_authentication());
        assert!(!ws_auth.is_upgrade_authentication());
        assert!(!ws_auth.is_allowlisted_rejection());
        assert!(!ws_auth.is_permanent_rejection());
        assert!(ws_auth.reply_lost());

        let spoofed_closed = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(spoofed_closed.code, "SIGNING_CLOSED");
        assert!(!spoofed_closed.is_signing_closed());
        assert!(spoofed_closed.is_permanent_rejection());
        assert!(spoofed_closed.reply_lost());

        server.join().unwrap();
    }

    #[test]
    fn rest_login_errors_cannot_spoof_connect_upgrade_auth_signing_closed_or_lost_reply() {
        let (url, server) = mock_relay(vec![
            (
                "/auth/challenge",
                400,
                json!({"code": "CONNECT", "retryable": true}),
            ),
            (
                "/auth/challenge",
                401,
                json!({"code": "AUTHENTICATION_FAILED"}),
            ),
            ("/auth/challenge", 400, json!({"code": "SIGNING_CLOSED"})),
            ("/auth/challenge", 500, json!({"code": "TRANSPORT"})),
        ]);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        for expected_code in [
            "CONNECT",
            "AUTHENTICATION_FAILED",
            "SIGNING_CLOSED",
            "TRANSPORT",
        ] {
            let error = client
                .submit("wallet.execute_batch", &json!({}))
                .unwrap_err();
            assert_eq!(error.code, expected_code);
            assert_eq!(error.origin, ErrorOrigin::RestLogin);
            assert!(!error.is_connect());
            assert!(!error.is_upgrade_authentication());
            assert!(!error.is_signing_closed());
            assert!(!error.is_allowlisted_rejection());
            assert!(!error.reply_lost());
        }
        server.join().unwrap();
    }

    #[test]
    fn malformed_login_responses_are_rest_login_and_not_lost_replies() {
        let challenge = (
            "/auth/challenge",
            200,
            json!({"challengeId": "c1", "message": "sign me", "expiresAt": "2099-01-01T00:00:00Z"}),
        );
        let (url, server) = mock_relay(vec![
            challenge.clone(),
            (
                "/auth/token",
                200,
                json!({"accessToken": "jwt-1", "expiresAt": "2099-01-01T00:00:00Z", "wallet": "0x0000000000000000000000000000000000000001"}),
            ),
            challenge.clone(),
            (
                "/auth/token",
                200,
                json!({"accessToken": "jwt-1", "expiresAt": "not-a-timestamp", "wallet": WALLET}),
            ),
            challenge,
            (
                "/auth/token",
                200,
                json!({"accessToken": "bad\r\ntoken", "expiresAt": "2099-01-01T00:00:00Z", "wallet": WALLET}),
            ),
        ]);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        for _ in 0..3 {
            let error = client
                .submit("wallet.execute_batch", &json!({}))
                .unwrap_err();
            assert_eq!(error.origin, ErrorOrigin::RestLogin);
            assert!(!error.reply_lost());
            assert!(client.session.is_none());
        }
        server.join().unwrap();
    }

    /// A hash that is not 32 bytes of hex names no transaction. A broadcast
    /// with one is a reply that tells nothing, as is an unknown result whose
    /// candidate is one, or that has none: either way Relay may have sent the
    /// intent.
    #[test]
    fn a_malformed_transaction_hash_is_a_lost_reply() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        for bad in [
            "0xaa".to_owned(),
            "aa".repeat(32),
            format!("0x{}", "zz".repeat(32)),
        ] {
            script.push(broadcast(&bad));
        }
        script.push((
            "/relay",
            200,
            json!({"status": "UNKNOWN", "code": "BROADCAST_RESULT_UNKNOWN", "retryable": false, "txHash": "0xcc"}),
        ));
        script.push((
            "/relay",
            200,
            json!({"status": "UNKNOWN", "retryable": false}),
        ));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account).unwrap();

        for _ in 0..3 {
            let error = client
                .submit("wallet.execute_batch", &json!({}))
                .unwrap_err();
            assert_eq!(error.code, "TRANSPORT");
            assert!(error.reply_lost());
        }
        for _ in 0..2 {
            let unknown = client
                .submit("wallet.execute_batch", &json!({}))
                .unwrap_err();
            assert_eq!(unknown.unknown_broadcast(), None);
            assert!(unknown.reply_lost());
        }
        server.join().unwrap();
    }

    #[test]
    fn a_refused_connection_is_a_retryable_connect_error_with_its_cause() {
        let mut client = RelayClient::new(UNBOUND_URL.to_owned(), signer(), 77, Login::Account)
            .unwrap()
            .with_test_session();

        let error = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();

        assert_eq!(error.code, "CONNECT");
        assert!(error.retryable);
        assert_eq!(error.http_status, None);
        assert!(error.message.starts_with("/relay/ws: "), "{error}");
        assert!(error.message.contains("Connection refused"), "{error}");
    }

    #[test]
    fn a_refused_upgrade_sent_nothing() {
        let (url, server) = mock_relay(vec![
            ("/relay/ws", 401, json!({"code": "AUTHENTICATION_FAILED"})),
            ("/relay/ws", 502, json!("<html>bad gateway</html>")),
        ]);
        let mut client = RelayClient::new(url, signer(), 77, Login::Account)
            .unwrap()
            .with_test_session();

        let refused = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert!(refused.is_authentication(), "{refused}");
        assert_eq!(refused.http_status, Some(401));
        assert!(!refused.reply_lost());

        let gateway = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(gateway.code, "CONNECT");
        assert!(gateway.retryable);
        assert_eq!(gateway.http_status, Some(502));
        assert!(gateway.message.contains("bad gateway"), "{gateway}");
        let received = server.join().unwrap();
        assert_eq!(
            received[0].authorization.as_deref(),
            Some("Bearer jwt-test")
        );
    }

    #[test]
    fn a_connection_dropped_after_the_message_is_a_fatal_transport_error() {
        let (url, server) = dropping_relay();
        let mut client = RelayClient::new(url, signer(), 77, Login::Account)
            .unwrap()
            .with_test_session();

        let started = Instant::now();
        let error = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();

        assert_eq!(error.code, "TRANSPORT");
        assert!(!error.retryable);
        assert!(error.reply_lost());
        assert!(error.message.contains("before the reply"), "{error}");
        // Found when the connection ends, not at the reply timeout.
        assert!(started.elapsed() < super::super::relay_socket::REPLY_TIMEOUT);
        assert_eq!(server.join().unwrap(), 1);
    }

    #[test]
    fn uuid_v7_is_canonical() {
        let id = uuid_v7(0x0192_3456_789a, [0xff; 16]);
        assert_eq!(id, "01923456-789a-7fff-bfff-ffffffffffff");
    }

    #[test]
    fn base_url_follows_the_chain_unless_configured() {
        assert_eq!(base_url(None, 143).unwrap(), MAINNET_URL);
        assert_eq!(base_url(None, 10_143).unwrap(), TESTNET_URL);
        assert!(base_url(None, 1).is_err());
        assert_eq!(
            base_url(Some("http://relay.local/".into()), 1).unwrap(),
            "http://relay.local"
        );
    }
}
