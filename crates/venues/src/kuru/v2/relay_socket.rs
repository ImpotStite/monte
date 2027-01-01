//! Kuru Relay's websocket (`/relay/ws`, `docs.kuru.io/api/relay/asyncapi.yaml`):
//! one connection per trading key, bound to its wallet by the JWT in the
//! upgrade's `Authorization` header and to the traded account by
//! `?account_id=`. Each submission is a message with a connection-local `id`;
//! Relay answers it with one message carrying the same `id`, then later
//! sends the transaction's `transaction.outcome` on the same connection.
//!
//! The venue answers each call from the chain, as it always has, so an
//! outcome message changes nothing; each one but `CONFIRMED` is logged, so a
//! transaction Relay reverted, replaced, or lost track of shows in the
//! journal. A key keeps one intent in flight, so at most a few outcomes are
//! ever pending, far below Relay's 64 per connection.
//!
//! Relay does not document heartbeats, close codes, or what an open socket
//! does once its JWT expires. So the client pings an idle socket and replaces
//! one that stops answering, and it replaces the socket whenever the token is
//! renewed. Both happen only between intents, with nothing in flight.

use super::relay::RelayError;
use crate::live_session::Socket;
use crate::worker::now_timestamp_ns;
use futures_util::{SinkExt, StreamExt};
use monte_core::Timestamp;
use serde_json::Value;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::time::{Instant, timeout};
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{self, Message};

/// Bounds opening the socket, and waiting for the reply to a submission.
/// As over REST, a reply that has not come in this long is lost.
pub(super) const REPLY_TIMEOUT: Duration = Duration::from_secs(5);
/// An idle socket that has been silent this long is pinged.
const PING_AFTER: Duration = Duration::from_secs(15);
/// A ping unanswered this long marks the socket dead.
const PONG_LIMIT: Duration = Duration::from_secs(10);

/// Relay's websocket URL for `account_id`, from its REST base URL.
pub(super) fn socket_url(base_url: &str, account_id: u64) -> String {
    let base = base_url.trim_end_matches('/');
    let base = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        base.to_owned()
    };
    format!("{base}/relay/ws?account_id={account_id}")
}

/// One key's connection, opened on first use.
pub(super) struct RelaySocket {
    runtime: Runtime,
    url: String,
    live: Option<Live>,
}

struct Live {
    socket: Socket,
    /// The token the connection was opened with.
    token: String,
    /// When anything last arrived, and when an unanswered ping went out.
    last_heard: Instant,
    ping_sent: Option<Instant>,
}

impl RelaySocket {
    pub(super) fn new(url: String) -> Result<Self, RelayError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| {
                RelayError::ws_upgrade(format!("cannot start the Relay socket runtime: {error}"))
            })?;
        Ok(Self {
            runtime,
            url,
            live: None,
        })
    }

    /// Send `message` and return Relay's reply to it: the message with the
    /// same `id`. `written` is set to when the write returned, and left alone
    /// if it did not.
    ///
    /// Any failure before the message is written (opening the socket, or a
    /// socket found closed) left Relay with nothing, and is a retryable
    /// `CONNECT`, or `AUTHENTICATION_FAILED` for a refused token. Any failure
    /// after it (a close, an error, no reply within [`REPLY_TIMEOUT`]) may
    /// come after Relay broadcast it, and is a `TRANSPORT` error: the caller
    /// settles it from the chain rather than resend.
    pub(super) fn request(
        &mut self,
        token: &str,
        message: Value,
        written: &mut Option<Timestamp>,
    ) -> Result<Value, RelayError> {
        let id = message["id"].as_str().unwrap_or_default().to_owned();
        let (runtime, url, live) = (&self.runtime, &self.url, &mut self.live);
        runtime.block_on(async {
            prepare(url, token, live).await?;
            let Some(open) = live.as_mut() else {
                return Err(RelayError::ws_upgrade(
                    "Relay socket is not open".to_owned(),
                ));
            };
            if let Err(error) = open.socket.send(Message::text(message.to_string())).await {
                *live = None;
                return Err(match error {
                    // Nothing was written.
                    tungstenite::Error::AlreadyClosed | tungstenite::Error::ConnectionClosed => {
                        RelayError::connect(format!("/relay/ws: {error}"))
                    }
                    error => RelayError::transport(format!("/relay/ws: {error}")),
                });
            }
            *written = Some(now_timestamp_ns());
            let reply = timeout(REPLY_TIMEOUT, read_reply(open, &id)).await;
            match reply {
                Ok(Ok(reply)) => Ok(reply),
                Ok(Err(error)) => {
                    *live = None;
                    Err(error)
                }
                Err(_) => {
                    *live = None;
                    Err(RelayError::transport(format!(
                        "/relay/ws: no reply to {id} within {REPLY_TIMEOUT:?}"
                    )))
                }
            }
        })
    }

    /// Between intents: replace a socket opened with an older token, read
    /// what has arrived, and ping a quiet socket or drop a dead one. Then
    /// open one if there is none, so the next intent does not wait for it.
    pub(super) fn keep_alive(&mut self, token: &str) -> Result<(), RelayError> {
        let (runtime, url, live) = (&self.runtime, &self.url, &mut self.live);
        runtime.block_on(async {
            prepare(url, token, live).await?;
            let Some(open) = live.as_mut() else {
                return Ok(());
            };
            let now = Instant::now();
            match open.ping_sent {
                Some(sent) if now.duration_since(sent) >= PONG_LIMIT => {
                    eprintln!(
                        "KURU2 Relay socket: no answer to a ping in {PONG_LIMIT:?}; reconnecting"
                    );
                    *live = None;
                    return prepare(url, token, live).await;
                }
                Some(_) => {}
                None if now.duration_since(open.last_heard) >= PING_AFTER => {
                    if open
                        .socket
                        .send(Message::Ping(Vec::new().into()))
                        .await
                        .is_err()
                    {
                        *live = None;
                        return prepare(url, token, live).await;
                    }
                    open.ping_sent = Some(now);
                }
                None => {}
            }
            Ok(())
        })
    }

    #[cfg(test)]
    pub(super) fn is_open(&self) -> bool {
        self.live.is_some()
    }
}

/// Make `live` an open socket on `token`, with nothing unread: close one
/// opened with another token, drop one Relay closed, and open one if needed.
async fn prepare(url: &str, token: &str, live: &mut Option<Live>) -> Result<(), RelayError> {
    if live.as_ref().is_some_and(|open| open.token != token)
        && let Some(mut old) = live.take()
    {
        let _ = timeout(Duration::from_secs(1), old.socket.close(None)).await;
    }
    if let Some(open) = live.as_mut()
        && !drain(open).await
    {
        *live = None;
    }
    if live.is_none() {
        *live = Some(open_socket(url, token).await?);
    }
    Ok(())
}

/// Read whatever has already arrived, without waiting. False once the
/// connection has ended.
async fn drain(open: &mut Live) -> bool {
    // On a current-thread runtime, yielding polls the IO driver without
    // sleeping, so frames that arrived since it last ran are seen below.
    tokio::task::yield_now().await;
    loop {
        match timeout(Duration::ZERO, open.socket.next()).await {
            // Nothing more has arrived.
            Err(_) => return true,
            Ok(Some(Ok(message))) => {
                if !heard(open, &message) {
                    return false;
                }
            }
            Ok(Some(Err(_)) | None) => return false,
        }
    }
}

/// Note `message` arriving, logging an outcome other than `CONFIRMED`. False
/// if it closes the connection. A stale reply needs nothing: the receipt
/// poller answers each intent.
fn heard(open: &mut Live, message: &Message) -> bool {
    open.last_heard = Instant::now();
    open.ping_sent = None;
    if let Message::Text(text) = message
        && let Some(line) = outcome_line(text)
    {
        eprintln!("{line}");
    }
    !matches!(message, Message::Close(_))
}

/// The log line for a `transaction.outcome` message, unless it is
/// `CONFIRMED`: Relay sends one for every transaction it scheduled, and the
/// others name the transactions that did not land as sent.
fn outcome_line(text: &str) -> Option<String> {
    let value: Value = serde_json::from_str(text).ok()?;
    if value["type"].as_str() != Some("transaction.outcome") {
        return None;
    }
    let status = value["status"].as_str().unwrap_or("?");
    if status == "CONFIRMED" {
        return None;
    }
    let field = |name: &str| value[name].as_str().unwrap_or("-").to_owned();
    let mut line = format!(
        "KURU2 Relay outcome {status} for message {}: request {} tx {}",
        field("id"),
        field("requestId"),
        field("txHash"),
    );
    if let Some(replacement) = value["replacementTxHash"].as_str() {
        line.push_str(&format!(" replaced by {replacement}"));
    }
    if let Some(block) = value["blockNumber"].as_str() {
        line.push_str(&format!(" in block {block}"));
    }
    if value["revert"].is_object() {
        line.push_str(&format!(" revert {}", value["revert"]));
    }
    Some(line)
}

async fn read_reply(open: &mut Live, id: &str) -> Result<Value, RelayError> {
    loop {
        let message = match open.socket.next().await {
            Some(Ok(message)) => message,
            Some(Err(error)) => {
                return Err(RelayError::transport(format!(
                    "/relay/ws: {error} before the reply to {id}"
                )));
            }
            None => {
                return Err(RelayError::transport(format!(
                    "/relay/ws: connection closed before the reply to {id}"
                )));
            }
        };
        if !heard(open, &message) {
            return Err(RelayError::transport(format!(
                "/relay/ws: closed by Relay ({message}) before the reply to {id}"
            )));
        }
        let Message::Text(text) = message else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            eprintln!("KURU2 Relay socket: ignoring a message that is not JSON: {text}");
            continue;
        };
        if value["type"].is_null() && value["id"].as_str() == Some(id) {
            return Ok(value);
        }
    }
}

async fn open_socket(url: &str, token: &str) -> Result<Live, RelayError> {
    let mut request = url
        .into_client_request()
        .map_err(|error| RelayError::ws_upgrade(format!("bad Relay socket URL {url}: {error}")))?;
    let bearer = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|_| RelayError::ws_upgrade("Relay token is not a valid header".to_owned()))?;
    request.headers_mut().insert("Authorization", bearer);
    let socket = match timeout(
        REPLY_TIMEOUT,
        connect_async_with_config(request, None, true),
    )
    .await
    {
        Ok(Ok((socket, _))) => socket,
        Ok(Err(tungstenite::Error::Http(response))) => {
            let status = response.status().as_u16();
            let body: String = response
                .body()
                .as_deref()
                .map(|body| String::from_utf8_lossy(body).chars().take(200).collect())
                .unwrap_or_default();
            let mut error = RelayError::connect(format!("/relay/ws upgrade refused: {body}"));
            error.origin = super::relay::ErrorOrigin::WsUpgrade;
            error.http_status = Some(status);
            if status == 401 {
                error.code = "AUTHENTICATION_FAILED".to_owned();
                error.retryable = false;
            }
            return Err(error);
        }
        Ok(Err(error)) => return Err(RelayError::connect(format!("/relay/ws: {error}"))),
        Err(_) => {
            return Err(RelayError::connect(format!(
                "/relay/ws: not open after {REPLY_TIMEOUT:?}"
            )));
        }
    };
    Ok(Live {
        socket,
        token: token.to_owned(),
        last_heard: Instant::now(),
        ping_sent: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_other_than_confirmed_are_logged() {
        let outcome = |status: &str, extra: &str| {
            format!(
                r#"{{"type":"transaction.outcome","id":"m1","requestId":"r1","status":"{status}","txHash":"0xaa"{extra}}}"#
            )
        };
        assert_eq!(
            outcome_line(&outcome("CONFIRMED", r#","blockNumber":"5""#)),
            None
        );
        assert_eq!(
            outcome_line(&outcome(
                "REPLACED",
                r#","replacementTxHash":"0xbb","blockNumber":"7""#
            ))
            .unwrap(),
            "KURU2 Relay outcome REPLACED for message m1: request r1 tx 0xaa replaced by 0xbb in block 7"
        );
        assert_eq!(
            outcome_line(&outcome("UNKNOWN", "")).unwrap(),
            "KURU2 Relay outcome UNKNOWN for message m1: request r1 tx 0xaa"
        );
        let reverted = outcome_line(&outcome(
            "REVERTED",
            r#","revert":{"source":"trace","name":"Error"}"#,
        ))
        .unwrap();
        assert!(
            reverted.contains("REVERTED") && reverted.contains(r#""source":"trace""#),
            "{reverted}"
        );
        // Replies and anything not JSON are not outcomes.
        assert_eq!(
            outcome_line(r#"{"id":"m1","status":"BROADCAST","txHash":"0xaa"}"#),
            None
        );
        assert_eq!(outcome_line("not json"), None);
    }

    /// The write's time is taken when the write returns, not when Relay
    /// replies.
    #[test]
    fn a_request_reports_when_it_was_written_not_when_it_was_answered() {
        const REPLY_DELAY: Duration = Duration::from_millis(100);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let mut socket = tungstenite::accept(listener.accept().unwrap().0).unwrap();
            socket.read().unwrap();
            std::thread::sleep(REPLY_DELAY);
            socket.send(Message::text(r#"{"id":"m1"}"#)).unwrap();
        });
        let mut written = None;
        RelaySocket::new(url)
            .unwrap()
            .request("jwt", serde_json::json!({"id": "m1"}), &mut written)
            .unwrap();
        let answered = now_timestamp_ns();
        assert!(answered - written.unwrap() >= REPLY_DELAY.as_nanos() as u64);
        server.join().unwrap();
    }

    #[test]
    fn the_socket_url_follows_the_rest_base() {
        assert_eq!(
            socket_url("https://relay.mainnet.kuru.io", 77),
            "wss://relay.mainnet.kuru.io/relay/ws?account_id=77"
        );
        assert_eq!(
            socket_url("http://127.0.0.1:9/", 7),
            "ws://127.0.0.1:9/relay/ws?account_id=7"
        );
    }
}
