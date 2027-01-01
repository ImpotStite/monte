//! Blocking JSON-RPC over HTTP. Errors never echo the endpoint URL, which may
//! embed an API key.

use super::EvmError;
use super::hex::{decode_hex_data, hex_data, parse_hex_u64, parse_hex_u128};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

/// A failed JSON-RPC call. `may_be_live` is set when the request may have
/// reached the node without a usable answer, so a sent transaction must still
/// be polled. `transient` is set when the request failed in transit or the
/// endpoint was unavailable (HTTP 5xx) or rate limiting (429), so repeating a
/// read may succeed. `code` is the JSON-RPC error code when the node answered
/// with an error.
#[derive(Debug)]
pub(crate) struct RpcCallError {
    pub(crate) message: String,
    pub(crate) may_be_live: bool,
    pub(crate) transient: bool,
    pub(crate) code: Option<i64>,
}

impl From<RpcCallError> for EvmError {
    fn from(error: RpcCallError) -> Self {
        EvmError(error.message)
    }
}

impl From<RpcCallError> for monte_execution::ExecutionError {
    fn from(error: RpcCallError) -> Self {
        Self::new(error.message)
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: Option<T>,
    error: Option<NodeError>,
}

#[derive(Deserialize)]
struct NodeError {
    code: i64,
    message: String,
}

/// One JSON-RPC call; `Ok(None)` when the node answers with a null result.
pub(crate) fn post_json_rpc<T: for<'de> Deserialize<'de>>(
    http: &reqwest::blocking::Client,
    url: &str,
    method: &str,
    params: Value,
) -> Result<Option<T>, RpcCallError> {
    post_json_rpc_with_timeout(http, url, method, params, None)
}

/// [`post_json_rpc`] with a timeout for this request only.
pub(crate) fn post_json_rpc_with_timeout<T: for<'de> Deserialize<'de>>(
    http: &reqwest::blocking::Client,
    url: &str,
    method: &str,
    params: Value,
    timeout: Option<Duration>,
) -> Result<Option<T>, RpcCallError> {
    let error = |message: String, may_be_live: bool, transient: bool| RpcCallError {
        message,
        may_be_live,
        transient,
        code: None,
    };
    let payload = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let mut request = http.post(url).json(&payload);
    if let Some(timeout) = timeout {
        request = request.timeout(timeout);
    }
    let response = request.send().map_err(|e| {
        let may_be_live = !e.is_connect();
        error(
            format!("rpc {method} send failed: {}", e.without_url()),
            may_be_live,
            true,
        )
    })?;
    let status = response.status();
    let body = response.text().map_err(|e| {
        error(
            format!("rpc {method} body read failed: {}", e.without_url()),
            true,
            true,
        )
    })?;
    if !status.is_success() {
        return Err(error(
            format!("rpc {method} failed with HTTP {status}: {body}"),
            status.is_server_error(),
            status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS,
        ));
    }
    let envelope: Envelope<T> = serde_json::from_str(&body).map_err(|e| {
        error(
            format!("rpc {method} decode failed: {e}: {body}"),
            true,
            false,
        )
    })?;
    if let Some(node_error) = envelope.error {
        return Err(RpcCallError {
            message: format!(
                "rpc {method} returned error {}: {}",
                node_error.code, node_error.message
            ),
            may_be_live: false,
            transient: false,
            code: Some(node_error.code),
        });
    }
    Ok(envelope.result)
}

/// A JSON-RPC endpoint and the HTTP client that reaches it. Cloning shares the
/// client's connection pool.
#[derive(Clone)]
pub(crate) struct JsonRpc {
    http: reqwest::blocking::Client,
    url: String,
}

/// Keep idle pooled RPC sockets alive behind NATs and load balancers.
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);

impl JsonRpc {
    pub(crate) fn new(url: impl Into<String>, timeout: Option<Duration>) -> Result<Self, EvmError> {
        let mut builder = reqwest::blocking::Client::builder()
            .tcp_keepalive(TCP_KEEPALIVE)
            .redirect(reqwest::redirect::Policy::none());
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }
        let http = builder
            .build()
            .map_err(|_| EvmError::new("cannot build JSON-RPC client"))?;
        Ok(Self {
            http,
            url: url.into(),
        })
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    pub(crate) fn http(&self) -> &reqwest::blocking::Client {
        &self.http
    }

    pub(crate) fn nullable<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Option<T>, RpcCallError> {
        post_json_rpc(&self.http, &self.url, method, params)
    }

    pub(crate) fn call<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, EvmError> {
        self.nullable(method, params)?
            .ok_or_else(|| EvmError::new(format!("rpc {method} returned no result")))
    }

    pub(crate) fn hex_u64(&self, method: &str, params: Value) -> Result<u64, EvmError> {
        parse_hex_u64(&self.call::<String>(method, params)?)
    }

    /// Verify that the endpoint serves `expected_chain_id` via `eth_chainId`.
    pub(crate) fn ensure_chain_id(
        &self,
        venue: &str,
        expected_chain_id: u64,
    ) -> Result<(), EvmError> {
        let actual = self.hex_u64("eth_chainId", json!([]))?;
        if actual != expected_chain_id {
            return Err(EvmError::new(format!(
                "{venue} RPC is not chain {expected_chain_id} (got {actual})"
            )));
        }
        Ok(())
    }

    pub(crate) fn hex_u128(&self, method: &str, params: Value) -> Result<u128, EvmError> {
        parse_hex_u128(&self.call::<String>(method, params)?)
    }

    /// `eth_call` against `to` at the latest block.
    pub(crate) fn eth_call(&self, to: &str, data: &[u8]) -> Result<Vec<u8>, EvmError> {
        self.eth_call_at(to, data, "latest")
    }

    /// `eth_call` against `to` at `block`: a tag such as `"latest"`, or a
    /// hex block number.
    pub(crate) fn eth_call_at(
        &self,
        to: &str,
        data: &[u8],
        block: &str,
    ) -> Result<Vec<u8>, EvmError> {
        let result: String = self.call(
            "eth_call",
            json!([{"to": to, "data": hex_data(data)}, block]),
        )?;
        decode_hex_data(&result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn json_rpc_does_not_follow_redirects() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let response = "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:1/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            stream.write_all(response.as_bytes()).unwrap();
        });

        let rpc = JsonRpc::new(format!("http://{addr}"), Some(Duration::from_secs(2))).unwrap();
        let err = rpc.hex_u64("eth_blockNumber", json!([])).unwrap_err();
        assert!(err.to_string().contains("307"), "unexpected error: {err}");
        server.join().unwrap();
    }
}
