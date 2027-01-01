//! Bybit V5 HMAC-SHA256 signing for REST requests and WebSocket auth.
//!
//! Bybit V5 signs:
//! - REST GET: `HMAC_SHA256(secret, "{timestamp}{api_key}{recv_window}{query_string}")`
//! - REST POST: `HMAC_SHA256(secret, "{timestamp}{api_key}{recv_window}{json_body}")`
//! - WS auth: `HMAC_SHA256(secret, "GET/realtime{expires_ms}")`
//!
//! Signatures are lowercase hex strings.

use zeroize::Zeroizing;

pub const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;

/// Signs Bybit V5 REST and WebSocket requests with an API key and HMAC secret.
#[derive(Clone)]
pub struct BybitSigner {
    api_key: String,
    api_secret: Zeroizing<String>,
}

impl BybitSigner {
    pub fn new(api_key: &str, api_secret: &str) -> Result<Self, String> {
        let api_key = api_key.trim();
        let api_secret = api_secret.trim();
        if api_key.is_empty() {
            return Err("Bybit API key is empty".to_owned());
        }
        if api_secret.is_empty() {
            return Err("Bybit API secret is empty".to_owned());
        }
        Ok(Self {
            api_key: api_key.to_owned(),
            api_secret: Zeroizing::new(api_secret.to_owned()),
        })
    }

    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    /// Lowercase hex HMAC-SHA256 for a REST GET or POST request.
    /// `payload` is the raw query string (for GET, without leading `?`) or
    /// the exact JSON body (for POST).
    pub fn sign_rest(&self, timestamp_ms: u64, recv_window_ms: u64, payload: &str) -> String {
        let prehash = format!("{timestamp_ms}{}{recv_window_ms}{payload}", self.api_key);
        hmac_sha256_hex(self.api_secret.as_bytes(), prehash.as_bytes())
    }

    /// Lowercase hex HMAC-SHA256 for a Private or Trade WebSocket `auth` frame.
    pub fn sign_ws_auth(&self, expires_ms: u64) -> String {
        let prehash = format!("GET/realtime{expires_ms}");
        hmac_sha256_hex(self.api_secret.as_bytes(), prehash.as_bytes())
    }

    /// Standard Bybit V5 signed REST headers (`X-BAPI-*`) for `payload`
    /// (query string for GET, JSON body for POST).
    pub(crate) fn rest_headers(
        &self,
        timestamp_ms: u64,
        payload: &str,
    ) -> [(&'static str, String); 5] {
        let sign = self.sign_rest(timestamp_ms, DEFAULT_RECV_WINDOW_MS, payload);
        [
            ("X-BAPI-API-KEY", self.api_key.clone()),
            ("X-BAPI-TIMESTAMP", timestamp_ms.to_string()),
            ("X-BAPI-RECV-WINDOW", DEFAULT_RECV_WINDOW_MS.to_string()),
            ("X-BAPI-SIGN", sign),
            ("X-BAPI-SIGN-TYPE", "2".to_owned()),
        ]
    }
}

pub(crate) fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Standard RFC 2104 HMAC-SHA256, returned as 64 lowercase hex characters.
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    hex::encode(crate::signing::hmac::<sha2::Sha256>(key, message))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Cross-checked against Bybit's V5 signing specification (and Python's
    /// stdlib `hmac.new(..., hashlib.sha256).hexdigest()`):
    /// GET/POST prehash = `{timestamp}{apiKey}{recvWindow}{payload}`,
    /// WS auth prehash = `GET/realtime{expires}`.
    #[test]
    fn signs_bybit_v5_rest_and_ws_requests() {
        let signer = BybitSigner::new("test-api-key", "test-api-secret").unwrap();
        // REST GET
        assert_eq!(
            signer.sign_rest(1_700_000_000_000, 5_000, "category=linear&symbol=BTCUSDT"),
            "2b69668604e4e19042d022526f74aea20915dbfab1c968f4446ce7bf86e86dca"
        );
        // REST POST
        let body = r#"{"category":"spot","symbol":"BTCUSDT","side":"Buy"}"#;
        assert_eq!(
            signer.sign_rest(1_700_000_000_000, 5_000, body),
            "3dca23b218f427c0f2451af28f3d8962e6baaf443cb53779b33c08574a002035"
        );
        // WS auth
        assert_eq!(
            signer.sign_ws_auth(1_700_000_010_000),
            "97b2bdec283bc7e02fd824a08fc4af015efcd38261cf0b0d5ba7c6c175c95786"
        );
    }

    #[test]
    fn rejects_empty_credentials() {
        assert!(BybitSigner::new("", "secret").is_err());
        assert!(BybitSigner::new("key", "  ").is_err());
    }
}
