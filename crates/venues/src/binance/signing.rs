//! Request signing for Binance Spot and USD-M Futures (REST and WebSocket API).
//!
//! Supports both HMAC-SHA256 (standard Binance API secret, hex-encoded) and
//! Ed25519 (PKCS#8 PEM private key or 64-hex-char seed, base64-encoded).
//!
//! For WebSocket API requests, Binance requires every parameter except
//! `signature` to be sorted alphabetically by key and formatted as
//! `key=value&...` before signing.

use crate::signing::hmac;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use ed25519_dalek::{Signer as _, SigningKey};
use serde_json::Value;
use sha2::Sha256;
use std::collections::BTreeMap;
use zeroize::Zeroize;

/// Signs Binance REST query strings and WebSocket API parameter maps.
pub(crate) struct BinanceSigner {
    api_key: String,
    key: SigningMaterial,
}

enum SigningMaterial {
    Hmac(Vec<u8>),
    Ed25519(SigningKey),
}

impl Drop for SigningMaterial {
    fn drop(&mut self) {
        if let Self::Hmac(secret) = self {
            secret.zeroize();
        }
    }
}

impl BinanceSigner {
    /// Build a signer from `api_key` and `api_secret`.
    ///
    /// If `api_secret` starts with `-----BEGIN PRIVATE KEY-----` it is parsed
    /// as a PKCS#8 Ed25519 private key; otherwise it is used as an HMAC-SHA256
    /// secret.
    pub(crate) fn new(api_key: String, api_secret: String) -> Result<Self, String> {
        let api_key = api_key.trim().to_owned();
        if api_key.is_empty() {
            return Err("Binance API key is empty".to_owned());
        }
        let secret_trimmed = api_secret.trim();
        if secret_trimmed.is_empty() {
            return Err("Binance API secret is empty".to_owned());
        }
        let key = if secret_trimmed.starts_with("-----BEGIN") {
            SigningMaterial::Ed25519(parse_ed25519_pem(secret_trimmed)?)
        } else {
            SigningMaterial::Hmac(secret_trimmed.as_bytes().to_vec())
        };
        Ok(Self { api_key, key })
    }

    pub(crate) fn api_key(&self) -> &str {
        &self.api_key
    }

    /// Sign `payload` (the UTF-8 query string without `signature`).
    pub(crate) fn sign_payload(&self, payload: &str) -> String {
        match &self.key {
            SigningMaterial::Hmac(secret) => {
                hex::encode(hmac::<Sha256>(secret, payload.as_bytes()))
            }
            SigningMaterial::Ed25519(signing_key) => {
                let sig = signing_key.sign(payload.as_bytes());
                BASE64.encode(sig.to_bytes())
            }
        }
    }

    /// Build a signed REST query string from `params` plus `timestamp`.
    pub(crate) fn signed_query(&self, params: &[(&str, String)], timestamp_ms: u64) -> String {
        let mut parts: Vec<String> = params.iter().map(|(k, v)| format!("{k}={v}")).collect();
        parts.push(format!("timestamp={timestamp_ms}"));
        let payload = parts.join("&");
        let signature = percent_encode_signature(&self.sign_payload(&payload));
        format!("{payload}&signature={signature}")
    }

    /// Insert `apiKey`, `timestamp`, and `signature` into `params` for a
    /// Binance WebSocket API request. `BTreeMap` guarantees alphabetical key
    /// ordering as required by Binance's WS API signature specification.
    pub(crate) fn sign_ws_params(&self, params: &mut BTreeMap<String, Value>, timestamp_ms: u64) {
        params.insert("apiKey".to_owned(), Value::String(self.api_key.clone()));
        params.insert("timestamp".to_owned(), Value::from(timestamp_ms));
        params.remove("signature");
        let payload = params
            .iter()
            .map(|(k, v)| format!("{k}={}", ws_param_str(v)))
            .collect::<Vec<_>>()
            .join("&");
        let signature = self.sign_payload(&payload);
        params.insert("signature".to_owned(), Value::String(signature));
    }
}

fn ws_param_str(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        other => other.to_string(),
    }
}

/// Percent-encode `+`, `/`, and `=` in base64 Ed25519 signatures for REST URL
/// query strings (a no-op for hex HMAC-SHA256 signatures).
fn percent_encode_signature(sig: &str) -> String {
    let mut out = String::with_capacity(sig.len() + 12);
    for ch in sig.chars() {
        match ch {
            '+' => out.push_str("%2B"),
            '/' => out.push_str("%2F"),
            '=' => out.push_str("%3D"),
            other => out.push(other),
        }
    }
    out
}

/// Parse a PKCS#8 PEM Ed25519 private key (`-----BEGIN PRIVATE KEY-----`).
///
/// The standard RFC 8410 DER encoding for an Ed25519 PKCS#8 PrivateKeyInfo is
/// 48 bytes ending with `0x04 0x20 <32-byte seed>` (prefix:
/// `30 2e 02 01 00 30 05 06 03 2b 65 70 04 22 04 20`).
fn parse_ed25519_pem(pem: &str) -> Result<SigningKey, String> {
    const PKCS8_ED25519_PREFIX: &[u8] = &[
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    let b64: String = pem
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with("-----") && !line.is_empty())
        .collect();
    let der = BASE64
        .decode(b64.as_bytes())
        .map_err(|e| format!("invalid Ed25519 PEM base64: {e}"))?;
    let seed = if der.len() == 48 && der.starts_with(PKCS8_ED25519_PREFIX) {
        &der[16..48]
    } else if der.len() == 32 {
        &der[..]
    } else {
        return Err(format!(
            "unsupported Ed25519 PEM DER length {} (expected 48-byte PKCS#8)",
            der.len()
        ));
    };
    let seed: [u8; 32] = seed
        .try_into()
        .map_err(|_| "Ed25519 seed must be 32 bytes".to_owned())?;
    Ok(SigningKey::from_bytes(&seed))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Official Binance Spot REST API HMAC-SHA256 example from Binance docs:
    /// `symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559`
    #[test]
    fn hmac_matches_binance_official_spot_vector() {
        let secret = "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j";
        let payload = "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559";
        let signer = BinanceSigner::new("test_key".into(), secret.into()).unwrap();
        assert_eq!(
            signer.sign_payload(payload),
            "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    /// Official Binance Spot WebSocket API HMAC-SHA256 example (alphabetical
    /// parameter sorting):
    /// `apiKey=...&price=52000.00&quantity=0.01000000&recvWindow=100&side=SELL&symbol=BTCUSDT&timeInForce=GTC&timestamp=1645423376532&type=LIMIT`
    #[test]
    fn ws_params_sort_alphabetically_before_signing() {
        let signer = BinanceSigner::new("YOUR_API_KEY".into(), "YOUR_SECRET".into()).unwrap();
        let mut params = BTreeMap::new();
        params.insert("symbol".into(), Value::String("BTCUSDT".into()));
        params.insert("side".into(), Value::String("SELL".into()));
        params.insert("type".into(), Value::String("LIMIT".into()));
        params.insert("timeInForce".into(), Value::String("GTC".into()));
        params.insert("quantity".into(), Value::String("0.01".into()));
        params.insert("price".into(), Value::String("52000.00".into()));
        signer.sign_ws_params(&mut params, 1645423376532);

        let expected_payload = "apiKey=YOUR_API_KEY&price=52000.00&quantity=0.01&side=SELL&symbol=BTCUSDT&timeInForce=GTC&timestamp=1645423376532&type=LIMIT";
        assert_eq!(
            params.get("signature").and_then(Value::as_str),
            Some(signer.sign_payload(expected_payload).as_str())
        );
    }

    #[test]
    fn ed25519_pem_signs_and_verifies() {
        use ed25519_dalek::Verifier as _;
        let seed = [7u8; 32];
        let mut der = vec![
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
            0x04, 0x20,
        ];
        der.extend_from_slice(&seed);
        let pem = format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
            BASE64.encode(&der)
        );
        let signer = BinanceSigner::new("ed_key".into(), pem).unwrap();
        let payload = "apiKey=ed_key&timestamp=1700000000000";
        let sig_b64 = signer.sign_payload(payload);
        let sig_bytes: [u8; 64] = BASE64.decode(&sig_b64).unwrap().try_into().unwrap();
        let sig = ed25519_dalek::Signature::from_bytes(&sig_bytes);
        let vk = SigningKey::from_bytes(&seed).verifying_key();
        vk.verify(payload.as_bytes(), &sig).unwrap();
    }

    #[test]
    fn ed25519_rest_signed_query_percent_encodes_signature() {
        use ed25519_dalek::Verifier as _;
        let seed = [7u8; 32];
        let mut der = vec![
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
            0x04, 0x20,
        ];
        der.extend_from_slice(&seed);
        let pem = format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
            BASE64.encode(&der)
        );
        let signer = BinanceSigner::new("ed_key".into(), pem).unwrap();
        // Find a timestamp whose raw base64 signature contains both '+' and '/'.
        let ts = (1_700_000_000_000u64..1_700_000_001_000)
            .find(|&t| {
                let raw = signer.sign_payload(&format!("symbol=BTCUSDT&timestamp={t}"));
                raw.contains('+') && raw.contains('/') && raw.contains('=')
            })
            .expect("expected a signature containing '+', '/', and '='");
        let query = signer.signed_query(&[("symbol", "BTCUSDT".into())], ts);
        let (payload, encoded_sig) = query
            .split_once("&signature=")
            .expect("query has signature");
        assert!(!encoded_sig.contains('+'), "raw '+' in {encoded_sig}");
        assert!(!encoded_sig.contains('/'), "raw '/' in {encoded_sig}");
        assert!(!encoded_sig.contains('='), "raw '=' in {encoded_sig}");
        assert!(encoded_sig.contains("%2B"));
        assert!(encoded_sig.contains("%2F"));
        assert!(encoded_sig.contains("%3D"));
        let decoded = encoded_sig
            .replace("%2B", "+")
            .replace("%2F", "/")
            .replace("%3D", "=");
        let sig_bytes: [u8; 64] = BASE64.decode(&decoded).unwrap().try_into().unwrap();
        let sig = ed25519_dalek::Signature::from_bytes(&sig_bytes);
        SigningKey::from_bytes(&seed)
            .verifying_key()
            .verify(payload.as_bytes(), &sig)
            .unwrap();
    }
}
