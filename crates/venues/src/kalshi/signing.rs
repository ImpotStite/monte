//! Kalshi API request and WebSocket handshake signing.
//!
//! Kalshi authenticates both REST requests and WebSocket handshakes with three
//! headers:
//! - `KALSHI-ACCESS-KEY`: API key ID (UUID)
//! - `KALSHI-ACCESS-TIMESTAMP`: Unix timestamp in milliseconds
//! - `KALSHI-ACCESS-SIGNATURE`: Base64 signature over
//!   `"{timestamp_ms}{METHOD}{path_without_query}"`
//!
//! Both Kalshi key types are supported and auto-detected from the parsed PEM:
//! - **Ed25519** (RFC 8032, PKCS#8 `-----BEGIN PRIVATE KEY-----`) — recommended
//! - **RSA-PSS with SHA-256** (MGF1-SHA256, digest-length salt; PKCS#1
//!   `-----BEGIN RSA PRIVATE KEY-----` or PKCS#8 `-----BEGIN PRIVATE KEY-----`)

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, RSA_PSS_SHA256, RsaKeyPair};
use std::fmt;
use zeroize::Zeroize;

pub const HEADER_ACCESS_KEY: &str = "KALSHI-ACCESS-KEY";
pub const HEADER_ACCESS_TIMESTAMP: &str = "KALSHI-ACCESS-TIMESTAMP";
pub const HEADER_ACCESS_SIGNATURE: &str = "KALSHI-ACCESS-SIGNATURE";

/// Kalshi API credentials (key ID + private key PEM).
#[derive(Clone)]
pub struct KalshiCredentials {
    pub api_key_id: String,
    pub private_key_pem: String,
}

impl fmt::Debug for KalshiCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KalshiCredentials")
            .field("api_key_id", &self.api_key_id)
            .field("private_key_pem", &"<redacted>")
            .finish()
    }
}

impl Drop for KalshiCredentials {
    fn drop(&mut self) {
        self.private_key_pem.zeroize();
    }
}

/// Detected signing algorithm for a loaded Kalshi private key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KalshiKeyAlgorithm {
    Ed25519,
    RsaPssSha256,
}

enum KeyMaterial {
    Ed25519(Ed25519KeyPair),
    Rsa(Box<RsaKeyPair>),
}

/// Pre-parsed Kalshi request signer. Construct once at startup and reuse across
/// all REST calls and WebSocket handshakes so key parsing is never paid on the
/// hot path.
pub struct KalshiSigner {
    api_key_id: String,
    key: KeyMaterial,
    rng: SystemRandom,
}

impl fmt::Debug for KalshiSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KalshiSigner")
            .field("api_key_id", &self.api_key_id)
            .field("algorithm", &self.algorithm())
            .finish()
    }
}

/// Signed Kalshi authentication headers for one HTTP or WebSocket request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KalshiAuthHeaders {
    pub access_key: String,
    pub timestamp_ms: String,
    pub signature: String,
}

impl KalshiSigner {
    /// Parse a Kalshi API key ID and PEM private key (Ed25519 PKCS#8 or RSA
    /// PKCS#1 / PKCS#8). Also tolerates literal `\n` escapes in env vars.
    pub fn from_credentials(creds: &KalshiCredentials) -> Result<Self, String> {
        let api_key_id = creds.api_key_id.trim();
        if api_key_id.is_empty() {
            return Err("Kalshi API key ID must not be empty".to_owned());
        }
        let pem = normalize_pem(&creds.private_key_pem);
        let (label, mut der) = decode_pem(&pem)?;

        let key = if label == "RSA PRIVATE KEY" {
            let rsa = RsaKeyPair::from_der(&der)
                .map_err(|e| format!("invalid Kalshi PKCS#1 RSA private key: {e}"))?;
            KeyMaterial::Rsa(Box::new(rsa))
        } else if label == "PRIVATE KEY" {
            if let Ok(ed) = Ed25519KeyPair::from_pkcs8_maybe_unchecked(&der) {
                KeyMaterial::Ed25519(ed)
            } else if let Ok(rsa) = RsaKeyPair::from_pkcs8(&der) {
                KeyMaterial::Rsa(Box::new(rsa))
            } else {
                der.zeroize();
                return Err(
                    "Kalshi PKCS#8 PRIVATE KEY is neither a valid Ed25519 key nor a valid RSA key"
                        .to_owned(),
                );
            }
        } else {
            der.zeroize();
            return Err(format!(
                "unsupported Kalshi PEM block \"BEGIN {label}\" (expected PRIVATE KEY or RSA PRIVATE KEY)"
            ));
        };
        der.zeroize();

        Ok(Self {
            api_key_id: api_key_id.to_owned(),
            key,
            rng: SystemRandom::new(),
        })
    }

    pub fn api_key_id(&self) -> &str {
        &self.api_key_id
    }

    pub fn algorithm(&self) -> KalshiKeyAlgorithm {
        match &self.key {
            KeyMaterial::Ed25519(_) => KalshiKeyAlgorithm::Ed25519,
            KeyMaterial::Rsa(_) => KalshiKeyAlgorithm::RsaPssSha256,
        }
    }

    /// Build the signed headers for `(method, path, timestamp_ms)`.
    /// Any query string (`?...`) on `path` is stripped before signing as
    /// required by Kalshi's specification.
    pub fn sign_request(
        &self,
        method: &str,
        path: &str,
        timestamp_ms: u64,
    ) -> Result<KalshiAuthHeaders, String> {
        let path_no_query = path.split('?').next().unwrap_or(path);
        let ts = timestamp_ms.to_string();
        let mut msg = String::with_capacity(ts.len() + method.len() + path_no_query.len());
        msg.push_str(&ts);
        msg.push_str(method);
        msg.push_str(path_no_query);
        let signature = self.sign_bytes(msg.as_bytes())?;
        Ok(KalshiAuthHeaders {
            access_key: self.api_key_id.clone(),
            timestamp_ms: ts,
            signature,
        })
    }

    /// Sign an arbitrary pre-sign message string and return Base64.
    pub fn sign_bytes(&self, message: &[u8]) -> Result<String, String> {
        match &self.key {
            KeyMaterial::Ed25519(kp) => {
                let sig = kp.sign(message);
                Ok(BASE64.encode(sig.as_ref()))
            }
            KeyMaterial::Rsa(kp) => {
                let mut sig = vec![0u8; kp.public().modulus_len()];
                kp.sign(&RSA_PSS_SHA256, &self.rng, message, &mut sig)
                    .map_err(|e| format!("Kalshi RSA-PSS signing failed: {e}"))?;
                Ok(BASE64.encode(&sig))
            }
        }
    }
}

fn normalize_pem(raw: &str) -> String {
    let trimmed = raw.trim();
    if !trimmed.contains('\n') && trimmed.contains("\\n") {
        trimmed.replace("\\n", "\n")
    } else {
        trimmed.to_owned()
    }
}

fn decode_pem(pem: &str) -> Result<(String, Vec<u8>), String> {
    let mut lines = pem.lines().map(str::trim).filter(|l| !l.is_empty());
    let first = lines
        .next()
        .ok_or_else(|| "Kalshi private key PEM is empty".to_owned())?;
    let label = first
        .strip_prefix("-----BEGIN ")
        .and_then(|rest| rest.strip_suffix("-----"))
        .ok_or_else(|| "Kalshi private key PEM missing -----BEGIN ...----- header".to_owned())?
        .to_owned();
    let end_marker = format!("-----END {label}-----");
    let mut b64 = String::new();
    let mut found_end = false;
    for line in lines {
        if line == end_marker {
            found_end = true;
            break;
        }
        b64.push_str(line);
    }
    if !found_end {
        return Err(format!("Kalshi private key PEM missing {end_marker}"));
    }
    let der = BASE64
        .decode(b64.as_bytes())
        .map_err(|e| format!("invalid base64 in Kalshi private key PEM: {e}"))?;
    Ok((label, der))
}

/// Build an Ed25519 PKCS#8 PEM from a 32-byte seed (useful for tests).
pub fn ed25519_pkcs8_pem_from_seed(seed: [u8; 32]) -> String {
    // RFC 8410 Ed25519 PKCS#8 v1 PrivateKeyInfo (48 bytes):
    // 30 2e 02 01 00 30 05 06 03 2b 65 70 04 22 04 20 || seed(32)
    let mut der = Vec::with_capacity(48);
    der.extend_from_slice(&[
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ]);
    der.extend_from_slice(&seed);
    format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        BASE64.encode(&der)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{ED25519, KeyPair, UnparsedPublicKey};

    #[test]
    fn ed25519_signs_and_strips_query_string() {
        // RFC 8032 test vector 1 seed
        let seed: [u8; 32] = [
            0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec,
            0x2c, 0xc4, 0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03,
            0x1c, 0xae, 0x7f, 0x60,
        ];
        let pem = ed25519_pkcs8_pem_from_seed(seed);
        let signer = KalshiSigner::from_credentials(&KalshiCredentials {
            api_key_id: "test-key-id".to_owned(),
            private_key_pem: pem,
        })
        .unwrap();
        assert_eq!(signer.algorithm(), KalshiKeyAlgorithm::Ed25519);

        let h1 = signer
            .sign_request(
                "GET",
                "/trade-api/v2/portfolio/orders?limit=5",
                1715793600123,
            )
            .unwrap();
        let h2 = signer
            .sign_request("GET", "/trade-api/v2/portfolio/orders", 1715793600123)
            .unwrap();
        assert_eq!(h1, h2);
        assert_eq!(h1.access_key, "test-key-id");
        assert_eq!(h1.timestamp_ms, "1715793600123");

        let sig_bytes = BASE64.decode(&h1.signature).unwrap();
        assert_eq!(sig_bytes.len(), 64);

        // Verify signature against public key using ring directly.
        let KeyMaterial::Ed25519(kp) = &signer.key else {
            unreachable!()
        };
        let pub_key = UnparsedPublicKey::new(&ED25519, kp.public_key().as_ref());
        pub_key
            .verify(
                b"1715793600123GET/trade-api/v2/portfolio/orders",
                &sig_bytes,
            )
            .expect("Ed25519 signature must verify");
    }

    #[test]
    fn supports_escaped_newlines_in_env_pem() {
        let pem = ed25519_pkcs8_pem_from_seed([7u8; 32]).replace('\n', "\\n");
        let signer = KalshiSigner::from_credentials(&KalshiCredentials {
            api_key_id: "k".to_owned(),
            private_key_pem: pem,
        })
        .unwrap();
        assert_eq!(signer.algorithm(), KalshiKeyAlgorithm::Ed25519);
    }

    #[test]
    fn rejects_empty_or_malformed_credentials() {
        assert!(
            KalshiSigner::from_credentials(&KalshiCredentials {
                api_key_id: "".to_owned(),
                private_key_pem: ed25519_pkcs8_pem_from_seed([1u8; 32]),
            })
            .is_err()
        );
        assert!(
            KalshiSigner::from_credentials(&KalshiCredentials {
                api_key_id: "k".to_owned(),
                private_key_pem: "not a pem".to_owned(),
            })
            .is_err()
        );
    }
}
