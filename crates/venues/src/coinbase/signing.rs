//! Coinbase Developer Platform (CDP) JWT signing for Advanced Trade REST and
//! WebSocket APIs.
//!
//! Matches Coinbase's official Python SDK (`coinbase-advanced-py`,
//! `coinbase/jwt_generator.py`):
//!
//! - Auto-detects the private key type:
//!   - **Ed25519 (`EdDSA`)**: PKCS#8 PEM (`-----BEGIN PRIVATE KEY-----`), or
//!     raw base64 (32-byte seed or 64-byte `seed || pubkey`, as downloaded from
//!     the CDP portal).
//!   - **ECDSA P-256 (`ES256`)**: SEC1 PEM (`-----BEGIN EC PRIVATE KEY-----`)
//!     or PKCS#8 PEM (`-----BEGIN PRIVATE KEY-----`).
//! - Escaped `\n` sequences in PEM strings (common in `.env` files) are
//!   normalized to newlines before parsing.
//! - REST JWTs carry `uri: "<METHOD> <host><path>"` (no query string);
//!   WebSocket JWTs omit `uri`.
//! - Every JWT carries `sub`, `iss: "cdp"`, `nbf`, `exp` (`nbf + 120`), and
//!   header `alg`, `typ: "JWT"`, `kid`, `nonce` (32 random hex chars).

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use ed25519_dalek::{Signer as _, SigningKey};
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;

/// Lifetime of each CDP JWT, in seconds (Coinbase rejects tokens longer than
/// 120 s).
pub(crate) const JWT_LIFETIME_SECS: u64 = 120;

/// OID `1.3.101.112` (Ed25519) as DER contents.
const OID_ED25519: &[u8] = &[0x2b, 0x65, 0x70];
/// OID `1.2.840.10045.2.1` (id-ecPublicKey) as DER contents.
const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
/// OID `1.2.840.10045.3.1.7` (prime256v1 / P-256) as DER contents.
const OID_PRIME256V1: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];

#[derive(Clone)]
enum KeyKind {
    Ed25519(Arc<SigningKey>),
    Es256 {
        pair: Arc<EcdsaKeyPair>,
        rng: Arc<SystemRandom>,
    },
}

/// A CDP API key pair that mints short-lived Bearer JWTs for REST and
/// WebSocket authentication.
#[derive(Clone)]
pub struct CoinbaseSigner {
    api_key_name: String,
    key: KeyKind,
}

impl std::fmt::Debug for CoinbaseSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoinbaseSigner")
            .field("api_key_name", &self.api_key_name)
            .field("alg", &self.algorithm())
            .finish()
    }
}

impl CoinbaseSigner {
    /// Parse `api_key_name` and `private_key` (Ed25519 or ECDSA P-256).
    pub fn new(api_key_name: &str, private_key: &str) -> Result<Self, String> {
        let api_key_name = api_key_name.trim();
        if api_key_name.is_empty() {
            return Err("Coinbase API key name is empty".to_owned());
        }
        let normalized = Zeroizing::new(private_key.replace("\\n", "\n"));
        let trimmed = normalized.trim();
        if trimmed.is_empty() {
            return Err("Coinbase API private key is empty".to_owned());
        }
        let key = if trimmed.starts_with("-----BEGIN") {
            load_pem_key(trimmed)?
        } else {
            load_raw_ed25519_key(trimmed)?
        };
        Ok(Self {
            api_key_name: api_key_name.to_owned(),
            key,
        })
    }

    pub fn api_key_name(&self) -> &str {
        &self.api_key_name
    }

    pub fn algorithm(&self) -> &'static str {
        match &self.key {
            KeyKind::Ed25519(_) => "EdDSA",
            KeyKind::Es256 { .. } => "ES256",
        }
    }

    /// Build a JWT for a REST request to `method` + `host` + `path` (path must
    /// not include query parameters, matching `coinbase-advanced-py`).
    pub fn build_rest_jwt(&self, method: &str, host: &str, path: &str) -> Result<String, String> {
        let path_only = path.split('?').next().unwrap_or(path);
        let uri = format!("{} {}{}", method.to_ascii_uppercase(), host, path_only);
        self.build_jwt(Some(&uri))
    }

    /// Build a JWT for authenticating a WebSocket subscription (no `uri`).
    pub fn build_ws_jwt(&self) -> Result<String, String> {
        self.build_jwt(None)
    }

    fn build_jwt(&self, uri: Option<&str>) -> Result<String, String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| format!("system clock before Unix epoch: {e}"))?
            .as_secs();
        let mut nonce_bytes = [0u8; 16];
        getrandom::fill(&mut nonce_bytes).map_err(|e| format!("cannot generate JWT nonce: {e}"))?;
        let nonce = hex::encode(nonce_bytes);
        self.build_jwt_at(uri, now, &nonce)
    }

    /// Deterministic JWT builder for tests (fixed `now_secs` and `nonce`).
    /// Serializes header and payload in the exact field order emitted by
    /// `coinbase-advanced-py` + `PyJWT` (`typ`, `alg`, `kid`, `nonce` and
    /// `sub`, `iss`, `nbf`, `exp`, optional `uri`).
    pub(crate) fn build_jwt_at(
        &self,
        uri: Option<&str>,
        now_secs: u64,
        nonce: &str,
    ) -> Result<String, String> {
        #[derive(serde::Serialize)]
        struct JwtHeader<'a> {
            typ: &'static str,
            alg: &'static str,
            kid: &'a str,
            nonce: &'a str,
        }
        #[derive(serde::Serialize)]
        struct JwtPayload<'a> {
            sub: &'a str,
            iss: &'static str,
            nbf: u64,
            exp: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            uri: Option<&'a str>,
        }

        let header = JwtHeader {
            typ: "JWT",
            alg: self.algorithm(),
            kid: &self.api_key_name,
            nonce,
        };
        let payload = JwtPayload {
            sub: &self.api_key_name,
            iss: "cdp",
            nbf: now_secs,
            exp: now_secs + JWT_LIFETIME_SECS,
            uri,
        };
        let header_json = serde_json::to_string(&header)
            .map_err(|e| format!("JWT header serialization failed: {e}"))?;
        let payload_json = serde_json::to_string(&payload)
            .map_err(|e| format!("JWT payload serialization failed: {e}"))?;
        let header_b64 = URL_SAFE_NO_PAD.encode(header_json.as_bytes());
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json.as_bytes());
        let signing_input = format!("{header_b64}.{payload_b64}");
        let sig_bytes = self.sign(signing_input.as_bytes())?;
        let sig_b64 = URL_SAFE_NO_PAD.encode(sig_bytes);
        Ok(format!("{signing_input}.{sig_b64}"))
    }

    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, String> {
        match &self.key {
            KeyKind::Ed25519(key) => Ok(key.sign(message).to_bytes().to_vec()),
            KeyKind::Es256 { pair, rng } => pair
                .sign(rng.as_ref(), message)
                .map(|sig| sig.as_ref().to_vec())
                .map_err(|_| "ES256 JWT signing failed".to_owned()),
        }
    }
}

fn load_raw_ed25519_key(input: &str) -> Result<KeyKind, String> {
    let compact: Zeroizing<String> = Zeroizing::new(input.split_whitespace().collect());
    let raw = Zeroizing::new(
        STANDARD
            .decode(compact.as_bytes())
            .map_err(|_| "Coinbase private key is neither PEM nor valid base64".to_owned())?,
    );
    if raw.len() != 32 && raw.len() != 64 {
        return Err(format!(
            "Ed25519 raw key must decode to 32 or 64 bytes, got {}",
            raw.len()
        ));
    }
    let mut seed = Zeroizing::new([0u8; 32]);
    seed.copy_from_slice(&raw[..32]);
    let signing_key = SigningKey::from_bytes(&seed);
    if raw.len() == 64 && raw[32..64] != signing_key.verifying_key().to_bytes() {
        return Err("Ed25519 64-byte key public half does not match its 32-byte seed".to_owned());
    }
    Ok(KeyKind::Ed25519(Arc::new(signing_key)))
}

fn load_pem_key(pem: &str) -> Result<KeyKind, String> {
    let (label, der) = decode_pem(pem)?;
    match label.as_str() {
        "EC PRIVATE KEY" => {
            let pkcs8 = Zeroizing::new(wrap_sec1_p256_in_pkcs8(&der)?);
            load_es256_pkcs8(&pkcs8)
        }
        "PRIVATE KEY" => {
            // Inspect the PKCS#8 AlgorithmIdentifier OID to distinguish
            // Ed25519 (1.3.101.112) from ECDSA P-256 (1.2.840.10045.2.1).
            if let Some(seed) = try_extract_ed25519_seed_from_pkcs8(&der)? {
                return Ok(KeyKind::Ed25519(Arc::new(SigningKey::from_bytes(&seed))));
            }
            load_es256_pkcs8(&der)
        }
        other => Err(format!(
            "unsupported PEM block `{other}`; expected `PRIVATE KEY` (Ed25519/ECDSA PKCS#8) \
             or `EC PRIVATE KEY` (ECDSA P-256 SEC1)"
        )),
    }
}

fn load_es256_pkcs8(pkcs8: &[u8]) -> Result<KeyKind, String> {
    let rng = Arc::new(SystemRandom::new());
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8, rng.as_ref())
        .map_err(|_| {
            "cannot load ECDSA P-256 private key (expected SEC1 or PKCS#8 P-256 key)".to_owned()
        })?;
    Ok(KeyKind::Es256 {
        pair: Arc::new(pair),
        rng,
    })
}

fn decode_pem(pem: &str) -> Result<(String, Zeroizing<Vec<u8>>), String> {
    let mut lines = pem.lines().map(str::trim).filter(|l| !l.is_empty());
    let header = lines
        .next()
        .ok_or_else(|| "PEM private key is empty".to_owned())?;
    let label = header
        .strip_prefix("-----BEGIN ")
        .and_then(|s| s.strip_suffix("-----"))
        .ok_or_else(|| "invalid PEM header".to_owned())?
        .to_owned();
    let expected_footer = format!("-----END {label}-----");
    let mut b64 = Zeroizing::new(String::new());
    let mut found_footer = false;
    for line in lines {
        if line == expected_footer {
            found_footer = true;
            break;
        }
        b64.push_str(line);
    }
    if !found_footer {
        return Err(format!("missing PEM footer `{expected_footer}`"));
    }
    let der = STANDARD
        .decode(b64.as_bytes())
        .map_err(|_| "invalid base64 in PEM private key".to_owned())?;
    Ok((label, Zeroizing::new(der)))
}

/// Wrap a SEC1 `ECPrivateKey` DER blob into a PKCS#8 `PrivateKeyInfo` for
/// `id-ecPublicKey` + `prime256v1`, which `ring::signature::EcdsaKeyPair::from_pkcs8`
/// accepts directly.
///
/// OpenSSL / Coinbase CDP Portal `EC PRIVATE KEY` PEMs include the optional
/// `[0] parameters` (curve OID) field inside `ECPrivateKey`. RFC 5915 forbids
/// `[0]` when embedded inside PKCS#8 (and `ring` rejects it), so we verify that
/// any `[0]` parameter names `prime256v1` and strip it before wrapping.
fn wrap_sec1_p256_in_pkcs8(sec1_der: &[u8]) -> Result<Vec<u8>, String> {
    let stripped = Zeroizing::new(strip_sec1_parameters(sec1_der)?);

    // version INTEGER 0
    let version = [0x02u8, 0x01, 0x00];
    // algorithm SEQUENCE { OID id-ecPublicKey, OID prime256v1 }
    let mut alg_body = Vec::new();
    push_tlv(&mut alg_body, 0x06, OID_EC_PUBLIC_KEY);
    push_tlv(&mut alg_body, 0x06, OID_PRIME256V1);
    let mut alg_seq = Vec::new();
    push_tlv(&mut alg_seq, 0x30, &alg_body);

    let mut body = Vec::new();
    body.extend_from_slice(&version);
    body.extend_from_slice(&alg_seq);
    push_tlv(&mut body, 0x04, &stripped);

    let mut out = Vec::new();
    push_tlv(&mut out, 0x30, &body);
    Ok(out)
}

fn strip_sec1_parameters(sec1_der: &[u8]) -> Result<Vec<u8>, String> {
    let (tag, mut inner, rest) = read_tlv(sec1_der)?;
    if tag != 0x30 || !rest.is_empty() {
        return Err("invalid SEC1 ECPrivateKey DER: expected top-level SEQUENCE".to_owned());
    }
    let mut rebuilt_body = Zeroizing::new(Vec::with_capacity(inner.len()));
    while !inner.is_empty() {
        let (field_tag, field_val, next) = read_tlv(inner)?;
        if field_tag == 0xa0 {
            let (oid_tag, oid, oid_rest) = read_tlv(field_val)?;
            if oid_tag != 0x06 || !oid_rest.is_empty() || oid != OID_PRIME256V1 {
                return Err(
                    "unsupported EC curve in SEC1 key; Coinbase ES256 requires prime256v1 (P-256)"
                        .to_owned(),
                );
            }
        } else {
            push_tlv(&mut rebuilt_body, field_tag, field_val);
        }
        inner = next;
    }
    let mut out = Vec::with_capacity(rebuilt_body.len() + 4);
    push_tlv(&mut out, 0x30, &rebuilt_body);
    Ok(out)
}

fn push_tlv(out: &mut Vec<u8>, tag: u8, value: &[u8]) {
    out.push(tag);
    let len = value.len();
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xff) as u8);
    }
    out.extend_from_slice(value);
}

/// If `pkcs8` is an Ed25519 PKCS#8 `PrivateKeyInfo`, return its 32-byte seed;
/// otherwise `Ok(None)` so the caller can try ECDSA P-256.
fn try_extract_ed25519_seed_from_pkcs8(
    pkcs8: &[u8],
) -> Result<Option<Zeroizing<[u8; 32]>>, String> {
    let (tag, seq, rest) = read_tlv(pkcs8)?;
    if tag != 0x30 || !rest.is_empty() {
        return Err("invalid PKCS#8 DER: expected top-level SEQUENCE".to_owned());
    }
    // version INTEGER
    let (v_tag, _, after_v) = read_tlv(seq)?;
    if v_tag != 0x02 {
        return Err("invalid PKCS#8 DER: expected version INTEGER".to_owned());
    }
    // algorithm SEQUENCE { OID, ... }
    let (alg_tag, alg_body, after_alg) = read_tlv(after_v)?;
    if alg_tag != 0x30 {
        return Err("invalid PKCS#8 DER: expected AlgorithmIdentifier SEQUENCE".to_owned());
    }
    let (oid_tag, oid, _) = read_tlv(alg_body)?;
    if oid_tag != 0x06 {
        return Err("invalid PKCS#8 DER: expected algorithm OID".to_owned());
    }
    if oid != OID_ED25519 {
        return Ok(None);
    }
    // privateKey OCTET STRING containing OCTET STRING (32-byte seed)
    let (pk_tag, pk_outer, _) = read_tlv(after_alg)?;
    if pk_tag != 0x04 {
        return Err("invalid Ed25519 PKCS#8 DER: expected privateKey OCTET STRING".to_owned());
    }
    let (inner_tag, seed_bytes, inner_rest) = read_tlv(pk_outer)?;
    if inner_tag != 0x04 || !inner_rest.is_empty() || seed_bytes.len() != 32 {
        return Err("invalid Ed25519 PKCS#8 DER: expected 32-byte seed".to_owned());
    }
    let mut seed = Zeroizing::new([0u8; 32]);
    seed.copy_from_slice(seed_bytes);
    Ok(Some(seed))
}

fn read_tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8]), String> {
    if input.len() < 2 {
        return Err("truncated ASN.1 DER".to_owned());
    }
    let tag = input[0];
    let first_len = input[1];
    let (len, offset) = if first_len < 0x80 {
        (first_len as usize, 2usize)
    } else {
        let count = (first_len & 0x7f) as usize;
        if count == 0 || count > 4 || input.len() < 2 + count {
            return Err("invalid ASN.1 DER length".to_owned());
        }
        let mut len = 0usize;
        for &b in &input[2..2 + count] {
            len = (len << 8) | (b as usize);
        }
        (len, 2 + count)
    };
    if input.len() < offset + len {
        return Err("truncated ASN.1 DER value".to_owned());
    }
    Ok((tag, &input[offset..offset + len], &input[offset + len..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signature, Verifier};
    use ring::signature::{ECDSA_P256_SHA256_FIXED, KeyPair, UnparsedPublicKey};

    #[test]
    fn ed25519_raw_32_and_64_byte_keys_produce_identical_verifiable_jwts() {
        let seed = [0x42u8; 32];
        let sk = SigningKey::from_bytes(&seed);
        let pk = sk.verifying_key();

        let raw32_b64 = STANDARD.encode(seed);
        let mut raw64 = Vec::with_capacity(64);
        raw64.extend_from_slice(&seed);
        raw64.extend_from_slice(pk.as_bytes());
        let raw64_b64 = STANDARD.encode(&raw64);

        let key_name = "organizations/org-1/apiKeys/key-1";
        let s32 = CoinbaseSigner::new(key_name, &raw32_b64).unwrap();
        let s64 = CoinbaseSigner::new(key_name, &raw64_b64).unwrap();
        assert_eq!(s32.algorithm(), "EdDSA");
        assert_eq!(s64.algorithm(), "EdDSA");

        let jwt32 = s32
            .build_jwt_at(
                Some("POST api.coinbase.com/api/v3/brokerage/orders"),
                1_700_000_000,
                "0123456789abcdef0123456789abcdef",
            )
            .unwrap();
        let jwt64 = s64
            .build_jwt_at(
                Some("POST api.coinbase.com/api/v3/brokerage/orders"),
                1_700_000_000,
                "0123456789abcdef0123456789abcdef",
            )
            .unwrap();
        assert_eq!(jwt32, jwt64);

        let parts: Vec<&str> = jwt32.split('.').collect();
        assert_eq!(parts.len(), 3);
        let header: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[0]).unwrap()).unwrap();
        assert_eq!(header["alg"], "EdDSA");
        assert_eq!(header["typ"], "JWT");
        assert_eq!(header["kid"], key_name);
        assert_eq!(header["nonce"], "0123456789abcdef0123456789abcdef");

        let payload: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(payload["sub"], key_name);
        assert_eq!(payload["iss"], "cdp");
        assert_eq!(payload["nbf"], 1_700_000_000);
        assert_eq!(payload["exp"], 1_700_000_120);
        assert_eq!(
            payload["uri"],
            "POST api.coinbase.com/api/v3/brokerage/orders"
        );

        let sig_bytes = URL_SAFE_NO_PAD.decode(parts[2]).unwrap();
        let sig = Signature::from_slice(&sig_bytes).unwrap();
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        pk.verify(signing_input.as_bytes(), &sig).unwrap();
    }

    #[test]
    fn ed25519_pkcs8_pem_matches_raw_seed_byte_for_byte() {
        let seed = [0x11u8; 32];
        // Standard RFC 8410 Ed25519 PKCS#8 DER prefix (16 bytes) + 32-byte seed.
        let mut der = vec![
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
            0x04, 0x20,
        ];
        der.extend_from_slice(&seed);
        let pem = format!(
            "-----BEGIN PRIVATE KEY-----\\n{}\\n-----END PRIVATE KEY-----",
            STANDARD.encode(&der)
        );
        let raw = STANDARD.encode(seed);

        let s_pem = CoinbaseSigner::new("k", &pem).unwrap();
        let s_raw = CoinbaseSigner::new("k", &raw).unwrap();
        assert_eq!(
            s_pem.build_jwt_at(None, 1_700_000_000, "abcd").unwrap(),
            s_raw.build_jwt_at(None, 1_700_000_000, "abcd").unwrap(),
        );
    }

    #[test]
    fn es256_pkcs8_and_sec1_pem_produce_verifiable_jwts() {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
            .unwrap();

        // Test PKCS#8 PEM directly.
        let pkcs8_pem = format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----",
            STANDARD.encode(pkcs8.as_ref())
        );
        let signer_pkcs8 = CoinbaseSigner::new("org/key", &pkcs8_pem).unwrap();
        assert_eq!(signer_pkcs8.algorithm(), "ES256");

        // Extract inner SEC1 ECPrivateKey from PKCS#8 to test SEC1 PEM loading too.
        let (_, seq, _) = read_tlv(pkcs8.as_ref()).unwrap();
        let (_, _, after_v) = read_tlv(seq).unwrap();
        let (_, _, after_alg) = read_tlv(after_v).unwrap();
        let (_, sec1_der, _) = read_tlv(after_alg).unwrap();
        let sec1_pem = format!(
            "-----BEGIN EC PRIVATE KEY-----\\n{}\\n-----END EC PRIVATE KEY-----",
            STANDARD.encode(sec1_der)
        );
        let signer_sec1 = CoinbaseSigner::new("org/key", &sec1_pem).unwrap();
        assert_eq!(signer_sec1.algorithm(), "ES256");

        // Also test OpenSSL / CDP Portal SEC1 format that includes [0] parameters (prime256v1 OID).
        let (_, sec1_inner, _) = read_tlv(sec1_der).unwrap();
        let (v_tag, v_val, after_sec1_v) = read_tlv(sec1_inner).unwrap();
        let (pk_tag, pk_val, rest_sec1) = read_tlv(after_sec1_v).unwrap();
        let mut oid_tlv = Vec::new();
        push_tlv(&mut oid_tlv, 0x06, OID_PRIME256V1);
        let mut openssl_sec1_body = Vec::new();
        push_tlv(&mut openssl_sec1_body, v_tag, v_val);
        push_tlv(&mut openssl_sec1_body, pk_tag, pk_val);
        push_tlv(&mut openssl_sec1_body, 0xa0, &oid_tlv);
        openssl_sec1_body.extend_from_slice(rest_sec1);
        let mut openssl_sec1_der = Vec::new();
        push_tlv(&mut openssl_sec1_der, 0x30, &openssl_sec1_body);
        let openssl_sec1_pem = format!(
            "-----BEGIN EC PRIVATE KEY-----\n{}\n-----END EC PRIVATE KEY-----",
            STANDARD.encode(&openssl_sec1_der)
        );
        let signer_openssl_sec1 = CoinbaseSigner::new("org/key", &openssl_sec1_pem).unwrap();
        assert_eq!(signer_openssl_sec1.algorithm(), "ES256");

        let pubkey = UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, pair.public_key().as_ref());
        for signer in [&signer_pkcs8, &signer_sec1, &signer_openssl_sec1] {
            let jwt = signer
                .build_rest_jwt(
                    "GET",
                    "api.coinbase.com",
                    "/api/v3/brokerage/accounts?limit=250",
                )
                .unwrap();
            let parts: Vec<&str> = jwt.split('.').collect();
            assert_eq!(parts.len(), 3);
            let payload: serde_json::Value =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
            // Query string is stripped from the URI claim.
            assert_eq!(
                payload["uri"],
                "GET api.coinbase.com/api/v3/brokerage/accounts"
            );
            let sig = URL_SAFE_NO_PAD.decode(parts[2]).unwrap();
            assert_eq!(sig.len(), 64);
            let signing_input = format!("{}.{}", parts[0], parts[1]);
            pubkey.verify(signing_input.as_bytes(), &sig).unwrap();
        }
    }

    #[test]
    fn ws_jwt_omits_uri_claim() {
        let signer = CoinbaseSigner::new("org/key", &STANDARD.encode([0x77u8; 32])).unwrap();
        let jwt = signer.build_ws_jwt().unwrap();
        let parts: Vec<&str> = jwt.split('.').collect();
        let payload: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        assert!(payload.get("uri").is_none());
        assert_eq!(payload["iss"], "cdp");
    }

    #[test]
    fn ed25519_jwt_matches_coinbase_advanced_py_byte_for_byte() {
        // Golden vectors generated independently with Python `cryptography`
        // matching `coinbase-advanced-py/coinbase/jwt_generator.py` + PyJWT
        // compact serialization for seed `[0x11; 32]`, `now = 1700000000`,
        // `nonce = "0123456789abcdef0123456789abcdef"`.
        let key_name = "organizations/test-org/apiKeys/test-key";
        let signer = CoinbaseSigner::new(key_name, &STANDARD.encode([0x11u8; 32])).unwrap();
        let nonce = "0123456789abcdef0123456789abcdef";

        let rest_jwt = signer
            .build_jwt_at(
                Some("POST api.coinbase.com/api/v3/brokerage/orders"),
                1_700_000_000,
                nonce,
            )
            .unwrap();
        assert_eq!(
            rest_jwt,
            "eyJ0eXAiOiJKV1QiLCJhbGciOiJFZERTQSIsImtpZCI6Im9yZ2FuaXphdGlvbnMvdGVzdC1vcmcvYXBpS2V5cy90ZXN0LWtleSIsIm5vbmNlIjoiMDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWYifQ\
             .eyJzdWIiOiJvcmdhbml6YXRpb25zL3Rlc3Qtb3JnL2FwaUtleXMvdGVzdC1rZXkiLCJpc3MiOiJjZHAiLCJuYmYiOjE3MDAwMDAwMDAsImV4cCI6MTcwMDAwMDEyMCwidXJpIjoiUE9TVCBhcGkuY29pbmJhc2UuY29tL2FwaS92My9icm9rZXJhZ2Uvb3JkZXJzIn0\
             .RauS0l6fOroBMs6FegrJC-CG0jeU7UlDc2DHivytjUqBk_kKEffn5DWdyOwDoCle9ZBAacZyTwdNwDSJBNL7Dg"
        );

        let ws_jwt = signer.build_jwt_at(None, 1_700_000_000, nonce).unwrap();
        assert_eq!(
            ws_jwt,
            "eyJ0eXAiOiJKV1QiLCJhbGciOiJFZERTQSIsImtpZCI6Im9yZ2FuaXphdGlvbnMvdGVzdC1vcmcvYXBpS2V5cy90ZXN0LWtleSIsIm5vbmNlIjoiMDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWYifQ\
             .eyJzdWIiOiJvcmdhbml6YXRpb25zL3Rlc3Qtb3JnL2FwaUtleXMvdGVzdC1rZXkiLCJpc3MiOiJjZHAiLCJuYmYiOjE3MDAwMDAwMDAsImV4cCI6MTcwMDAwMDEyMH0\
             .qJOcAnDXHCp5XxgAjm4suizZDXmIyj9L1SZ5mt7bKKjJ-8nV7yerV4gns4J51uxP9d47U8lX46m8lxlAURR1Dg"
        );
    }

    #[test]
    fn invalid_keys_are_refused() {
        assert!(CoinbaseSigner::new("", &STANDARD.encode([1u8; 32])).is_err());
        assert!(CoinbaseSigner::new("k", "").is_err());
        assert!(CoinbaseSigner::new("k", "not-base64!!!").is_err());
        assert!(CoinbaseSigner::new("k", &STANDARD.encode([1u8; 16])).is_err());
        // 64-byte Ed25519 key with corrupted public half is rejected.
        let mut bad64 = [1u8; 64];
        bad64[32..].fill(0xff);
        assert!(CoinbaseSigner::new("k", &STANDARD.encode(bad64)).is_err());
    }
}
