//! Polymarket CLOB V2/V3 EIP-712 order signing, L1 ClobAuth signing, and L2
//! HMAC-SHA256 request authentication.
//!
//! Reference implementation: `Polymarket/rs-clob-client-v2` and
//! `Polymarket/py-clob-client-v2`.
//!
//! - **EIP-712 Order V2/V3**: domain name `"Polymarket CTF Exchange"`, version
//!   `"2"` for CTF Exchange V2 (`0xE111180000d2663C0091e4f400237545B87B996B`)
//!   and NegRisk CTF Exchange V2 (`0xe2222d279d744050d28e00520010520000310F59`),
//!   or `"3"` for ExchangeV3 (`0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`).
//!   `expiration` is carried in the JSON body and is NOT part of the signed
//!   struct.
//! - **Signature types**: `Eoa = 0`, `Proxy = 1`, `GnosisSafe = 2`, and
//!   `Poly1271 = 3` (Deposit Wallet ERC-7739 / Solady wrapped signature).
//! - **L2 HMAC-SHA256**: signs `{timestamp}{METHOD}{path}{body}` with the
//!   URL-safe base64-decoded API secret and encodes the MAC as URL-safe base64.

use crate::evm::abi::{Word, address_word, keccak_signature, uint_word};
use crate::evm::eip712::{
    Eip712Domain, struct_hash, struct_hash_with_type_hash, typed_data_digest,
};
use crate::evm::signer::EvmLocalSigner;
use crate::signing::hmac;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE;
use num_bigint::BigUint;
use serde::Serialize;
use sha2::Sha256;
use sha3::{Digest, Keccak256};
use std::str::FromStr;
use zeroize::Zeroizing;

/// Polygon mainnet chain ID.
pub const POLYGON_CHAIN_ID: u64 = 137;
/// Polygon Amoy testnet chain ID.
pub const AMOY_CHAIN_ID: u64 = 80002;

/// Polymarket CTF Exchange V2 contract address (Polygon & Amoy).
pub const CTF_EXCHANGE_V2: [u8; 20] = [
    0xE1, 0x11, 0x18, 0x00, 0x00, 0xd2, 0x66, 0x3C, 0x00, 0x91, 0xe4, 0xf4, 0x00, 0x23, 0x75, 0x45,
    0xB8, 0x7B, 0x99, 0x6B,
];

/// Polymarket NegRisk CTF Exchange V2 contract address (Polygon & Amoy).
pub const NEG_RISK_EXCHANGE_V2: [u8; 20] = [
    0xe2, 0x22, 0x2d, 0x27, 0x9d, 0x74, 0x40, 0x50, 0xd2, 0x8e, 0x00, 0x52, 0x00, 0x10, 0x52, 0x00,
    0x00, 0x31, 0x0F, 0x59,
];

/// Polymarket Protocol V2 ExchangeV3 contract address (Polygon & Amoy).
pub const EXCHANGE_V3: [u8; 20] = [
    0xe3, 0x33, 0x37, 0x00, 0xca, 0x9d, 0x93, 0x00, 0x3F, 0x00, 0xf0, 0xF7, 0x1f, 0x85, 0x15, 0x00,
    0x5F, 0x6c, 0x00, 0xaa,
];

const ORDER_DOMAIN_NAME: &str = "Polymarket CTF Exchange";
const ORDER_DOMAIN_VERSION_V2: &str = "2";
const ORDER_DOMAIN_VERSION_V3: &str = "3";

const ORDER_V2_TYPE: &str = concat!(
    "Order(uint256 salt,address maker,address signer,uint256 tokenId,",
    "uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,",
    "uint256 timestamp,bytes32 metadata,bytes32 builder)"
);

const DEPOSIT_WALLET_NAME: &str = "DepositWallet";
const DEPOSIT_WALLET_VERSION: &str = "1";
const SOLADY_TYPE_STRING: &str = concat!(
    "TypedDataSign(Order contents,string name,string version,uint256 chainId,",
    "address verifyingContract,bytes32 salt)",
    "Order(uint256 salt,address maker,address signer,uint256 tokenId,",
    "uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,",
    "uint256 timestamp,bytes32 metadata,bytes32 builder)"
);

const CLOB_AUTH_DOMAIN_TYPE: &str = "EIP712Domain(string name,string version,uint256 chainId)";
const CLOB_AUTH_DOMAIN_NAME: &str = "ClobAuthDomain";
const CLOB_AUTH_DOMAIN_VERSION: &str = "1";
const CLOB_AUTH_TYPE: &str =
    "ClobAuth(address address,string timestamp,uint256 nonce,string message)";
const CLOB_AUTH_MESSAGE: &str = "This message attests that I control the given wallet";

/// Wallet signature type for Polymarket CLOB orders.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum PolymarketSignatureType {
    /// Direct EOA trading (`funder == signer`).
    #[default]
    Eoa = 0,
    /// Legacy Polymarket proxy wallet (`funder` required).
    Proxy = 1,
    /// Legacy Gnosis Safe wallet (`funder` required).
    GnosisSafe = 2,
    /// ERC-1271 / ERC-7739 Deposit Wallet (`funder` required; V2/V3 orders only).
    Poly1271 = 3,
}

impl PolymarketSignatureType {
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Polymarket L2 API credentials (key UUID, URL-safe base64 secret, passphrase).
#[derive(Clone)]
pub struct PolymarketApiCredentials {
    pub api_key: String,
    api_secret: Zeroizing<String>,
    passphrase: Zeroizing<String>,
}

impl PolymarketApiCredentials {
    pub fn new(api_key: String, api_secret: String, passphrase: String) -> Result<Self, String> {
        let api_key = api_key.trim().to_owned();
        let api_secret = api_secret.trim().to_owned();
        let passphrase = passphrase.trim().to_owned();
        if api_key.is_empty() {
            return Err("Polymarket API key is empty".to_owned());
        }
        if api_secret.is_empty() {
            return Err("Polymarket API secret is empty".to_owned());
        }
        if passphrase.is_empty() {
            return Err("Polymarket API passphrase is empty".to_owned());
        }
        // Validate base64 secret up front so signing cannot fail mid-session.
        decode_api_secret(&api_secret)?;
        Ok(Self {
            api_key,
            api_secret: Zeroizing::new(api_secret),
            passphrase: Zeroizing::new(passphrase),
        })
    }

    pub fn secret(&self) -> &str {
        &self.api_secret
    }

    pub fn passphrase(&self) -> &str {
        &self.passphrase
    }
}

impl std::fmt::Debug for PolymarketApiCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PolymarketApiCredentials")
            .field("api_key", &self.api_key)
            .field("api_secret", &"[REDACTED]")
            .field("passphrase", &"[REDACTED]")
            .finish()
    }
}

/// Decodes a Polymarket API secret (URL-safe base64, with or without padding,
/// accepting standard base64 `+`/`/` variants as well).
fn decode_api_secret(secret: &str) -> Result<Zeroizing<Vec<u8>>, String> {
    let normalized = secret.trim().replace('+', "-").replace('/', "_");
    URL_SAFE
        .decode(normalized.as_bytes())
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(normalized.as_bytes()))
        .map(Zeroizing::new)
        .map_err(|e| format!("invalid Polymarket API secret (base64): {e}"))
}

/// Polymarket L2 HMAC-SHA256 signature for `POLY_SIGNATURE`.
pub fn l2_hmac_signature(
    api_secret: &str,
    timestamp_secs: i64,
    method: &str,
    path: &str,
    body: &str,
) -> Result<String, String> {
    let key = decode_api_secret(api_secret)?;
    let normalized_body = body.replace('\'', "\"");
    let message = format!("{timestamp_secs}{method}{path}{normalized_body}");
    let mac = hmac::<Sha256>(&key, message.as_bytes());
    Ok(URL_SAFE.encode(mac))
}

/// L2 authentication headers for authenticated Polymarket CLOB REST calls.
pub fn l2_headers(
    signer_address: &[u8; 20],
    creds: &PolymarketApiCredentials,
    timestamp_secs: i64,
    method: &str,
    path: &str,
    body: &str,
) -> Result<[(&'static str, String); 5], String> {
    let signature = l2_hmac_signature(creds.secret(), timestamp_secs, method, path, body)?;
    Ok([
        ("POLY_ADDRESS", checksum_address(signer_address)),
        ("POLY_SIGNATURE", signature),
        ("POLY_TIMESTAMP", timestamp_secs.to_string()),
        ("POLY_API_KEY", creds.api_key.clone()),
        ("POLY_PASSPHRASE", creds.passphrase().to_owned()),
    ])
}

/// EIP-55 mixed-case checksummed `0x`-prefixed Ethereum address.
pub fn checksum_address(address: &[u8; 20]) -> String {
    let lower = hex::encode(address);
    let hash = hex::encode(Keccak256::digest(lower.as_bytes()));
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (ch, h) in lower.chars().zip(hash.chars()) {
        if ch.is_ascii_alphabetic() && h >= '8' {
            out.push(ch.to_ascii_uppercase());
        } else {
            out.push(ch);
        }
    }
    out
}

/// Parse a `0x`-prefixed 20-byte hex address.
pub fn parse_address(raw: &str) -> Result<[u8; 20], String> {
    let trimmed = raw.trim();
    let hex_str = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .ok_or_else(|| format!("address {raw:?} must start with 0x"))?;
    let bytes = hex::decode(hex_str).map_err(|e| format!("invalid hex address {raw:?}: {e}"))?;
    bytes
        .try_into()
        .map_err(|_| format!("address {raw:?} must be 20 bytes"))
}

/// Parse a `0x`-prefixed 32-byte (`bytes32`) Polymarket builder attribution code.
pub fn parse_builder_code(raw: &str) -> Result<Word, String> {
    let trimmed = raw.trim();
    let hex_str = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .ok_or_else(|| format!("builder_code {raw:?} must start with 0x"))?;
    let bytes =
        hex::decode(hex_str).map_err(|e| format!("invalid hex builder_code {raw:?}: {e}"))?;
    bytes
        .try_into()
        .map_err(|_| format!("builder_code {raw:?} must be 32 bytes"))
}

/// Parse a decimal `uint256` string (such as a Polymarket `token_id`) into a
/// big-endian 32-byte ABI word.
pub fn decimal_u256_to_word(raw: &str) -> Result<Word, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid uint256 decimal {raw:?}"));
    }
    let value =
        BigUint::from_str(trimmed).map_err(|e| format!("invalid uint256 decimal {raw:?}: {e}"))?;
    let bytes = value.to_bytes_be();
    if bytes.len() > 32 {
        return Err(format!("uint256 overflow for {raw:?}"));
    }
    let mut word = [0u8; 32];
    word[32 - bytes.len()..].copy_from_slice(&bytes);
    Ok(word)
}

/// Side encoded in Polymarket EIP-712 orders (`0 = BUY`, `1 = SELL`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OrderSide {
    Buy = 0,
    Sell = 1,
}

impl OrderSide {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}

/// Unsigned Polymarket CLOB V2/V3 order fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsignedOrderV2 {
    pub salt: u64,
    pub maker: [u8; 20],
    pub signer: [u8; 20],
    pub token_id: String,
    pub maker_amount: u128,
    pub taker_amount: u128,
    pub side: OrderSide,
    pub signature_type: PolymarketSignatureType,
    pub timestamp_ms: u64,
    pub metadata: Word,
    pub builder: Word,
    /// Out-of-struct expiration (seconds; `0` for GTC/FAK/FOK).
    pub expiration: u64,
}

/// Wire body for the inner `order` object of `POST /order` (CLOB V2/V3).
#[derive(Clone, Debug, Serialize)]
pub struct SignedOrderWire {
    pub salt: u64,
    pub maker: String,
    pub signer: String,
    #[serde(rename = "tokenId")]
    pub token_id: String,
    #[serde(rename = "makerAmount")]
    pub maker_amount: String,
    #[serde(rename = "takerAmount")]
    pub taker_amount: String,
    pub side: &'static str,
    pub expiration: String,
    #[serde(rename = "signatureType")]
    pub signature_type: u8,
    pub timestamp: String,
    pub metadata: String,
    pub builder: String,
    pub signature: String,
}

/// Complete `POST /order` request body.
#[derive(Clone, Debug, Serialize)]
pub struct PostOrderBody {
    pub order: SignedOrderWire,
    #[serde(rename = "orderType")]
    pub order_type: &'static str,
    pub owner: String,
    #[serde(rename = "postOnly", skip_serializing_if = "Option::is_none")]
    pub post_only: Option<bool>,
    #[serde(rename = "deferExec", skip_serializing_if = "Option::is_none")]
    pub defer_exec: Option<bool>,
}

/// Polymarket CLOB signer: holds the strategy's secp256k1 key, funder address,
/// signature type, chain ID, and precomputed EIP-712 type hash.
#[derive(Clone)]
pub struct PolymarketSigner {
    key: EvmLocalSigner,
    funder: [u8; 20],
    signature_type: PolymarketSignatureType,
    chain_id: u64,
    order_v2_type_hash: Word,
}

impl PolymarketSigner {
    pub fn new(
        private_key_hex: &str,
        funder: Option<&str>,
        signature_type: PolymarketSignatureType,
        chain_id: u64,
    ) -> Result<Self, String> {
        let key = EvmLocalSigner::from_private_key_hex(private_key_hex)
            .map_err(|e| format!("invalid Polymarket private key: {e}"))?;
        let key_addr = key.address();
        let funder = funder.map(str::trim).filter(|s| !s.is_empty());
        let funder_addr = match (funder, signature_type) {
            (None, PolymarketSignatureType::Eoa) => key_addr,
            (Some(raw), PolymarketSignatureType::Eoa) => {
                let parsed = parse_address(raw)?;
                if parsed != key_addr {
                    return Err(format!(
                        "funder_address {} differs from EOA signer {} (set signature_type to proxy, gnosis_safe, or poly1271 for smart wallets)",
                        checksum_address(&parsed),
                        checksum_address(&key_addr),
                    ));
                }
                parsed
            }
            (Some(raw), _) => {
                let parsed = parse_address(raw)?;
                if parsed == key_addr {
                    return Err(format!(
                        "smart-wallet signature_type {signature_type:?} requires funder_address distinct from signer {}",
                        checksum_address(&key_addr),
                    ));
                }
                parsed
            }
            (None, _) => {
                return Err(format!(
                    "funder_address is required for signature_type {signature_type:?}"
                ));
            }
        };
        Ok(Self {
            key,
            funder: funder_addr,
            signature_type,
            chain_id,
            order_v2_type_hash: keccak_signature(ORDER_V2_TYPE),
        })
    }

    /// The EOA signing key's 20-byte address (used for `POLY_ADDRESS` L2 header).
    pub fn signer_address(&self) -> [u8; 20] {
        self.key.address()
    }

    /// The funder / maker address that holds collateral and outcome shares.
    pub fn funder_address(&self) -> [u8; 20] {
        self.funder
    }

    pub fn signature_type(&self) -> PolymarketSignatureType {
        self.signature_type
    }

    pub fn chain_id(&self) -> u64 {
        self.chain_id
    }

    /// Address placed in the V2/V3 `Order.signer` field. For `Poly1271` deposit
    /// wallets this is the deposit wallet (`funder`); otherwise the EOA signer.
    pub fn order_signer_address(&self) -> [u8; 20] {
        match self.signature_type {
            PolymarketSignatureType::Poly1271 => self.funder,
            _ => self.key.address(),
        }
    }

    /// L1 EIP-712 `ClobAuth` signature (`0x`-prefixed 65-byte hex).
    pub fn sign_clob_auth(&self, timestamp_secs: i64, nonce: u64) -> Result<String, String> {
        let domain_sep = struct_hash(
            CLOB_AUTH_DOMAIN_TYPE,
            &[
                keccak_signature(CLOB_AUTH_DOMAIN_NAME),
                keccak_signature(CLOB_AUTH_DOMAIN_VERSION),
                uint_word(u128::from(self.chain_id)),
            ],
        );
        let ts_str = timestamp_secs.to_string();
        let struct_h = struct_hash(
            CLOB_AUTH_TYPE,
            &[
                address_word(&self.key.address()),
                keccak_signature(&ts_str),
                uint_word(u128::from(nonce)),
                keccak_signature(CLOB_AUTH_MESSAGE),
            ],
        );
        let digest = typed_data_digest(&domain_sep, &struct_h);
        let sig = self
            .key
            .sign_digest(&digest)
            .map_err(|e| format!("failed to sign ClobAuth: {e}"))?;
        Ok(format!("0x{}", hex::encode(sig)))
    }

    /// Sign a Polymarket V2 (CTF Exchange V2 / NegRisk V2) or V3 (ExchangeV3) order.
    pub fn sign_order_v2(
        &self,
        order: &UnsignedOrderV2,
        neg_risk: bool,
        use_v3: bool,
    ) -> Result<SignedOrderWire, String> {
        let (verifying_contract, version) = if use_v3 {
            (EXCHANGE_V3, ORDER_DOMAIN_VERSION_V3)
        } else if neg_risk {
            (NEG_RISK_EXCHANGE_V2, ORDER_DOMAIN_VERSION_V2)
        } else {
            (CTF_EXCHANGE_V2, ORDER_DOMAIN_VERSION_V2)
        };
        let domain = Eip712Domain {
            name: ORDER_DOMAIN_NAME.to_owned(),
            version: version.to_owned(),
            chain_id: self.chain_id,
            verifying_contract,
        };
        let domain_sep = domain.separator();
        let token_id_word = decimal_u256_to_word(&order.token_id)?;
        let contents_hash = struct_hash_with_type_hash(
            &self.order_v2_type_hash,
            &[
                uint_word(u128::from(order.salt)),
                address_word(&order.maker),
                address_word(&order.signer),
                token_id_word,
                uint_word(order.maker_amount),
                uint_word(order.taker_amount),
                uint_word(u128::from(order.side as u8)),
                uint_word(u128::from(order.signature_type.as_u8())),
                uint_word(u128::from(order.timestamp_ms)),
                order.metadata,
                order.builder,
            ],
        );

        let signature = if order.signature_type == PolymarketSignatureType::Poly1271 {
            self.sign_poly1271(&domain_sep, &contents_hash, &order.signer)?
        } else {
            let digest = typed_data_digest(&domain_sep, &contents_hash);
            let sig = self
                .key
                .sign_digest(&digest)
                .map_err(|e| format!("failed to sign Polymarket order: {e}"))?;
            format!("0x{}", hex::encode(sig))
        };

        Ok(SignedOrderWire {
            salt: order.salt,
            maker: checksum_address(&order.maker),
            signer: checksum_address(&order.signer),
            token_id: order.token_id.clone(),
            maker_amount: order.maker_amount.to_string(),
            taker_amount: order.taker_amount.to_string(),
            side: order.side.as_str(),
            expiration: order.expiration.to_string(),
            signature_type: order.signature_type.as_u8(),
            timestamp: order.timestamp_ms.to_string(),
            metadata: format!("0x{}", hex::encode(order.metadata)),
            builder: format!("0x{}", hex::encode(order.builder)),
            signature,
        })
    }

    /// ERC-7739 / Solady wrapped signature for Polymarket Deposit Wallets (`Poly1271`).
    fn sign_poly1271(
        &self,
        app_domain_sep: &Word,
        contents_hash: &Word,
        deposit_wallet: &[u8; 20],
    ) -> Result<String, String> {
        let typed_data_sign_hash = struct_hash(
            SOLADY_TYPE_STRING,
            &[
                *contents_hash,
                keccak_signature(DEPOSIT_WALLET_NAME),
                keccak_signature(DEPOSIT_WALLET_VERSION),
                uint_word(u128::from(self.chain_id)),
                address_word(deposit_wallet),
                [0u8; 32],
            ],
        );
        let digest = typed_data_digest(app_domain_sep, &typed_data_sign_hash);
        let inner = self
            .key
            .sign_digest(&digest)
            .map_err(|e| format!("failed to sign Poly1271 order: {e}"))?;
        let type_bytes = ORDER_V2_TYPE.as_bytes();
        let type_len = u16::try_from(type_bytes.len())
            .map_err(|_| "ORDER_V2_TYPE exceeds u16 length".to_owned())?;
        let mut out = String::with_capacity(2 + 130 + 64 + 64 + type_bytes.len() * 2 + 4);
        out.push_str("0x");
        out.push_str(&hex::encode(inner));
        out.push_str(&hex::encode(app_domain_sep));
        out.push_str(&hex::encode(contents_hash));
        out.push_str(&hex::encode(type_bytes));
        out.push_str(&hex::encode(type_len.to_be_bytes()));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Well-known Hardhat/Anvil account #0 private key used in `rs-clob-client-v2` tests.
    const TEST_PRIVATE_KEY: &str =
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

    /// Byte-for-byte parity against `Polymarket/rs-clob-client-v2` `auth::tests::l1_headers_should_succeed`.
    #[test]
    fn l1_clob_auth_matches_rs_clob_client_v2_vector() {
        let signer = PolymarketSigner::new(
            TEST_PRIVATE_KEY,
            None,
            PolymarketSignatureType::Eoa,
            AMOY_CHAIN_ID,
        )
        .unwrap();
        assert_eq!(
            checksum_address(&signer.signer_address()),
            "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"
        );
        let sig = signer.sign_clob_auth(10_000_000, 23).unwrap();
        assert_eq!(
            sig,
            "0xf62319a987514da40e57e2f4d7529f7bac38f0355bd88bb5adbb3768d80de6c1682518e0af677d5260366425f4361e7b70c25ae232aff0ab2331e2b164a1aedc1b"
        );
    }

    /// Byte-for-byte parity against `Polymarket/rs-clob-client-v2` `auth::tests::l2_headers_should_succeed`
    /// and `auth::tests::hmac_succeeds`.
    #[test]
    fn l2_hmac_matches_rs_clob_client_v2_vectors() {
        let secret = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
        let sig_get = l2_hmac_signature(secret, 1, "GET", "/", "").unwrap();
        assert_eq!(sig_get, "eHaylCwqRSOa2LFD77Nt_SaTpbsxzN8eTEI3LryhEj4=");

        let sig_post = l2_hmac_signature(
            secret,
            1_000_000,
            "test-sign",
            "/orders",
            r#"{"hash":"0x123"}"#,
        )
        .unwrap();
        assert_eq!(sig_post, "4gJVbox-R6XlDK4nlaicig0_ANVL1qdcahiL8CXfXLM=");
    }

    #[test]
    fn signs_v2_order_deterministically_and_formats_wire_json() {
        let signer = PolymarketSigner::new(
            TEST_PRIVATE_KEY,
            None,
            PolymarketSignatureType::Eoa,
            POLYGON_CHAIN_ID,
        )
        .unwrap();
        let order = UnsignedOrderV2 {
            salt: 123456789,
            maker: signer.funder_address(),
            signer: signer.order_signer_address(),
            token_id: "680365523289402212777539161929193033256950430613224179496882687630311948288"
                .to_owned(),
            maker_amount: 5_000_000,
            taker_amount: 10_000_000,
            side: OrderSide::Buy,
            signature_type: PolymarketSignatureType::Eoa,
            timestamp_ms: 1_796_977_860_000,
            metadata: [0u8; 32],
            builder: [0u8; 32],
            expiration: 0,
        };
        let signed_std = signer.sign_order_v2(&order, false, false).unwrap();
        let signed_neg = signer.sign_order_v2(&order, true, false).unwrap();
        let signed_v3 = signer.sign_order_v2(&order, false, true).unwrap();

        // Different verifying contracts / versions must produce distinct signatures,
        // and each signature must match signing the independently-computed raw
        // EIP-712 Keccak256 digest byte-for-byte.
        let raw_key = EvmLocalSigner::from_private_key_hex(TEST_PRIVATE_KEY).unwrap();
        let expected_signer = signer.signer_address();
        let sign_raw = |digest: [u8; 32]| -> String {
            format!("0x{}", hex::encode(raw_key.sign_digest(&digest).unwrap()))
        };
        let raw_domain = |ver: &str, contract: [u8; 20]| -> [u8; 32] {
            let mut buf = Vec::with_capacity(5 * 32);
            buf.extend_from_slice(&Keccak256::digest(
                b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
            ));
            buf.extend_from_slice(&Keccak256::digest(b"Polymarket CTF Exchange"));
            buf.extend_from_slice(&Keccak256::digest(ver.as_bytes()));
            buf.extend_from_slice(&uint_word(u128::from(POLYGON_CHAIN_ID)));
            buf.extend_from_slice(&address_word(&contract));
            Keccak256::digest(&buf).into()
        };
        let raw_order_hash: [u8; 32] = {
            let mut buf = Vec::with_capacity(12 * 32);
            buf.extend_from_slice(&Keccak256::digest(ORDER_V2_TYPE.as_bytes()));
            buf.extend_from_slice(&uint_word(123456789));
            buf.extend_from_slice(&address_word(&expected_signer));
            buf.extend_from_slice(&address_word(&expected_signer));
            buf.extend_from_slice(&decimal_u256_to_word(&order.token_id).unwrap());
            buf.extend_from_slice(&uint_word(5_000_000));
            buf.extend_from_slice(&uint_word(10_000_000));
            buf.extend_from_slice(&uint_word(0)); // BUY
            buf.extend_from_slice(&uint_word(0)); // EOA
            buf.extend_from_slice(&uint_word(1_796_977_860_000));
            buf.extend_from_slice(&[0u8; 32]);
            buf.extend_from_slice(&[0u8; 32]);
            Keccak256::digest(&buf).into()
        };
        let raw_eip712 = |dom: [u8; 32], st: [u8; 32]| -> [u8; 32] {
            let mut buf = [0u8; 66];
            buf[0] = 0x19;
            buf[1] = 0x01;
            buf[2..34].copy_from_slice(&dom);
            buf[34..66].copy_from_slice(&st);
            Keccak256::digest(buf).into()
        };

        assert_eq!(
            signed_std.signature,
            sign_raw(raw_eip712(raw_domain("2", CTF_EXCHANGE_V2), raw_order_hash))
        );
        assert_eq!(
            signed_neg.signature,
            sign_raw(raw_eip712(
                raw_domain("2", NEG_RISK_EXCHANGE_V2),
                raw_order_hash
            ))
        );
        assert_eq!(
            signed_v3.signature,
            sign_raw(raw_eip712(raw_domain("3", EXCHANGE_V3), raw_order_hash))
        );
        assert_ne!(signed_std.signature, signed_neg.signature);
        assert_ne!(signed_std.signature, signed_v3.signature);
        assert_eq!(signed_std.salt, 123456789);
        assert_eq!(signed_std.side, "BUY");
        assert_eq!(signed_std.signature_type, 0);

        // Verify JSON serialization matches Polymarket CLOB V2 wire schema.
        let body = PostOrderBody {
            order: signed_std,
            order_type: "GTC",
            owner: "00000000-0000-0000-0000-000000000000".to_owned(),
            post_only: Some(true),
            defer_exec: None,
        };
        let val = serde_json::to_value(&body).unwrap();
        assert_eq!(val["orderType"], "GTC");
        assert_eq!(val["postOnly"], true);
        assert!(val.get("deferExec").is_none());
        assert_eq!(val["order"]["salt"], 123456789);
        assert_eq!(val["order"]["makerAmount"], "5000000");
        assert_eq!(val["order"]["takerAmount"], "10000000");
        assert_eq!(val["order"]["expiration"], "0");
    }

    #[test]
    fn signs_poly1271_deposit_wallet_order() {
        let funder = "0x1111111111111111111111111111111111111111";
        let signer = PolymarketSigner::new(
            TEST_PRIVATE_KEY,
            Some(funder),
            PolymarketSignatureType::Poly1271,
            POLYGON_CHAIN_ID,
        )
        .unwrap();
        assert_eq!(signer.order_signer_address(), signer.funder_address());
        let order = UnsignedOrderV2 {
            salt: 42,
            maker: signer.funder_address(),
            signer: signer.order_signer_address(),
            token_id: "12345".to_owned(),
            maker_amount: 1_000_000,
            taker_amount: 2_000_000,
            side: OrderSide::Sell,
            signature_type: PolymarketSignatureType::Poly1271,
            timestamp_ms: 1_796_977_860_000,
            metadata: [0u8; 32],
            builder: [0u8; 32],
            expiration: 0,
        };
        let signed = signer.sign_order_v2(&order, false, false).unwrap();
        assert_eq!(signed.signature_type, 3);
        // Verify exact Solady ERC-7739 binary layout:
        //   inner_sig(65) || app_domain_sep(32) || contents_hash(32) || ORDER_V2_TYPE || len_u16_be(2)
        let raw = hex::decode(signed.signature.strip_prefix("0x").unwrap()).unwrap();
        let type_bytes = ORDER_V2_TYPE.as_bytes();
        assert_eq!(raw.len(), 65 + 32 + 32 + type_bytes.len() + 2);
        let embedded_app_dom = &raw[65..97];
        let embedded_contents = &raw[97..129];
        assert_eq!(&raw[129..129 + type_bytes.len()], type_bytes);
        let tail_len = u16::from_be_bytes([raw[raw.len() - 2], raw[raw.len() - 1]]) as usize;
        assert_eq!(tail_len, type_bytes.len());

        // Independently recompute ERC-7739 TypedDataSign digest and verify inner signature.
        let mut tds_buf = Vec::with_capacity(7 * 32);
        tds_buf.extend_from_slice(&Keccak256::digest(SOLADY_TYPE_STRING.as_bytes()));
        tds_buf.extend_from_slice(embedded_contents);
        tds_buf.extend_from_slice(&Keccak256::digest(b"DepositWallet"));
        tds_buf.extend_from_slice(&Keccak256::digest(b"1"));
        tds_buf.extend_from_slice(&uint_word(u128::from(POLYGON_CHAIN_ID)));
        tds_buf.extend_from_slice(&address_word(&signer.funder_address()));
        tds_buf.extend_from_slice(&[0u8; 32]);
        let tds_hash: [u8; 32] = Keccak256::digest(&tds_buf).into();

        let mut preimage = [0u8; 66];
        preimage[0] = 0x19;
        preimage[1] = 0x01;
        preimage[2..34].copy_from_slice(embedded_app_dom);
        preimage[34..66].copy_from_slice(&tds_hash);
        let digest: [u8; 32] = Keccak256::digest(preimage).into();

        let raw_key = EvmLocalSigner::from_private_key_hex(TEST_PRIVATE_KEY).unwrap();
        let expected_inner = raw_key.sign_digest(&digest).unwrap();
        assert_eq!(&raw[..65], expected_inner.as_slice());
    }

    #[test]
    fn rejects_invalid_funder_and_signature_type_combinations() {
        assert!(
            PolymarketSigner::new(
                TEST_PRIVATE_KEY,
                Some("0x1111111111111111111111111111111111111111"),
                PolymarketSignatureType::Eoa,
                POLYGON_CHAIN_ID,
            )
            .is_err()
        );
        assert!(
            PolymarketSigner::new(
                TEST_PRIVATE_KEY,
                None,
                PolymarketSignatureType::GnosisSafe,
                POLYGON_CHAIN_ID,
            )
            .is_err()
        );
        assert!(
            PolymarketSigner::new(
                TEST_PRIVATE_KEY,
                Some("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"),
                PolymarketSignatureType::Proxy,
                POLYGON_CHAIN_ID,
            )
            .is_err()
        );
    }

    #[test]
    fn credentials_debug_redacts_secrets() {
        let creds = PolymarketApiCredentials::new(
            "00000000-0000-0000-0000-000000000000".to_owned(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
            "super-secret-passphrase".to_owned(),
        )
        .unwrap();
        let dbg = format!("{creds:?}");
        assert!(!dbg.contains("AAAA"));
        assert!(!dbg.contains("super-secret-passphrase"));
    }

    #[test]
    fn parse_builder_code_accepts_valid_hex_and_rejects_malformed() {
        let lower = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let upper_ws = "  0X0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF \n";
        let expected: Word = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67,
            0x89, 0xab, 0xcd, 0xef,
        ];
        assert_eq!(parse_builder_code(lower).unwrap(), expected);
        assert_eq!(parse_builder_code(upper_ws).unwrap(), expected);
        assert_eq!(
            parse_builder_code(&format!("0x{}", "00".repeat(32))).unwrap(),
            [0u8; 32]
        );

        for bad in [
            "",
            "   ",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "0x1111111111111111111111111111111111111111",
            &format!("0x{}", "aa".repeat(31)),
            &format!("0x{}", "aa".repeat(33)),
            &format!("0x{}zz", "aa".repeat(31)),
        ] {
            assert!(parse_builder_code(bad).is_err(), "expected err for {bad:?}");
        }
    }

    #[test]
    fn signs_v2_order_with_non_zero_builder_code() {
        let builder_hex = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let builder_word = parse_builder_code(builder_hex).unwrap();
        let signer = PolymarketSigner::new(
            TEST_PRIVATE_KEY,
            None,
            PolymarketSignatureType::Eoa,
            POLYGON_CHAIN_ID,
        )
        .unwrap();
        let token_id =
            "680365523289402212777539161929193033256950430613224179496882687630311948288"
                .to_owned();
        let zero_order = UnsignedOrderV2 {
            salt: 123456789,
            maker: signer.funder_address(),
            signer: signer.order_signer_address(),
            token_id: token_id.clone(),
            maker_amount: 5_000_000,
            taker_amount: 10_000_000,
            side: OrderSide::Buy,
            signature_type: PolymarketSignatureType::Eoa,
            timestamp_ms: 1_796_977_860_000,
            metadata: [0u8; 32],
            builder: [0u8; 32],
            expiration: 0,
        };
        let mut attributed_order = zero_order.clone();
        attributed_order.builder = builder_word;

        let signed_zero = signer.sign_order_v2(&zero_order, false, false).unwrap();
        let signed_attr = signer
            .sign_order_v2(&attributed_order, false, false)
            .unwrap();

        assert_eq!(signed_attr.builder, builder_hex);
        assert_ne!(signed_attr.signature, signed_zero.signature);

        let expected_signer = signer.signer_address();
        let mut buf = Vec::with_capacity(12 * 32);
        buf.extend_from_slice(&Keccak256::digest(ORDER_V2_TYPE.as_bytes()));
        buf.extend_from_slice(&uint_word(123456789));
        buf.extend_from_slice(&address_word(&expected_signer));
        buf.extend_from_slice(&address_word(&expected_signer));
        buf.extend_from_slice(&decimal_u256_to_word(&token_id).unwrap());
        buf.extend_from_slice(&uint_word(5_000_000));
        buf.extend_from_slice(&uint_word(10_000_000));
        buf.extend_from_slice(&uint_word(0));
        buf.extend_from_slice(&uint_word(0));
        buf.extend_from_slice(&uint_word(1_796_977_860_000));
        buf.extend_from_slice(&[0u8; 32]);
        buf.extend_from_slice(&builder_word);
        let raw_order_hash: [u8; 32] = Keccak256::digest(&buf).into();

        let mut dom_buf = Vec::with_capacity(5 * 32);
        dom_buf.extend_from_slice(&Keccak256::digest(
            b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
        ));
        dom_buf.extend_from_slice(&Keccak256::digest(b"Polymarket CTF Exchange"));
        dom_buf.extend_from_slice(&Keccak256::digest(b"2"));
        dom_buf.extend_from_slice(&uint_word(u128::from(POLYGON_CHAIN_ID)));
        dom_buf.extend_from_slice(&address_word(&CTF_EXCHANGE_V2));
        let dom_sep: [u8; 32] = Keccak256::digest(&dom_buf).into();

        let mut preimage = [0u8; 66];
        preimage[0] = 0x19;
        preimage[1] = 0x01;
        preimage[2..34].copy_from_slice(&dom_sep);
        preimage[34..66].copy_from_slice(&raw_order_hash);
        let digest: [u8; 32] = Keccak256::digest(preimage).into();
        let raw_key = EvmLocalSigner::from_private_key_hex(TEST_PRIVATE_KEY).unwrap();
        let expected_sig = format!("0x{}", hex::encode(raw_key.sign_digest(&digest).unwrap()));
        assert_eq!(signed_attr.signature, expected_sig);
    }
}
