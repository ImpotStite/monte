//! Signing Sui transactions with classical Ed25519, post-quantum ML-DSA-65
//! (FIPS 204, scheme flag `0x07`, Mainnet Protocol Version 145+), or a hybrid
//! 2-of-2 Ed25519 + ML-DSA-65 multisig.
//!
//! Signers hold key material in memory only. Secret keys and seeds are never
//! printed by `Debug`, `Display`, or error messages.

mod ed25519;
mod mldsa65;
mod multisig;
#[cfg(test)]
mod tests;

pub use ed25519::Ed25519Signer;
pub use mldsa65::MlDsa65Signer;
pub use multisig::HybridPqMultisigSigner;

use std::fmt;
use sui_crypto::simple::SimpleKeypair;
use sui_sdk_types::{Address, SignatureScheme, Transaction, UserSignature};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignError(pub String);

impl fmt::Display for SignError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot sign the transaction: {}", self.0)
    }
}

impl std::error::Error for SignError {}

/// Signs transactions for one address. Implement it for another scheme
/// (secp256k1, a multisig, a remote signer) to use that instead.
pub trait Signer {
    /// The address the signatures are valid for.
    ///
    /// For a direct key this equals the key's derived address. When configured
    /// for Sui Address Alias rotation via `with_sender_address`, this returns
    /// the aliased account address `A` while the underlying key signs with `P`.
    fn address(&self) -> Address;
    fn scheme(&self) -> SignatureScheme;
    /// The signature over the transaction's intent message: the three intent
    /// bytes for a transaction, then its BCS, hashed with BLAKE2b-256.
    fn sign_transaction(&self, transaction: &Transaction) -> Result<UserSignature, SignError>;
}

/// OS CSPRNG adapter backed by `getrandom::fill` for `rand_core` 0.6.
///
/// ML-DSA-65 signing calls `try_fill_bytes`, so OS entropy failures surface as
/// a `SignError` rather than panicking. Key generation uses
/// [`OsRng::fill_bytes_checked`] for the same fail-closed guarantee.
pub(crate) struct OsRng;

impl OsRng {
    pub(crate) fn fill_bytes_checked(dest: &mut [u8]) -> Result<(), SignError> {
        getrandom::fill(dest).map_err(|err| SignError(format!("OS CSPRNG unavailable: {err}")))
    }
}

impl rand_core::RngCore for OsRng {
    fn next_u32(&mut self) -> u32 {
        let mut buf = [0u8; 4];
        self.fill_bytes(&mut buf);
        u32::from_le_bytes(buf)
    }

    fn next_u64(&mut self) -> u64 {
        let mut buf = [0u8; 8];
        self.fill_bytes(&mut buf);
        u64::from_le_bytes(buf)
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        self.try_fill_bytes(dest).expect("OS CSPRNG unavailable");
    }

    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), rand_core::Error> {
        getrandom::fill(dest)
            .map_err(|err| rand_core::Error::new(format!("OS CSPRNG unavailable: {err}")))
    }
}

impl rand_core::CryptoRng for OsRng {}

/// Unified signer across classical Ed25519, native post-quantum ML-DSA-65, and
/// hybrid 2-of-2 Ed25519 + ML-DSA-65 multisig accounts.
pub enum SuiAccountSigner {
    Ed25519(Ed25519Signer),
    MlDsa65(MlDsa65Signer),
    HybridMultisig(Box<HybridPqMultisigSigner>),
}

impl SuiAccountSigner {
    /// Decode a Bech32 `suiprivkey` string and dispatch automatically between
    /// Ed25519 (`0x00`) and ML-DSA-65 (`0x07`).
    pub fn from_suiprivkey(s: &str) -> Result<Self, SignError> {
        let parsed = SimpleKeypair::from_suiprivkey(s)
            .map_err(|err| SignError(format!("invalid suiprivkey: {err}")))?;
        match parsed.scheme() {
            SignatureScheme::Ed25519 => Ok(Self::Ed25519(Ed25519Signer::from_suiprivkey(s)?)),
            SignatureScheme::MlDsa65 => Ok(Self::MlDsa65(MlDsa65Signer::from_suiprivkey(s)?)),
            other => Err(SignError(format!(
                "unsupported signature scheme `{}` (expected ed25519 or mldsa65)",
                other.name()
            ))),
        }
    }

    /// Decode a legacy `sui.keystore` Base64 `flag || key` string and dispatch
    /// automatically between Ed25519 (`0x00`) and ML-DSA-65 (`0x07`).
    pub fn from_base64(s: &str) -> Result<Self, SignError> {
        let parsed = SimpleKeypair::from_base64(s)
            .map_err(|err| SignError(format!("invalid base64 keystore key: {err}")))?;
        match parsed.scheme() {
            SignatureScheme::Ed25519 => Ok(Self::Ed25519(Ed25519Signer::from_base64(s)?)),
            SignatureScheme::MlDsa65 => Ok(Self::MlDsa65(MlDsa65Signer::from_base64(s)?)),
            other => Err(SignError(format!(
                "unsupported signature scheme `{}` (expected ed25519 or mldsa65)",
                other.name()
            ))),
        }
    }

    /// Parse a single Sui signing key in Bech32 (`suiprivkey1...`), raw 32-byte
    /// hex (`0x...` or 64 hex chars, Ed25519), or Base64 `sui.keystore` format.
    pub fn parse(raw: &str) -> Result<Self, SignError> {
        let trimmed = raw.trim();
        if trimmed.starts_with("suiprivkey") {
            return Self::from_suiprivkey(trimmed);
        }
        let hex_digits = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed);
        if hex_digits.len() == 64 && hex_digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            let mut key_bytes = zeroize::Zeroizing::new([0u8; 32]);
            hex::decode_to_slice(hex_digits, &mut *key_bytes)
                .map_err(|err| SignError(format!("invalid 32-byte hex key: {err}")))?;
            return Ok(Self::Ed25519(Ed25519Signer::from_secret_key(*key_bytes)));
        }
        Self::from_base64(trimmed)
    }

    /// Generate a random 32-bit nonce seed from the OS CSPRNG.
    pub fn random_nonce_seed() -> Result<u32, SignError> {
        let mut bytes = [0u8; 4];
        OsRng::fill_bytes_checked(&mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    }

    /// The address derived directly from the signer's key(s) (or multisig
    /// committee), before any Address Alias override.
    pub fn key_address(&self) -> Address {
        match self {
            Self::Ed25519(signer) => signer.key_address(),
            Self::MlDsa65(signer) => signer.key_address(),
            Self::HybridMultisig(signer) => signer.key_address(),
        }
    }

    /// Override the Sui sender address `A` for an Address Alias account where
    /// this signer's key address `P` is authorized on-chain.
    pub fn with_sender_address(self, sender: Address) -> Self {
        match self {
            Self::Ed25519(signer) => Self::Ed25519(signer.with_sender_address(sender)),
            Self::MlDsa65(signer) => Self::MlDsa65(signer.with_sender_address(sender)),
            Self::HybridMultisig(signer) => {
                Self::HybridMultisig(Box::new(signer.with_sender_address(sender)))
            }
        }
    }

    /// Whether signing requires a post-quantum ML-DSA-65 signature.
    pub fn is_post_quantum(&self) -> bool {
        matches!(self, Self::MlDsa65(_) | Self::HybridMultisig(_))
    }
}

/// Addresses and scheme only: never prints secret keys or seeds.
impl fmt::Debug for SuiAccountSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ed25519(signer) => f
                .debug_tuple("SuiAccountSigner::Ed25519")
                .field(signer)
                .finish(),
            Self::MlDsa65(signer) => f
                .debug_tuple("SuiAccountSigner::MlDsa65")
                .field(signer)
                .finish(),
            Self::HybridMultisig(signer) => f
                .debug_tuple("SuiAccountSigner::HybridMultisig")
                .field(signer)
                .finish(),
        }
    }
}

impl From<Ed25519Signer> for SuiAccountSigner {
    fn from(signer: Ed25519Signer) -> Self {
        Self::Ed25519(signer)
    }
}

impl From<MlDsa65Signer> for SuiAccountSigner {
    fn from(signer: MlDsa65Signer) -> Self {
        Self::MlDsa65(signer)
    }
}

impl From<HybridPqMultisigSigner> for SuiAccountSigner {
    fn from(signer: HybridPqMultisigSigner) -> Self {
        Self::HybridMultisig(Box::new(signer))
    }
}

impl Signer for SuiAccountSigner {
    fn address(&self) -> Address {
        match self {
            Self::Ed25519(signer) => signer.address(),
            Self::MlDsa65(signer) => signer.address(),
            Self::HybridMultisig(signer) => signer.address(),
        }
    }

    fn scheme(&self) -> SignatureScheme {
        match self {
            Self::Ed25519(signer) => signer.scheme(),
            Self::MlDsa65(signer) => signer.scheme(),
            Self::HybridMultisig(signer) => signer.scheme(),
        }
    }

    fn sign_transaction(&self, transaction: &Transaction) -> Result<UserSignature, SignError> {
        match self {
            Self::Ed25519(signer) => signer.sign_transaction(transaction),
            Self::MlDsa65(signer) => signer.sign_transaction(transaction),
            Self::HybridMultisig(signer) => signer.sign_transaction(transaction),
        }
    }
}
