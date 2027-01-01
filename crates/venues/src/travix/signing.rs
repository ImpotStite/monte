//! EIP-191 `personal_sign` wallet login signing for Travix.
//!
//! Travix authenticates wallet sessions by issuing a one-time nonce from
//! `POST /api/v1/auth/nonce` and verifying an EIP-191 personal signature over
//! the `Travix wallet login v1` message submitted to `POST /api/v1/auth/connect`.

use crate::evm::eip712::personal_message_digest;
use crate::evm::signer::EvmLocalSigner;

#[derive(Clone)]
pub(crate) struct TravixSigner {
    signer: EvmLocalSigner,
}

impl TravixSigner {
    pub(crate) fn from_private_key_hex(private_key_hex: &str) -> Result<Self, String> {
        let signer =
            EvmLocalSigner::from_private_key_hex(private_key_hex).map_err(|err| err.to_string())?;
        Ok(Self { signer })
    }

    /// Lowercase `0x`-prefixed 40-hex-char EVM address.
    pub(crate) fn address_hex(&self) -> String {
        self.signer.address_hex()
    }

    /// Build the exact `Travix wallet login v1` login message required by
    /// `POST /api/v1/auth/connect`.
    pub(crate) fn login_message(&self, origin: &str, nonce: &str) -> Result<String, String> {
        let origin = origin.trim_end_matches('/');
        if !(origin.starts_with("http://") || origin.starts_with("https://"))
            || origin
                .chars()
                .any(|c| c.is_whitespace() || c == '*' || c == '\\')
        {
            return Err(format!("invalid Travix login origin {origin:?}"));
        }
        if nonce.len() < 8
            || nonce.len() > 128
            || !nonce
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(format!("invalid Travix auth nonce {nonce:?}"));
        }
        let wallet = self.address_hex();
        Ok(format!(
            "Travix wallet login v1\n\
             Origin: {origin}\n\
             Wallet: {wallet}\n\
             Nonce: {nonce}\n\
             Purpose: login\n\
             \n\
             By signing, I acknowledge that I have read, understood, and agree to the Terms of Use ({origin}/terms) and the Privacy Policy ({origin}/privacy)."
        ))
    }

    /// EIP-191 `personal_sign` signature (`0x` + 65 bytes `r || s || v` with
    /// `v` in `{27, 28}`).
    pub(crate) fn personal_sign(&self, message: &str) -> Result<String, String> {
        let digest = personal_message_digest(message.as_bytes());
        let sig = self
            .signer
            .sign_digest(&digest)
            .map_err(|err| err.to_string())?;
        Ok(format!("0x{}", hex::encode(sig)))
    }
}

/// Derive the lowercase `0x...` wallet address from a private key hex string
/// (for wallet locks, telemetry, and balances).
pub fn wallet_address_from_private_key(private_key_hex: &str) -> Result<String, String> {
    TravixSigner::from_private_key_hex(private_key_hex).map(|s| s.address_hex())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha3::{Digest, Keccak256};

    /// Anvil / Hardhat test key #0 (`0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266`).
    const TEST_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

    #[test]
    fn login_message_matches_travix_v1_format() {
        let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
        assert_eq!(
            signer.address_hex(),
            "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266"
        );
        let msg = signer
            .login_message("https://beta.perp.travix.finance/", "abcDEF_123-456")
            .unwrap();
        assert_eq!(
            msg,
            "Travix wallet login v1\n\
             Origin: https://beta.perp.travix.finance\n\
             Wallet: 0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266\n\
             Nonce: abcDEF_123-456\n\
             Purpose: login\n\
             \n\
             By signing, I acknowledge that I have read, understood, and agree to the Terms of Use (https://beta.perp.travix.finance/terms) and the Privacy Policy (https://beta.perp.travix.finance/privacy)."
        );
        let sig = signer.personal_sign(&msg).unwrap();
        assert!(sig.starts_with("0x"));
        assert_eq!(sig.len(), 2 + 130);
    }

    #[test]
    fn personal_sign_matches_eip191_and_recovers_signer_address() {
        let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
        let digest = personal_message_digest(b"hello");
        // Standard EIP-191 digest: keccak256("\x19Ethereum Signed Message:\n5hello").
        assert_eq!(
            hex::encode(digest),
            "50b2c43fd39106bafbba0da34fc430e1f91e3c96ea2acee2bc34119f92b37750"
        );
        let sig = signer.personal_sign("hello").unwrap();
        assert_eq!(
            sig,
            "0xf16ea9a3478698f695fd1401bfe27e9e4a7e8e3da94aa72b021125e31fa899cc\
             573c48ea3fe1d4ab61a9db10c19032026e3ed2dbccba5a178235ac27f94504311c"
        );
        // Verify Ethereum ecrecover recovers the exact signer address from (digest, sig).
        let raw = hex::decode(sig.trim_start_matches("0x")).unwrap();
        assert_eq!(raw.len(), 65);
        assert!(raw[64] == 27 || raw[64] == 28);
        let rec_id = secp256k1::ecdsa::RecoveryId::try_from(i32::from(raw[64] - 27)).unwrap();
        let rec_sig =
            secp256k1::ecdsa::RecoverableSignature::from_compact(&raw[..64], rec_id).unwrap();
        let pubkey = secp256k1::SECP256K1
            .recover_ecdsa(secp256k1::Message::from_digest(digest), &rec_sig)
            .unwrap();
        let uncompressed = pubkey.serialize_uncompressed();
        let recovered = format!(
            "0x{}",
            hex::encode(&Keccak256::digest(&uncompressed[1..])[12..])
        );
        assert_eq!(recovered, signer.address_hex());
    }
}
