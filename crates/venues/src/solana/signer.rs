//! An Ed25519 signer for Solana transactions.

use super::pubkey::decode_base58_64;
use super::{Pubkey, Result, SolanaError};
use ed25519_dalek::{Signer as _, SigningKey};
use std::fmt;
use std::path::Path;
use std::str::FromStr;
use zeroize::Zeroizing;

/// A 64-byte Ed25519 signature, written in base58. The first signature of a
/// transaction is its id.
#[derive(Copy, Clone, Eq, PartialEq, Hash)]
pub struct Signature(pub [u8; 64]);

impl Signature {
    pub const fn as_bytes(&self) -> &[u8; 64] {
        &self.0
    }
}

impl Default for Signature {
    fn default() -> Self {
        Self([0; 64])
    }
}

impl fmt::Display for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut buf = [0u8; five8::BASE58_ENCODED_64_MAX_LEN];
        let len = usize::from(five8::encode_64(&self.0, &mut buf));
        // `five8::encode_64` writes only ASCII base58 characters.
        let s = std::str::from_utf8(&buf[..len]).expect("five8 base58 is ASCII");
        f.write_str(s)
    }
}

impl fmt::Debug for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Signature({self})")
    }
}

impl FromStr for Signature {
    type Err = SolanaError;

    fn from_str(s: &str) -> Result<Self> {
        decode_base58_64(s, "signature").map(Self)
    }
}

/// An Ed25519 keypair held in memory. The secret key is zeroized on drop and
/// never printed.
pub struct SolanaSigner {
    key: SigningKey,
    pubkey: Pubkey,
}

impl SolanaSigner {
    /// A signer for the 32-byte secret seed the caller supplies.
    pub fn from_seed(mut seed: [u8; 32]) -> Self {
        let key = SigningKey::from_bytes(&seed);
        zeroize::Zeroize::zeroize(&mut seed);
        Self::from_signing_key(key)
    }

    /// A Solana keypair: the 32-byte seed, then its 32-byte public key. The
    /// public key must be the one the seed derives.
    pub fn from_keypair_bytes(bytes: &[u8; 64]) -> Result<Self> {
        let key = SigningKey::from_keypair_bytes(bytes).map_err(|_| {
            SolanaError::InvalidKey(
                "the keypair's public key is not the one its seed derives".to_string(),
            )
        })?;
        Ok(Self::from_signing_key(key))
    }

    /// Base58 of a 64-byte Solana keypair or a 32-byte seed. The key is
    /// decoded straight into a buffer zeroized on drop.
    pub fn from_base58(s: &str) -> Result<Self> {
        let trimmed = s.trim();
        let mut keypair = Zeroizing::new([0u8; 64]);
        if five8::decode_64(trimmed, &mut keypair).is_ok() {
            return Self::from_keypair_bytes(&keypair);
        }
        let mut seed = Zeroizing::new([0u8; 32]);
        if five8::decode_32(trimmed, &mut seed).is_ok() {
            return Ok(Self::from_signing_key(SigningKey::from_bytes(&seed)));
        }
        Err(SolanaError::InvalidKey(
            "the key is not base58 of a 32-byte seed or 64-byte keypair".to_string(),
        ))
    }

    /// The Solana CLI keypair file format: a JSON array of 64 bytes. The
    /// bytes are parsed straight into a buffer zeroized on drop.
    pub fn from_json_bytes(s: &str) -> Result<Self> {
        use serde::Deserializer as _;
        // serde errors can quote the offending value, so none is passed on.
        let invalid =
            || SolanaError::InvalidKey("the key is not a JSON array of bytes".to_string());
        let mut buf = Zeroizing::new([0u8; 64]);
        let mut de = serde_json::Deserializer::from_str(s);
        let len = de
            .deserialize_seq(KeypairBytes(&mut buf))
            .map_err(|_| invalid())?;
        de.end().map_err(|_| invalid())?;
        if len != 64 {
            return Err(SolanaError::InvalidKey(format!(
                "a JSON keypair has 64 bytes, this one has {len}"
            )));
        }
        Self::from_keypair_bytes(&buf)
    }

    /// A file holding a JSON keypair array (as `solana-keygen` writes) or a
    /// base58 keypair or seed.
    pub fn from_file(path: &Path) -> Result<Self> {
        let text = Zeroizing::new(std::fs::read_to_string(path).map_err(|err| {
            SolanaError::InvalidKey(format!("cannot read {}: {err}", path.display()))
        })?);
        let text = text.trim();
        if text.starts_with('[') {
            Self::from_json_bytes(text)
        } else {
            Self::from_base58(text)
        }
    }

    pub fn pubkey(&self) -> Pubkey {
        self.pubkey
    }

    pub fn sign(&self, message: &[u8]) -> Signature {
        Signature(self.key.sign(message).to_bytes())
    }

    fn from_signing_key(key: SigningKey) -> Self {
        let pubkey = Pubkey(key.verifying_key().to_bytes());
        Self { key, pubkey }
    }
}

/// Reads a JSON array of bytes into a fixed buffer, returning how many it
/// held; more than the buffer holds is an error.
struct KeypairBytes<'a>(&'a mut [u8; 64]);

impl<'de> serde::de::Visitor<'de> for KeypairBytes<'_> {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array of at most 64 bytes")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<usize, A::Error> {
        let mut len = 0;
        while let Some(byte) = seq.next_element::<u8>()? {
            let Some(slot) = self.0.get_mut(len) else {
                return Err(serde::de::Error::invalid_length(len + 1, &self));
            };
            *slot = byte;
            len += 1;
        }
        Ok(len)
    }
}

/// The public key only: a signer must never print its key.
impl fmt::Debug for SolanaSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SolanaSigner")
            .field("pubkey", &self.pubkey)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keypair_bytes(seed: [u8; 32]) -> [u8; 64] {
        let mut bytes = [0u8; 64];
        bytes[..32].copy_from_slice(&seed);
        bytes[32..].copy_from_slice(SolanaSigner::from_seed(seed).pubkey().as_bytes());
        bytes
    }

    #[test]
    fn every_encoding_of_one_key_gives_the_same_signer() {
        let seed = [5u8; 32];
        let expected = SolanaSigner::from_seed(seed).pubkey();
        let keypair = keypair_bytes(seed);
        let json = serde_json::to_string(&keypair.to_vec()).unwrap();
        let signers = [
            SolanaSigner::from_keypair_bytes(&keypair).unwrap(),
            SolanaSigner::from_base58(&Signature(keypair).to_string()).unwrap(),
            SolanaSigner::from_base58(&Pubkey(seed).to_string()).unwrap(),
            SolanaSigner::from_json_bytes(&json).unwrap(),
        ];
        for signer in signers {
            assert_eq!(signer.pubkey(), expected);
        }
    }

    #[test]
    fn a_keypair_whose_public_half_does_not_match_its_seed_is_rejected() {
        let mut keypair = keypair_bytes([5u8; 32]);
        keypair[63] ^= 1;
        let err = SolanaSigner::from_keypair_bytes(&keypair).unwrap_err();
        assert!(matches!(err, SolanaError::InvalidKey(_)), "{err}");
        let json = serde_json::to_string(&keypair.to_vec()).unwrap();
        assert!(SolanaSigner::from_json_bytes(&json).is_err());
    }

    #[test]
    fn keys_of_the_wrong_length_are_rejected() {
        assert!(SolanaSigner::from_base58(&"1".repeat(33)).is_err());
        assert!(SolanaSigner::from_base58(&"1".repeat(65)).is_err());
        assert!(SolanaSigner::from_json_bytes("[1, 2, 3]").is_err());
        assert!(
            SolanaSigner::from_json_bytes(&serde_json::to_string(&vec![1u8; 65]).unwrap()).is_err()
        );
        assert!(SolanaSigner::from_json_bytes("[256]").is_err());
        assert!(SolanaSigner::from_json_bytes("not json").is_err());
    }

    #[test]
    fn a_key_file_holds_json_or_base58() {
        let dir = std::env::temp_dir().join(format!("solana-signer-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let seed = [6u8; 32];
        let keypair = keypair_bytes(seed);
        let json_path = dir.join("keypair.json");
        std::fs::write(
            &json_path,
            serde_json::to_string(&keypair.to_vec()).unwrap(),
        )
        .unwrap();
        let base58_path = dir.join("keypair.b58");
        std::fs::write(
            &base58_path,
            format!("{}\n", Signature(keypair)),
        )
        .unwrap();
        let expected = SolanaSigner::from_seed(seed).pubkey();
        assert_eq!(
            SolanaSigner::from_file(&json_path).unwrap().pubkey(),
            expected
        );
        assert_eq!(
            SolanaSigner::from_file(&base58_path).unwrap().pubkey(),
            expected
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn errors_and_debug_never_show_the_secret() {
        let seed = [8u8; 32];
        let secret = Signature(keypair_bytes(seed)).to_string();
        let mut tampered = keypair_bytes(seed);
        tampered[40] ^= 1;
        let err = SolanaSigner::from_base58(&Signature(tampered).to_string()).unwrap_err();
        let shown = err.to_string();
        assert!(!shown.contains(&secret[..20]), "{shown}");
        let debug = format!("{:?}", SolanaSigner::from_seed(seed));
        assert!(
            !debug.contains(&Pubkey(seed).to_string()),
            "{debug}"
        );
        assert!(debug.contains(&SolanaSigner::from_seed(seed).pubkey().to_string()));
    }

    #[test]
    fn signatures_round_trip_through_base58() {
        let signature = SolanaSigner::from_seed([1; 32]).sign(b"message");
        assert_eq!(
            signature.to_string().parse::<Signature>().unwrap(),
            signature
        );
        assert!(Pubkey([1; 32]).to_string().parse::<Signature>().is_err());
    }
}
