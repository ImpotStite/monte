//! Solana public keys and program derived addresses (PDAs).

use super::{Result, SolanaError};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::fmt;
use std::str::FromStr;

/// The most seeds a program derived address takes.
pub const MAX_SEEDS: usize = 16;
/// The longest a single seed may be, in bytes.
pub const MAX_SEED_LEN: usize = 32;
const PDA_MARKER: &[u8] = b"ProgramDerivedAddress";

/// A 32-byte account address, written in base58.
#[derive(Copy, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Pubkey(pub [u8; 32]);

/// `11111111111111111111111111111111`
pub const SYSTEM_PROGRAM_ID: Pubkey = Pubkey([0; 32]);
/// `ComputeBudget111111111111111111111111111111`
pub const COMPUTE_BUDGET_PROGRAM_ID: Pubkey = Pubkey([
    3, 6, 70, 111, 229, 33, 23, 50, 255, 236, 173, 186, 114, 195, 155, 231, 188, 140, 229, 187,
    197, 247, 18, 107, 44, 67, 155, 58, 64, 0, 0, 0,
]);

impl Pubkey {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Whether these bytes decompress to a point on the Ed25519 curve, so
    /// some private key could sign for the address. PDAs never are.
    pub fn is_on_curve(&self) -> bool {
        ed25519_dalek::VerifyingKey::from_bytes(&self.0).is_ok()
    }

    /// The address `SHA-256(seeds || program_id || "ProgramDerivedAddress")`,
    /// rejected if it lies on the curve.
    pub fn create_program_address(seeds: &[&[u8]], program_id: &Pubkey) -> Result<Pubkey> {
        check_seeds(seeds, MAX_SEEDS)?;
        derive(seeds, &[], program_id).ok_or_else(|| {
            SolanaError::InvalidSeeds("the derived address is on the curve".to_string())
        })
    }

    /// The canonical PDA for `seeds`: the first bump seed, counting down from
    /// 255 to 1 as the Solana SDK does, whose address is off the curve.
    pub fn find_program_address(seeds: &[&[u8]], program_id: &Pubkey) -> Result<(Pubkey, u8)> {
        // The bump seed is one more seed, so the caller has one fewer.
        check_seeds(seeds, MAX_SEEDS - 1)?;
        for bump in (1..=u8::MAX).rev() {
            if let Some(address) = derive(seeds, &[bump], program_id) {
                return Ok((address, bump));
            }
        }
        Err(SolanaError::InvalidSeeds(
            "no bump seed gives an address off the curve".to_string(),
        ))
    }
}

fn check_seeds(seeds: &[&[u8]], max_seeds: usize) -> Result<()> {
    if seeds.len() > max_seeds {
        return Err(SolanaError::InvalidSeeds(format!(
            "{} seeds, at most {max_seeds} allowed",
            seeds.len()
        )));
    }
    if let Some(seed) = seeds.iter().find(|seed| seed.len() > MAX_SEED_LEN) {
        return Err(SolanaError::InvalidSeeds(format!(
            "a {}-byte seed, at most {MAX_SEED_LEN} bytes allowed",
            seed.len()
        )));
    }
    Ok(())
}

/// The address for checked seeds and an optional bump seed (empty for
/// none), or `None` if it lies on the curve.
fn derive(seeds: &[&[u8]], bump: &[u8], program_id: &Pubkey) -> Option<Pubkey> {
    let mut hasher = Sha256::new();
    for seed in seeds {
        hasher.update(seed);
    }
    hasher.update(bump);
    hasher.update(program_id.0);
    hasher.update(PDA_MARKER);
    let address = Pubkey(hasher.finalize().into());
    (!address.is_on_curve()).then_some(address)
}

impl fmt::Display for Pubkey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut buf = [0u8; five8::BASE58_ENCODED_32_MAX_LEN];
        let len = usize::from(five8::encode_32(&self.0, &mut buf));
        // `five8::encode_32` writes only ASCII base58 characters.
        let s = std::str::from_utf8(&buf[..len]).expect("five8 base58 is ASCII");
        f.write_str(s)
    }
}

impl fmt::Debug for Pubkey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Pubkey({self})")
    }
}

impl FromStr for Pubkey {
    type Err = SolanaError;

    fn from_str(s: &str) -> Result<Self> {
        decode_base58_32(s, "public key").map(Self)
    }
}

impl From<[u8; 32]> for Pubkey {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl AsRef<[u8]> for Pubkey {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Serialize for Pubkey {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Pubkey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// Decode base58 that must be exactly 32 bytes. `what` names the value in
/// the error; the input itself is echoed, so never pass secret material.
pub(super) fn decode_base58_32(s: &str, what: &str) -> Result<[u8; 32]> {
    let mut out = [0u8; 32];
    five8::decode_32(s, &mut out)
        .map_err(|err| SolanaError::InvalidEncoding(format!("{what} {s:?}: {err:?}")))?;
    Ok(out)
}

/// Decode base58 that must be exactly 64 bytes. `what` names the value in
/// the error; the input itself is echoed, so never pass secret material.
pub(super) fn decode_base58_64(s: &str, what: &str) -> Result<[u8; 64]> {
    let mut out = [0u8; 64];
    five8::decode_64(s, &mut out)
        .map_err(|err| SolanaError::InvalidEncoding(format!("{what} {s:?}: {err:?}")))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn program_ids_print_as_their_base58_names() {
        assert_eq!(
            SYSTEM_PROGRAM_ID.to_string(),
            "11111111111111111111111111111111"
        );
        assert_eq!(
            COMPUTE_BUDGET_PROGRAM_ID.to_string(),
            "ComputeBudget111111111111111111111111111111"
        );
        assert_eq!(
            "ComputeBudget111111111111111111111111111111"
                .parse::<Pubkey>()
                .unwrap(),
            COMPUTE_BUDGET_PROGRAM_ID
        );
    }

    #[test]
    fn base58_of_the_wrong_length_is_rejected() {
        // 31 leading-zero bytes ("1" x 31) and 33 bytes (exceeds 32-byte max).
        let short = "1".repeat(31);
        let long = format!("{}1", Pubkey([0xff; 32]));
        assert!(short.parse::<Pubkey>().is_err());
        assert!(long.parse::<Pubkey>().is_err());
        assert!("0OIl".parse::<Pubkey>().is_err());
    }

    #[test]
    fn serde_round_trips_through_base58() {
        let key = Pubkey([7; 32]);
        let json = serde_json::to_string(&key).unwrap();
        assert_eq!(json, format!("\"{key}\""));
        assert_eq!(serde_json::from_str::<Pubkey>(&json).unwrap(), key);
    }

    #[test]
    fn seeds_beyond_the_limits_are_rejected() {
        let program = Pubkey([9; 32]);
        let long = [0u8; MAX_SEED_LEN + 1];
        assert!(Pubkey::create_program_address(&[&long], &program).is_err());
        let many: Vec<&[u8]> = vec![b"x"; MAX_SEEDS + 1];
        assert!(Pubkey::create_program_address(&many, &program).is_err());
        let full: Vec<&[u8]> = vec![b"x"; MAX_SEEDS];
        assert!(Pubkey::find_program_address(&full, &program).is_err());
    }

    #[test]
    fn a_found_address_is_off_curve_and_recreates_from_its_bump() {
        let program = Pubkey([9; 32]);
        let (address, bump) = Pubkey::find_program_address(&[b"seed"], &program).unwrap();
        assert!(!address.is_on_curve());
        assert_eq!(
            Pubkey::create_program_address(&[b"seed", &[bump]], &program).unwrap(),
            address
        );
    }
}
