//! Hex and ABI-word decoding the EVM log venues share.
//! The hex and word parsing is `monte_venues::evm`, the same code order
//! entry uses; what remains here is recording-only.
//!
//! Integer word decoders stay with each venue, as overflow handling differs by
//! venue.

use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Decimal, types::Value};
pub(crate) use monte_venues::evm::abi::abi_words;
pub(crate) use monte_venues::evm::hex::{
    address_hex, hash_hex, parse_address, parse_hash32, parse_hex_bytes,
};
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{ToPrimitive, Zero};

/// ABI return word `index` as a `u128`, refusing one that does not fit rather
/// than truncating it.
pub(crate) fn word_u128(data: &[u8], index: usize) -> Result<u128> {
    let word = data
        .get(index * 32..index * 32 + 32)
        .with_context(|| format!("ABI data has no word {index}"))?;
    monte_venues::evm::abi::word_to_u128(word)
        .with_context(|| format!("ABI word {index} exceeds u128"))
}

pub(crate) fn ensure_words(words: &[Vec<u8>], expected: usize, label: &str) -> Result<()> {
    if words.len() < expected {
        bail!(
            "{label} expected at least {expected} ABI words, got {}",
            words.len()
        );
    }
    Ok(())
}

pub(crate) fn word_to_biguint(word: &[u8]) -> Result<BigUint> {
    if word.len() != 32 {
        bail!("expected 32-byte word, got {}", word.len());
    }
    Ok(BigUint::from_bytes_be(word))
}

pub(crate) fn pow10_biguint(exponent: u32) -> BigUint {
    BigUint::from(10u32).pow(exponent)
}

/// An Avro `decimal` holding `value`, as the on-chain schemas record raw
/// amounts: minimal big-endian two's complement.
pub(crate) fn decimal_value_from_biguint(value: &BigUint) -> Value {
    decimal_value_from_bigint(&BigInt::from_biguint(Sign::Plus, value.clone()))
}

pub(crate) fn decimal_value_from_bigint(value: &BigInt) -> Value {
    Value::Decimal(Decimal::from(value.to_signed_bytes_be()))
}

/// `raw / scale`, in millionths, rounded half up; `raw` millionths when
/// `scale` is zero.
pub(crate) fn round_to_scale_6(raw: &BigUint, scale: &BigUint) -> BigUint {
    let precision = BigUint::from(1_000_000u64);
    if scale.is_zero() {
        return raw * precision;
    }
    let half = scale >> 1usize;
    ((raw * &precision) + half) / scale
}

/// `raw / scale` as an `f64`, refusing a zero scale.
pub(crate) fn scaled_biguint_to_f64(raw: &BigUint, scale: &BigUint) -> Result<f64> {
    if scale.is_zero() {
        bail!("decimal scale must be positive");
    }
    let numerator = raw
        .to_f64()
        .ok_or_else(|| anyhow!("decimal numerator does not fit in f64"))?;
    let denominator = scale
        .to_f64()
        .ok_or_else(|| anyhow!("decimal scale does not fit in f64"))?;
    Ok(numerator / denominator)
}

/// Whether a row at `timestamp_ns` falls inside `[WRITE_START_NS, WRITE_END_NS)`.
pub(crate) fn should_write_timestamp(
    timestamp_ns: i64,
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
) -> bool {
    if let Some(write_start_ns) = write_start_ns {
        if timestamp_ns < write_start_ns {
            return false;
        }
    }
    if let Some(write_end_ns) = write_end_ns {
        if timestamp_ns >= write_end_ns {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Six decimals at the market's scale, rounding half up; a zero scale
    /// leaves the raw amount whole.
    #[test]
    fn rounds_to_six_decimals_of_the_scale() {
        let round = |raw: u64, scale: &BigUint| round_to_scale_6(&BigUint::from(raw), scale);
        assert_eq!(
            round(6_280, &pow10_biguint(2)),
            BigUint::from(62_800_000u64)
        );
        assert_eq!(
            round(2_461_900, &pow10_biguint(8)),
            BigUint::from(24_619u64)
        );
        assert_eq!(round(5, &pow10_biguint(7)), BigUint::from(1u64));
        assert_eq!(round(4, &pow10_biguint(7)), BigUint::from(0u64));
        assert_eq!(round(7, &BigUint::from(0u64)), BigUint::from(7_000_000u64));
    }

    #[test]
    fn abi_words_split_data_into_32_byte_words() {
        let words = abi_words(&format!("0x{}{}", "00".repeat(31) + "07", "ff".repeat(32))).unwrap();
        assert_eq!(words.len(), 2);
        assert_eq!(word_to_biguint(&words[0]).unwrap(), BigUint::from(7u32));
        assert!(abi_words("0x00").is_err());
        assert!(ensure_words(&words, 3, "Test").is_err());
    }

    #[test]
    fn hex_round_trips_and_checks_length() {
        let address = parse_address(&format!("0x{}", "ab".repeat(20))).unwrap();
        assert_eq!(address_hex(&address), format!("0x{}", "ab".repeat(20)));
        assert!(parse_hash32("0xabcd").is_err());
    }

    #[test]
    fn write_window_is_half_open() {
        assert!(should_write_timestamp(10, Some(10), Some(20)));
        assert!(!should_write_timestamp(20, Some(10), Some(20)));
        assert!(!should_write_timestamp(9, Some(10), None));
    }

    /// Kuru's recorder once padded the encoding itself: zero as `[0]`, and a
    /// leading zero byte when the top bit is set. `to_signed_bytes_be` does
    /// both, so every venue's archived decimals keep the same bytes.
    #[test]
    fn decimal_value_is_minimal_positive_twos_complement() {
        let bytes = |value: BigUint| match decimal_value_from_biguint(&value) {
            Value::Decimal(decimal) => <Vec<u8>>::try_from(&decimal).unwrap(),
            other => panic!("expected decimal, got {other:?}"),
        };
        assert_eq!(bytes(BigUint::from(0u32)), vec![0]);
        assert_eq!(bytes(BigUint::from(0x7fu32)), vec![0x7f]);
        assert_eq!(bytes(BigUint::from(0x80u32)), vec![0, 0x80]);
        assert_eq!(bytes(BigUint::from(0xffu32)), vec![0, 0xff]);
        assert_eq!(bytes(BigUint::from(0x0100u32)), vec![1, 0]);
        assert_eq!(bytes(BigUint::from(0x8000u32)), vec![0, 0x80, 0]);
        let mut top_bit = vec![0u8; 33];
        top_bit[1] = 0x80;
        assert_eq!(bytes(BigUint::from(1u32) << 255usize), top_bit);
    }
}
