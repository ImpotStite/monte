//! Hex quantities, data, and addresses as JSON-RPC carries them.
//!
//! Errors quote the input, which helps with an RPC response or a configured
//! address. Private keys go through [`decode_secret_hex`] instead, whose
//! errors give only the problem and the length: a key one digit short would
//! otherwise be printed nearly whole.

use super::EvmError;
use zeroize::Zeroizing;

/// The digits after an optional `0x`/`0X` prefix.
pub fn hex_body(value: &str) -> &str {
    value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value)
}

/// The digits after a required `0x`/`0X` prefix, as JSON-RPC hex quantities
/// must carry. Rejecting unprefixed strings prevents a decimal number (such as
/// `"100000000000"`) from being silently parsed as hex.
fn prefixed_hex_body<'a>(kind: &str, value: &'a str) -> Result<&'a str, EvmError> {
    let body = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .ok_or_else(|| EvmError::new(format!("invalid {kind} {value}: missing 0x prefix")))?;
    if body.is_empty() || !body.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(EvmError::new(format!("invalid {kind} {value}")));
    }
    Ok(body)
}

pub fn parse_hex_u64(value: &str) -> Result<u64, EvmError> {
    let body = prefixed_hex_body("hex u64", value)?;
    u64::from_str_radix(body, 16)
        .map_err(|error| EvmError::new(format!("invalid hex u64 {value}: {error}")))
}

pub fn parse_hex_u128(value: &str) -> Result<u128, EvmError> {
    let body = prefixed_hex_body("hex u128", value)?;
    u128::from_str_radix(body, 16)
        .map_err(|error| EvmError::new(format!("invalid hex u128 {value}: {error}")))
}

pub fn decode_hex_data(value: &str) -> Result<Vec<u8>, EvmError> {
    let body = hex_body(value);
    if !body.len().is_multiple_of(2) {
        return Err(EvmError::new(format!(
            "hex data must have an even number of digits: {value}"
        )));
    }
    hex::decode(body).map_err(|error| EvmError::new(format!("invalid hex data: {error}")))
}

/// [`decode_hex_data`] for secret input, such as a private key: an error
/// gives the problem and the length, never any of the input. The bytes are
/// erased on drop, and decoded in place: `hex::decode` grows its buffer, which
/// would leave part of the secret in the memory it frees.
pub(crate) fn decode_secret_hex(value: &str) -> Result<Zeroizing<Vec<u8>>, EvmError> {
    let body = hex_body(value);
    if !body.len().is_multiple_of(2) {
        return Err(EvmError::new(format!(
            "hex data must have an even number of digits, got {}",
            body.len()
        )));
    }
    let mut bytes = Zeroizing::new(vec![0u8; body.len() / 2]);
    hex::decode_to_slice(body, &mut bytes).map_err(|error| {
        EvmError::new(match error {
            // The hex crate's own message quotes the offending character.
            hex::FromHexError::InvalidHexCharacter { index, .. } => format!(
                "invalid hex data: a non-hex character at position {index} of {} digits",
                body.len()
            ),
            other => format!("invalid hex data ({} digits): {other}", body.len()),
        })
    })?;
    Ok(bytes)
}

pub fn hex_data(bytes: impl AsRef<[u8]>) -> String {
    let bytes = bytes.as_ref();
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    push_hex_prefixed(&mut out, bytes);
    out
}

/// Append `0x` followed by lowercase hex for `bytes` directly into `out`.
pub(crate) fn push_hex_prefixed(out: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push_str("0x");
    out.reserve(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
}

/// Exactly `N` bytes of hex, such as an address (20) or a hash or topic (32).
pub fn parse_hex_bytes<const N: usize>(value: &str) -> Result<[u8; N], EvmError> {
    let bytes = decode_hex_data(value)?;
    <[u8; N]>::try_from(bytes.as_slice()).map_err(|_| {
        EvmError::new(format!(
            "expected {N} bytes, got {} for {value}",
            bytes.len()
        ))
    })
}

pub fn parse_address(value: &str) -> Result<[u8; 20], EvmError> {
    parse_hex_bytes::<20>(value)
}

pub fn parse_hash32(value: &str) -> Result<[u8; 32], EvmError> {
    parse_hex_bytes::<32>(value)
}

pub fn parse_evm_address(field: &str, value: &str) -> Result<[u8; 20], EvmError> {
    let bytes = decode_hex_data(value)?;
    <[u8; 20]>::try_from(bytes.as_slice()).map_err(|_| {
        EvmError::new(format!(
            "{field} must be a 20-byte EVM address, got {} bytes",
            bytes.len()
        ))
    })
}

/// A `0x`-prefixed, nonzero 20-byte address, as configured contract addresses
/// must be: a missing prefix or the zero account is a config error, not a
/// value to act on.
pub fn parse_contract_address(value: &str) -> Result<[u8; 20], EvmError> {
    if !value.starts_with("0x") {
        return Err(EvmError::new("address needs 0x prefix"));
    }
    let address = parse_address(value)?;
    if address.iter().all(|b| *b == 0) {
        return Err(EvmError::new("expected nonzero 20-byte address"));
    }
    Ok(address)
}

pub fn address_hex(address: &[u8; 20]) -> String {
    hex_data(address)
}

/// An address in EIP-55 mixed-case checksum form, as wallets display it.
pub fn checksum_address_hex(address: &[u8; 20]) -> String {
    use sha3::{Digest, Keccak256};
    let lower = hex::encode(address);
    let hash = Keccak256::digest(lower.as_bytes());
    let mut output = String::with_capacity(42);
    output.push_str("0x");
    for (index, digit) in lower.chars().enumerate() {
        let nibble = (hash[index / 2] >> if index % 2 == 0 { 4 } else { 0 }) & 0x0f;
        output.push(if nibble >= 8 {
            digit.to_ascii_uppercase()
        } else {
            digit
        });
    }
    output
}

pub fn hash_hex(hash: &[u8; 32]) -> String {
    hex_data(hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::signer::EvmLocalSigner;

    /// A well-known test key (Hardhat account 0), never a real one.
    const KEY: &str = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

    /// No error from a malformed key repeats any run of its digits.
    fn assert_no_key_material(message: &str) {
        for window in KEY.as_bytes().windows(8) {
            let digits = std::str::from_utf8(window).unwrap();
            assert!(!message.contains(digits), "{message}");
        }
    }

    #[test]
    fn secret_errors_never_echo_the_input() {
        let short = &KEY[..63];
        let error = decode_secret_hex(short).unwrap_err().to_string();
        assert_eq!(error, "hex data must have an even number of digits, got 63");
        assert_no_key_material(&error);
        assert_no_key_material(
            &decode_secret_hex(&format!("0x{short}"))
                .unwrap_err()
                .to_string(),
        );

        let bad_digit = format!("{}g", &KEY[..63]);
        let error = decode_secret_hex(&bad_digit).unwrap_err().to_string();
        assert!(error.contains("position 63 of 64"), "{error}");
        assert_no_key_material(&error);

        // Every way a key is read goes through it.
        let long = format!("{KEY}00");
        for key in [short, bad_digit.as_str(), long.as_str()] {
            let error = EvmLocalSigner::from_private_key_hex(key).err().unwrap();
            assert_no_key_material(&error.to_string());
            assert_no_key_material(&crate::strategy_key::address(key).unwrap_err());
        }
    }

    /// RPC responses and configured addresses keep the value in the error,
    /// to see what came back.
    #[test]
    fn other_errors_quote_the_value() {
        assert!(
            decode_hex_data("0xabc")
                .unwrap_err()
                .to_string()
                .contains("0xabc")
        );
        assert!(
            parse_hex_u64("0xzz")
                .unwrap_err()
                .to_string()
                .contains("0xzz")
        );
        assert!(
            parse_address("0x1234")
                .unwrap_err()
                .to_string()
                .contains("0x1234")
        );
    }

    #[test]
    fn checksum_address_matches_eip55_vectors() {
        for expected in [
            "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
            "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359",
            "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB",
            "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb",
        ] {
            let address = parse_address(expected).unwrap();
            assert_eq!(checksum_address_hex(&address), expected);
        }
    }

    #[test]
    fn hex_quantities_require_0x_prefix_and_plain_hex_digits() {
        assert_eq!(parse_hex_u64("0x64").unwrap(), 100);
        assert_eq!(parse_hex_u64("0X64").unwrap(), 100);
        assert_eq!(parse_hex_u128("0x174876e800").unwrap(), 100_000_000_000);
        for bad in ["100000000000", "64", "0x", "0x+64", "0x-1", " 0x64"] {
            assert!(parse_hex_u64(bad).is_err(), "expected u64 error for {bad}");
            assert!(
                parse_hex_u128(bad).is_err(),
                "expected u128 error for {bad}"
            );
        }
    }
}
