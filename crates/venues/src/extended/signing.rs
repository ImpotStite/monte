//! Extended Exchange SNIP-12 (Starknet) order hashing and Stark ECDSA signing.
//!
//! Matches `x10xchange/rust-crypto-lib-base` and `x10xchange/python_sdk`
//! byte for byte:
//! - Domain: `StarknetDomain("Perpetuals", "v0", "SN_MAIN" | "SN_SEPOLIA", 1)`
//! - Message: `Poseidon("StarkNet Message", domain_hash, public_key, order_hash)`
//! - Amounts: scaled to Stark quantum resolution with `ROUND_UP` on BUY and
//!   fee, `ROUND_DOWN` on SELL; BUY negates `quote_amount`, SELL negates
//!   `base_amount`.
//! - Settlement expiration: `ceil((expiry_epoch_millis / 1000.0)) + 14 days`.
//! - Signature: deterministic RFC 6979 Stark ECDSA over `starknet-curve`.

use crate::signing::hmac;
use monte_core::Side;
use num_bigint::BigUint;
use num_traits::Zero;
use sha2::Sha256;
use starknet_curve::curve_params::{EC_ORDER, GENERATOR};
use starknet_types_core::curve::{AffinePoint, ProjectivePoint};
use starknet_types_core::felt::Felt;
use starknet_types_core::hash::{Poseidon, StarkHash};
use zeroize::Zeroizing;

/// Settlement expiration buffer added to order expiry when hashing (14 days).
pub const SETTLEMENT_EXPIRATION_BUFFER_SECS: u64 = 14 * 24 * 60 * 60;

/// Exclusive upper bound on Stark ECDSA `msg_hash`, `r`, and `s` (`2^251`).
const ELEMENT_UPPER_BOUND: Felt =
    Felt::from_hex_unchecked("0x0800000000000000000000000000000000000000000000000000000000000000");

/// SNIP-12 short-string felt for `"StarkNet Message"`.
const MESSAGE_FELT: Felt = Felt::from_hex_unchecked("0x537461726b4e6574204d657373616765");

/// SNIP-12 type selector for `StarknetDomain`.
const STARKNET_DOMAIN_SELECTOR: Felt =
    Felt::from_hex_unchecked("0x1ff2f602e42168014d405a94f75e8a93d640751d71d16311266e140d8b0a210");

/// SNIP-12 type selector for `Order`.
const ORDER_SELECTOR: Felt =
    Felt::from_hex_unchecked("0x36da8d51815527cabfaa9c982f564c80fa7429616739306036f1f9b608dd112");

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StarknetDomain {
    pub name: &'static str,
    pub version: &'static str,
    pub chain_id: &'static str,
    pub revision: u32,
}

pub const MAINNET_DOMAIN: StarknetDomain = StarknetDomain {
    name: "Perpetuals",
    version: "v0",
    chain_id: "SN_MAIN",
    revision: 1,
};

pub const TESTNET_DOMAIN: StarknetDomain = StarknetDomain {
    name: "Perpetuals",
    version: "v0",
    chain_id: "SN_SEPOLIA",
    revision: 1,
};

/// Parsed Starknet signing keypair.
#[derive(Clone)]
pub struct StarkSigner {
    private_key: Felt,
    public_key: Felt,
}

impl std::fmt::Debug for StarkSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StarkSigner")
            .field("public_key", &self.public_key_hex())
            .finish_non_exhaustive()
    }
}

impl StarkSigner {
    pub fn from_hex(private_key_hex: &str) -> Result<Self, String> {
        let trimmed = private_key_hex.trim();
        let private_key = Felt::from_hex(trimmed)
            .map_err(|err| format!("invalid Stark private key hex: {err}"))?;
        if private_key == Felt::ZERO {
            return Err("Stark private key must be non-zero".to_owned());
        }
        let public_key = ec_mul_generator(&private_key).x();
        Ok(Self {
            private_key,
            public_key,
        })
    }

    pub fn public_key(&self) -> Felt {
        self.public_key
    }

    pub fn public_key_hex(&self) -> String {
        format!("{:#x}", self.public_key)
    }

    pub fn sign_hash(&self, msg_hash: Felt) -> Result<(String, String), String> {
        let k = rfc6979_generate_k(&msg_hash, &self.private_key);
        let (r, s) = stark_ecdsa_sign(&self.private_key, &msg_hash, &k)?;
        Ok((format!("{r:#x}"), format!("{s:#x}")))
    }
}

fn ec_mul_generator(scalar: &Felt) -> AffinePoint {
    let mut acc = ProjectivePoint::identity();
    for bit in scalar.to_bits_be() {
        acc = &acc + &acc;
        if bit {
            acc = &acc + &GENERATOR;
        }
    }
    acc.to_affine().expect("non-zero scalar on Stark curve")
}

/// Deterministic RFC 6979 HMAC-SHA256 ephemeral scalar `k` in `(0, EC_ORDER)`
/// with Starknet's 4-bit right shift for the 252-bit curve order.
fn rfc6979_generate_k(message_hash: &Felt, private_key: &Felt) -> Felt {
    let ec_order = BigUint::from_bytes_be(&EC_ORDER.to_bytes_be());
    let priv_bytes = Zeroizing::new(private_key.to_bytes_be());
    let msg_bytes = message_hash.to_bytes_be();

    let mut v = [0x01u8; 32];
    let mut k = Zeroizing::new([0x00u8; 32]);

    let mut buf = Zeroizing::new(Vec::with_capacity(32 + 1 + 32 + 32));
    buf.extend_from_slice(&v);
    buf.push(0x00);
    buf.extend_from_slice(&*priv_bytes);
    buf.extend_from_slice(&msg_bytes);
    let next = hmac::<Sha256>(&*k, &buf);
    k.copy_from_slice(&next);
    let next = hmac::<Sha256>(&*k, &v);
    v.copy_from_slice(&next);

    buf.clear();
    buf.extend_from_slice(&v);
    buf.push(0x01);
    buf.extend_from_slice(&*priv_bytes);
    buf.extend_from_slice(&msg_bytes);
    let next = hmac::<Sha256>(&*k, &buf);
    k.copy_from_slice(&next);
    let next = hmac::<Sha256>(&*k, &v);
    v.copy_from_slice(&next);

    loop {
        let next = hmac::<Sha256>(&*k, &v);
        v.copy_from_slice(&next);
        let candidate = BigUint::from_bytes_be(&v) >> 4u32;
        if !candidate.is_zero() && candidate < ec_order {
            return biguint_to_felt(&candidate);
        }
        buf.clear();
        buf.extend_from_slice(&v);
        buf.push(0x00);
        let next = hmac::<Sha256>(&*k, &buf);
        k.copy_from_slice(&next);
        let next = hmac::<Sha256>(&*k, &v);
        v.copy_from_slice(&next);
    }
}

fn stark_ecdsa_sign(private_key: &Felt, message: &Felt, k: &Felt) -> Result<(Felt, Felt), String> {
    if *message >= ELEMENT_UPPER_BOUND {
        return Err("Stark ECDSA message hash exceeds 2^251".to_owned());
    }
    if *k == Felt::ZERO {
        return Err("Stark ECDSA ephemeral scalar k is zero".to_owned());
    }
    let r = ec_mul_generator(k).x();
    if r == Felt::ZERO || r >= ELEMENT_UPPER_BOUND {
        return Err("Stark ECDSA r out of range".to_owned());
    }

    let order = BigUint::from_bytes_be(&EC_ORDER.to_bytes_be());
    let k_int = BigUint::from_bytes_be(&k.to_bytes_be());
    let k_inv = k_int.modpow(&(&order - 2u32), &order);
    let r_int = BigUint::from_bytes_be(&r.to_bytes_be());
    let priv_int = BigUint::from_bytes_be(&private_key.to_bytes_be());
    let msg_int = BigUint::from_bytes_be(&message.to_bytes_be());

    let s_int = (((r_int * priv_int) + msg_int) * k_inv) % &order;
    let s = biguint_to_felt(&s_int);
    if s == Felt::ZERO || s >= ELEMENT_UPPER_BOUND {
        return Err("Stark ECDSA s out of range".to_owned());
    }
    Ok((r, s))
}

fn biguint_to_felt(value: &BigUint) -> Felt {
    let raw = value.to_bytes_be();
    let mut padded = [0u8; 32];
    let start = 32 - raw.len();
    padded[start..].copy_from_slice(&raw);
    Felt::from_bytes_be(&padded)
}

/// Parse a Starknet hex felt (with or without `0x`) and compare normalized values.
pub fn parse_felt_hex(hex: &str) -> Result<Felt, String> {
    Felt::from_hex(hex.trim()).map_err(|err| format!("invalid Stark felt hex {hex:?}: {err}"))
}

fn short_string_to_felt(s: &str) -> Result<Felt, String> {
    if !s.is_ascii() || s.len() > 31 {
        return Err(format!("invalid Starknet short string {s:?}"));
    }
    let mut buf = [0u8; 32];
    let start = 32 - s.len();
    buf[start..].copy_from_slice(s.as_bytes());
    Ok(Felt::from_bytes_be(&buf))
}

pub fn hash_domain(domain: &StarknetDomain) -> Result<Felt, String> {
    Ok(Poseidon::hash_array(&[
        STARKNET_DOMAIN_SELECTOR,
        short_string_to_felt(domain.name)?,
        short_string_to_felt(domain.version)?,
        short_string_to_felt(domain.chain_id)?,
        Felt::from(domain.revision),
    ]))
}

/// Parameters for signing an Extended order settlement.
#[derive(Clone, Debug)]
pub struct OrderSettlementInput<'a> {
    pub side: Side,
    /// Quantity in base asset as a decimal string (e.g. `"0.001"`).
    pub qty: &'a str,
    /// Price in quote asset as a decimal string (e.g. `"43445.1"`).
    pub price: &'a str,
    /// Maximum fee rate as a decimal string (e.g. `"0.00055"`).
    pub fee_rate: &'a str,
    pub synthetic_asset_id_hex: &'a str,
    pub synthetic_resolution: u64,
    pub collateral_asset_id_hex: &'a str,
    pub collateral_resolution: u64,
    pub position_id: u32,
    pub nonce: u64,
    /// Order expiration in epoch milliseconds.
    pub expiry_epoch_millis: u64,
    pub domain: &'a StarknetDomain,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedSettlement {
    pub order_hash_dec: String,
    pub sig_r: String,
    pub sig_s: String,
    pub stark_key: String,
    pub collateral_position: String,
    pub stark_base_amount: i64,
    pub stark_quote_amount: i64,
    pub stark_fee_amount: u64,
}

/// Exact non-negative decimal `mantissa * 10^-scale`.
#[derive(Clone, Debug)]
struct ExactDecimal {
    mantissa: BigUint,
    scale: u32,
}

impl ExactDecimal {
    fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim();
        if s.is_empty() || s.starts_with('-') {
            return Err(format!("expected non-negative decimal, got {raw:?}"));
        }
        let s = s.strip_prefix('+').unwrap_or(s);
        let (int_part, frac_part) = match s.split_once('.') {
            Some((a, b)) => (a, b),
            None => (s, ""),
        };
        if int_part.is_empty() && frac_part.is_empty() {
            return Err(format!("empty decimal {raw:?}"));
        }
        if !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(format!("invalid decimal {raw:?}"));
        }
        let digits = format!("{int_part}{frac_part}");
        let mantissa = BigUint::parse_bytes(digits.as_bytes(), 10)
            .ok_or_else(|| format!("failed to parse decimal {raw:?}"))?;
        Ok(Self {
            mantissa,
            scale: frac_part.len() as u32,
        })
    }

    fn mul(&self, other: &Self) -> Self {
        Self {
            mantissa: &self.mantissa * &other.mantissa,
            scale: self.scale + other.scale,
        }
    }

    fn scale_to_u64(&self, resolution: u64, round_up: bool) -> Result<u64, String> {
        let num = &self.mantissa * BigUint::from(resolution);
        let denom = BigUint::from(10u64).pow(self.scale);
        let q = &num / &denom;
        let rem = &num % &denom;
        let rounded = if round_up && !rem.is_zero() {
            q + 1u64
        } else {
            q
        };
        u64::try_from(rounded).map_err(|_| "scaled Stark amount overflows u64".to_owned())
    }
}

/// Compute the SNIP-12 order hash and Stark ECDSA signature for an Extended order.
pub fn sign_order(
    signer: &StarkSigner,
    input: &OrderSettlementInput<'_>,
) -> Result<SignedSettlement, String> {
    let qty = ExactDecimal::parse(input.qty)?;
    let price = ExactDecimal::parse(input.price)?;
    let fee_rate = ExactDecimal::parse(input.fee_rate)?;
    let collateral_human = qty.mul(&price);
    let fee_human = fee_rate.mul(&collateral_human);

    let is_buy = matches!(input.side, Side::Buy);
    let base_abs = qty.scale_to_u64(input.synthetic_resolution, is_buy)?;
    let quote_abs = collateral_human.scale_to_u64(input.collateral_resolution, is_buy)?;
    let fee_amount = fee_human.scale_to_u64(input.collateral_resolution, true)?;

    let base_i64 = i64::try_from(base_abs).map_err(|_| "base_amount overflows i64".to_owned())?;
    let quote_i64 =
        i64::try_from(quote_abs).map_err(|_| "quote_amount overflows i64".to_owned())?;
    let (base_amount, quote_amount) = if is_buy {
        (base_i64, -quote_i64)
    } else {
        (-base_i64, quote_i64)
    };

    // Match Python SDK `calc_settlement_expiration`: ceil(expiry_ms / 1000) + 14 days.
    let expiry_secs_ceil = input.expiry_epoch_millis.div_ceil(1_000);
    let settlement_expiration = expiry_secs_ceil
        .checked_add(SETTLEMENT_EXPIRATION_BUFFER_SECS)
        .ok_or_else(|| "settlement expiration overflows u64".to_owned())?;

    let base_asset_id = parse_felt_hex(input.synthetic_asset_id_hex)?;
    let quote_asset_id = parse_felt_hex(input.collateral_asset_id_hex)?;
    let domain_hash = hash_domain(input.domain)?;

    let struct_hash = Poseidon::hash_array(&[
        ORDER_SELECTOR,
        Felt::from(input.position_id),
        base_asset_id,
        Felt::from(base_amount),
        quote_asset_id,
        Felt::from(quote_amount),
        quote_asset_id,
        Felt::from(fee_amount),
        Felt::from(settlement_expiration),
        Felt::from(input.nonce),
    ]);

    let msg_hash =
        Poseidon::hash_array(&[MESSAGE_FELT, domain_hash, signer.public_key(), struct_hash]);

    let (sig_r, sig_s) = signer.sign_hash(msg_hash)?;
    Ok(SignedSettlement {
        order_hash_dec: msg_hash.to_fixed_hex_string(),
        sig_r,
        sig_s,
        stark_key: signer.public_key_hex(),
        collateral_position: input.position_id.to_string(),
        stark_base_amount: base_amount,
        stark_quote_amount: quote_amount,
        stark_fee_amount: fee_amount,
    })
}

/// Format a `Felt` as a decimal string (matching Extended's default order ID format).
pub fn felt_to_dec_string(felt: Felt) -> String {
    let bytes = felt.to_bytes_be();
    BigUint::from_bytes_be(&bytes).to_str_radix(10)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_PRIV: &str = "0x7a7ff6fd3cab02ccdcd4a572563f5976f8976899b03a39773795a3c486d4986";
    const TEST_PUB: &str = "0x61c5e7e8339b7d56f197f54ea91b776776690e3232313de0f2ecbd0ef76f466";
    const TEST_SYNTHETIC_ID: &str = "0x4254432d3600000000000000000000";
    const TEST_COLLATERAL_ID: &str =
        "0x31857064564ed0ff978e687456963cba09c2c6985d8f9300a1de4962fafa054";
    const FROZEN_NONCE: u64 = 1473459052;

    #[test]
    fn derives_expected_public_key() {
        let signer = StarkSigner::from_hex(TEST_PRIV).unwrap();
        assert_eq!(signer.public_key(), parse_felt_hex(TEST_PUB).unwrap());
    }

    #[test]
    fn matches_python_sdk_sell_order_vector() {
        // Vector from x10xchange/python_sdk tests/signing/order_object/test_limit_order_object.py
        // `test_create_sell_order_with_default_expiration`.
        let signer = StarkSigner::from_hex(TEST_PRIV).unwrap();
        let signed = sign_order(
            &signer,
            &OrderSettlementInput {
                side: Side::Sell,
                qty: "0.00100000",
                price: "43445.11680000",
                fee_rate: "0.00055",
                synthetic_asset_id_hex: TEST_SYNTHETIC_ID,
                synthetic_resolution: 1_000_000,
                collateral_asset_id_hex: TEST_COLLATERAL_ID,
                collateral_resolution: 1_000_000,
                position_id: 10002,
                nonce: FROZEN_NONCE,
                expiry_epoch_millis: 1704420537000,
                domain: &TESTNET_DOMAIN,
            },
        )
        .unwrap();
        assert_eq!(signed.stark_base_amount, -1000);
        assert_eq!(signed.stark_quote_amount, 43445116);
        assert_eq!(signed.stark_fee_amount, 23895);
        assert_eq!(
            felt_to_dec_string(parse_felt_hex(&signed.order_hash_dec).unwrap()),
            "2232188746727335862816603489303653270852715601463961134919314346761104492787"
        );
        assert_eq!(
            parse_felt_hex(&signed.sig_r).unwrap(),
            parse_felt_hex("0x5fce9121830ce5d52ebd67cbe3c26c887c90ea167847a13fcd9941131259632")
                .unwrap()
        );
        assert_eq!(
            parse_felt_hex(&signed.sig_s).unwrap(),
            parse_felt_hex("0x2dce7889bf3180fe5b6a8000694d9caf4ad8700178bf95c386f23f4a94f15f7")
                .unwrap()
        );
    }

    #[test]
    fn matches_python_sdk_buy_order_vector() {
        // Vector from x10xchange/python_sdk tests/signing/order_object/test_limit_order_object.py
        // `test_create_buy_order`.
        let signer = StarkSigner::from_hex(TEST_PRIV).unwrap();
        let signed = sign_order(
            &signer,
            &OrderSettlementInput {
                side: Side::Buy,
                qty: "0.00100000",
                price: "43445.11680000",
                fee_rate: "0.00055",
                synthetic_asset_id_hex: TEST_SYNTHETIC_ID,
                synthetic_resolution: 1_000_000,
                collateral_asset_id_hex: TEST_COLLATERAL_ID,
                collateral_resolution: 1_000_000,
                position_id: 10002,
                nonce: FROZEN_NONCE,
                expiry_epoch_millis: 1705626536861,
                domain: &TESTNET_DOMAIN,
            },
        )
        .unwrap();
        assert_eq!(signed.stark_base_amount, 1000);
        assert_eq!(signed.stark_quote_amount, -43445117);
        assert_eq!(signed.stark_fee_amount, 23895);
        assert_eq!(
            felt_to_dec_string(parse_felt_hex(&signed.order_hash_dec).unwrap()),
            "1907762952461311671923583391607095874251325290575862033081301647075361782959"
        );
        assert_eq!(
            parse_felt_hex(&signed.sig_r).unwrap(),
            parse_felt_hex("0x491ff843ef9e616db627d20cc372a05bcfb7e5dfa85ce0691eab871bf4c783d")
                .unwrap()
        );
        assert_eq!(
            parse_felt_hex(&signed.sig_s).unwrap(),
            parse_felt_hex("0x204ca78c316b29e7d05070ce115fe281422f870409cba03b5163fba455a7c63")
                .unwrap()
        );
    }
}
