//! Signing Lighter transactions with an API key: ECDSA over secp256k1, or
//! Schnorr over the ECgFp5 curve, with Poseidon2 over the Goldilocks field,
//! which Lighter deprecates on 15 January 2027. Both sign from nonces
//! prepared in idle time; `ecdsa.rs` covers ECDSA, and the rest is about
//! Schnorr.
//!
//! Field, curve, and hash arithmetic come from `goldilocks-crypto` and
//! `poseidon-hash`, pinned to exact versions. The signing equation and
//! `R = k·G` are written here instead (`sign_hashed_message_fast`, over a
//! precomputed table of multiples of `G` read in constant time), for speed;
//! `fast_signer_matches_goldilocks_crypto_byte_for_byte` holds them to the
//! crate's own `sign_hashed_message`, so a fix there must be carried over
//! here.
//!
//! Nothing outside this module chooses a signature nonce: a Schnorr signature
//! reveals the key to anyone holding a second signature made with the same
//! nonce over another message. Unofficial Lighter signing code that reused
//! nonces leaked API keys in November 2026. So each signature here:
//!
//! - takes a hedged nonce, rejecting zero:
//!   - on the hot path, from a 16-entry idle-refilled pool of precomputed
//!     `(k, encode(k·G))` commitments where `k = SHA3-512(precompute_domain,
//!     key, seed, counter, 32 fresh bytes from the OS) mod n` and `seed` mixes
//!     32 OS random bytes with startup wall-clock nanoseconds and PID (so a
//!     stuck RNG still cannot repeat `k` within a run or across restarts);
//!   - on the fallback path when the pool is empty, `k = SHA3-512(domain, key,
//!     message, 32 fresh bytes from the OS) mod n`;
//! - is refused if its `k` matches one this signer already used. `R = k·G`
//!   repeats exactly when `k` does, since `k` is reduced below the group
//!   order, so this needs no curve arithmetic of its own: computing `R` for
//!   the check doubled what the signature itself spent on it.
//!
//! A signature is not verified before it is sent: verifying cost twice the
//! signature, and the venue refuses one that does not verify
//! (`INVALID_SIGNATURE`), which stops the venue.
//!
//! The official signer (`lighter-go`, through `poseidon_crypto`) draws `k`
//! uniformly from Go's `crypto/rand`; the venue cannot tell the two apart.

mod ecdsa;
pub(super) mod refill;

use ecdsa::{EcdsaCommitment, EcdsaNonce, EcdsaSigner};
use goldilocks_crypto::{AffinePoint, Fp5Element, Goldilocks, Point, ScalarField};
use num_bigint::BigUint;
use poseidon_hash::hash_to_quintic_extension;
use sha3::{Digest, Keccak256, Sha3_256, Sha3_512};
use std::collections::{HashSet, VecDeque};
use std::sync::OnceLock;
use subtle::{Choice, ConditionallySelectable, ConstantTimeEq};
use zeroize::Zeroize;

/// Separates these nonces from any other use of the key's hash.
const NONCE_DOMAIN: &[u8] = b"monte/lighter/schnorr-nonce/v1";
/// Separates a nonce's fingerprint from any other hash of it.
const FINGERPRINT_DOMAIN: &[u8] = b"monte/lighter/nonce-fingerprint/v1";
/// The ECgFp5 group order `n`, big-endian hex.
const ORDER_HEX: &str =
    "7ffffffd800000077ffffff1000000167fffffe6cfb80639e8885c39d724a09ce80fd996948bffe1";
/// How many nonces a Schnorr key's repeat check remembers: a day of the busiest
/// strategy, at a few megabytes.
const NONCES_REMEMBERED: usize = 1_000_000;

/// Hex digits of an ECDSA private key.
const ECDSA_KEY_DIGITS: usize = 64;
/// Separates an ECDSA API key's address from the key's Ethereum address.
const ECDSA_ADDRESS_DOMAIN: &[u8] = b"LIGHTER_L2_ECDSA_V1";

/// Bytes of a scalar, field element, or hashed message.
pub(crate) const ELEMENT_BYTES: usize = 40;
pub(crate) const SIGNATURE_BYTES: usize = 80;
/// Positive multiples `1..=64` per 7-bit window in signed radix-128 recoding
/// (`46 * 64 = 2,944` affine points of 80 bytes, ~230 KiB).
const WINDOW_BITS: usize = 7;
const WINDOW_ROWS: usize = 319_usize.div_ceil(WINDOW_BITS);
const WINDOW_MULTIPLES: usize = 1 << (WINDOW_BITS - 1);

/// Precomputed fixed-base table for the ECgFp5 generator `G`:
/// `table[row * 64 + (d - 1)] = d * 2^(7 * row) * G`
/// for `row in 0..46` and `d in 1..=64`.
///
/// Built once with Montgomery batch inversion (1 field inversion total) so
/// every Schnorr commitment `R = k·G` needs 46 `add_affine` calls and no
/// point doublings.
fn generator_table() -> &'static [AffinePoint] {
    static TABLE: OnceLock<Box<[AffinePoint]>> = OnceLock::new();
    TABLE.get_or_init(|| {
        let total = WINDOW_ROWS * WINDOW_MULTIPLES;
        let mut projective = Vec::with_capacity(total);
        let mut base = Point::generator();
        for row in 0..WINDOW_ROWS {
            let mut acc = base;
            projective.push(acc);
            for _ in 1..WINDOW_MULTIPLES {
                acc = acc.add(&base);
                projective.push(acc);
            }
            if row + 1 < WINDOW_ROWS {
                // Next 7-bit window: `2^7 * base`.
                base = acc.double();
            }
        }
        batch_to_affine(&projective).into_boxed_slice()
    })
}

/// Reduce each Goldilocks limb of `value` to `[0, p - 1]`. `poseidon-hash`
/// allows lazy limbs up to `2^64 - 1`, which can otherwise leak into raw
/// `to_bytes_le()` encodings.
fn canonicalize_fp5(value: Fp5Element) -> Fp5Element {
    Fp5Element([
        Goldilocks::from_canonical_u64(value.0[0].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[1].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[2].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[3].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[4].to_canonical_u64()),
    ])
}

/// Convert projective ECgFp5 points to affine coordinates with a single
/// `Fp5Element::inverse` via Montgomery's trick.
fn batch_to_affine(points: &[Point]) -> Vec<AffinePoint> {
    let n = points.len();
    if n == 0 {
        return Vec::new();
    }
    let mut zt = Vec::with_capacity(n);
    let mut prefix = Vec::with_capacity(n);
    let mut acc = Fp5Element::one();
    for p in points {
        let prod = p.z.mul(&p.t);
        zt.push(prod);
        acc = acc.mul(&prod);
        prefix.push(acc);
    }
    let mut inv_acc = acc.inverse();
    let mut affine = vec![AffinePoint::neutral(); n];
    for i in (0..n).rev() {
        let inv_zt = if i > 0 {
            inv_acc.mul(&prefix[i - 1])
        } else {
            inv_acc
        };
        inv_acc = inv_acc.mul(&zt[i]);
        let p = &points[i];
        affine[i] = AffinePoint {
            x: canonicalize_fp5(p.x.mul(&p.t).mul(&inv_zt)),
            u: canonicalize_fp5(p.u.mul(&p.z).mul(&inv_zt)),
        };
    }
    affine
}

/// One table row's entry `|digit|·2^(7·row)·G`, negated when `digit`
/// is negative, or the neutral point (affine `(0, 0)`) when `digit` is zero.
///
/// Reads all 64 entries of the row and keeps one with constant-time
/// selects, so which memory is read, and which branches run, do not depend
/// on `digit`: a secret-indexed read of this table would show the nonce's
/// digits to anyone timing the cache, and a few bits of each nonce suffice
/// to recover the key from enough signatures.
fn lookup_signed(row: &[AffinePoint], digit: i32) -> AffinePoint {
    let negative = (digit >> 31) as u32; // all ones when negative
    let magnitude = ((digit as u32) ^ negative).wrapping_sub(negative);
    let mut x = [0u64; 5];
    let mut u = [0u64; 5];
    for (index, entry) in row.iter().enumerate() {
        let hit = magnitude.ct_eq(&(index as u32 + 1));
        for limb in 0..5 {
            x[limb].conditional_assign(&entry.x.0[limb].0, hit);
            u[limb].conditional_assign(&entry.u.0[limb].0, hit);
        }
    }
    let mut point = AffinePoint {
        x: Fp5Element(x.map(Goldilocks)),
        u: Fp5Element(u.map(Goldilocks)),
    };
    let negated = point.u.neg();
    let negate = Choice::from((negative & 1) as u8);
    for limb in 0..5 {
        point.u.0[limb]
            .0
            .conditional_assign(&negated.0[limb].0, negate);
    }
    point
}

/// Compute `scalar * G` for a canonical little-endian scalar (`< n < 2^319`)
/// using 7-bit signed window recoding over [`generator_table`].
///
/// Every window costs the same: digits are recoded without branches, each is
/// looked up with [`lookup_signed`], and a zero digit still adds (the
/// neutral point) rather than being skipped. The scalar is a nonce or the
/// private key, so none of this may depend on its value.
fn mul_generator(scalar_le: &[u8; ELEMENT_BYTES]) -> Point {
    // A top byte above 0x7f would leave a carry past the last row and give
    // a wrong point, which the venue would refuse as `INVALID_SIGNATURE`.
    assert!(
        scalar_le[ELEMENT_BYTES - 1] <= 0x7f,
        "mul_generator needs a canonical scalar"
    );
    const MASK: u32 = (1 << WINDOW_BITS) - 1;
    const HALF: i32 = 1 << (WINDOW_BITS - 1);
    let table = generator_table();
    let mut acc = Point::neutral();
    let mut carry = 0i32;
    for row_index in 0..WINDOW_ROWS {
        let bit_pos = row_index * WINDOW_BITS;
        let byte_idx = bit_pos / 8;
        let bit_off = bit_pos % 8;
        let mut word = u32::from(scalar_le[byte_idx]);
        if byte_idx + 1 < ELEMENT_BYTES {
            word |= u32::from(scalar_le[byte_idx + 1]) << 8;
        }
        let val = ((word >> bit_off) & MASK) as i32 + carry;
        // `val` is in `0..=128`; digits above 64 become `val - 128` with a
        // carry into the next window. `64 - val` is negative exactly then.
        carry = ((HALF - val) >> 31) & 1;
        let digit = val - (carry << WINDOW_BITS);
        let row = &table[row_index * WINDOW_MULTIPLES..][..WINDOW_MULTIPLES];
        acc = acc.add_affine(&lookup_signed(row, digit));
    }
    assert_eq!(carry, 0, "a canonical scalar leaves no final carry");
    acc
}

/// Reduce a 5-limb canonical `Fp5Element` modulo the group order `n` into a
/// `ScalarField` without heap allocations or `BigUint` division.
///
/// Matches `ScalarField::from_fp5_element` bit-for-bit: each canonical
/// Goldilocks limb is `< 2^64`, so the 320-bit value is `< 2^320 < 3 * n`,
/// meaning at most two 5-limb subtractions of `ScalarField::N` reduce it into
/// `[0, n)`.
fn fp5_to_scalar(e_fp5: &Fp5Element) -> ScalarField {
    let mut limbs = [
        e_fp5.0[0].to_canonical_u64(),
        e_fp5.0[1].to_canonical_u64(),
        e_fp5.0[2].to_canonical_u64(),
        e_fp5.0[3].to_canonical_u64(),
        e_fp5.0[4].to_canonical_u64(),
    ];
    for _ in 0..2 {
        let mut diff = [0u64; 5];
        let mut borrow = 0u64;
        for i in 0..5 {
            let (d1, b1) = limbs[i].overflowing_sub(ScalarField::N.0[i]);
            let (d2, b2) = d1.overflowing_sub(borrow);
            diff[i] = d2;
            borrow = u64::from(b1) + u64::from(b2);
        }
        if borrow == 0 {
            limbs = diff;
        }
    }
    ScalarField(limbs)
}

/// Complete a Schnorr signature given a pre-encoded commitment `r_encoded =
/// encode(nonce · G)` and the corresponding canonical `nonce`.
fn sign_with_commitment(
    secret: &[u8; ELEMENT_BYTES],
    hashed_message_fp5: &[u8; ELEMENT_BYTES],
    nonce: &[u8; ELEMENT_BYTES],
    r_encoded: Fp5Element,
) -> Result<[u8; SIGNATURE_BYTES], String> {
    let mut private_scalar = ScalarField::from_bytes_le(secret)
        .map_err(|error| format!("cannot parse the Lighter private key: {error}"))?;
    let mut nonce_scalar = ScalarField::from_bytes_le(nonce)
        .map_err(|error| format!("cannot parse Lighter nonce scalar: {error}"))?;
    let message_fp5 = Fp5Element::from_bytes_le(hashed_message_fp5)
        .map_err(|error| format!("cannot parse Lighter message hash: {error}"))?;

    let mut pre_image = [Goldilocks::zero(); 10];
    pre_image[..5].copy_from_slice(&r_encoded.0);
    pre_image[5..].copy_from_slice(&message_fp5.0);
    let e_fp5 = hash_to_quintic_extension(&pre_image);
    let e_scalar = fp5_to_scalar(&e_fp5);

    let mut e_times_private = e_scalar.mul(&private_scalar);
    let s = nonce_scalar.sub(e_times_private);
    nonce_scalar.zeroize();
    private_scalar.zeroize();
    e_times_private.zeroize();

    let mut signature = [0u8; SIGNATURE_BYTES];
    signature[..ELEMENT_BYTES].copy_from_slice(&s.to_bytes_le());
    signature[ELEMENT_BYTES..].copy_from_slice(&e_scalar.to_bytes_le());
    Ok(signature)
}

/// Schnorr signature over a pre-hashed 40-byte Poseidon2 message, identical
/// byte-for-byte to `goldilocks_crypto::sign_hashed_message` but using
/// [`mul_generator`] for `R = k·G`.
fn sign_hashed_message_fast(
    secret: &[u8; ELEMENT_BYTES],
    hashed_message_fp5: &[u8; ELEMENT_BYTES],
    nonce: &[u8; ELEMENT_BYTES],
) -> Result<[u8; SIGNATURE_BYTES], String> {
    let r_encoded = canonicalize_fp5(mul_generator(nonce).encode());
    sign_with_commitment(secret, hashed_message_fp5, nonce, r_encoded)
}

fn order() -> &'static BigUint {
    static ORDER: OnceLock<BigUint> = OnceLock::new();
    ORDER.get_or_init(|| {
        BigUint::parse_bytes(ORDER_HEX.as_bytes(), 16).expect("the group order is valid hex")
    })
}

/// A little-endian scalar's value, if it is canonical (below `n`).
fn canonical_scalar(bytes: &[u8]) -> Option<BigUint> {
    let value = BigUint::from_bytes_le(bytes);
    (value < *order()).then_some(value)
}

fn scalar_bytes(value: &BigUint) -> [u8; ELEMENT_BYTES] {
    let mut bytes = [0u8; ELEMENT_BYTES];
    let le = value.to_bytes_le();
    bytes[..le.len()].copy_from_slice(&le);
    bytes
}

/// How many signatures' nonce work each key keeps ready, refilled in idle
/// time, matching `MAX_IN_FLIGHT_TXS`.
pub(crate) const PRECOMPUTE_POOL_SIZE: usize = 16;

/// Separates precomputed counter-hedged nonces from message-hedged nonces.
const PRECOMPUTE_NONCE_DOMAIN: &[u8] = b"monte/lighter/precomputed-schnorr-nonce/v1";

type SchnorrNonce = Box<zeroize::Zeroizing<[u8; ELEMENT_BYTES]>>;

/// A single-use nonce whose curve arithmetic is still to do.
pub(super) enum Nonce {
    Ecdsa(EcdsaNonce),
    Schnorr(SchnorrNonce),
}

/// The part of one signature that does not depend on its message.
pub(super) enum PrecomputedCommitment {
    Ecdsa(EcdsaCommitment),
    Schnorr(SchnorrCommitment),
}

impl PrecomputedCommitment {
    fn compute(nonce: Nonce) -> Self {
        match nonce {
            Nonce::Ecdsa(nonce) => Self::Ecdsa(EcdsaCommitment::compute(nonce)),
            Nonce::Schnorr(nonce) => Self::Schnorr(SchnorrCommitment::compute(nonce)),
        }
    }
}

pub(super) struct SchnorrCommitment {
    nonce: SchnorrNonce,
    r_encoded: Fp5Element,
}

impl SchnorrCommitment {
    fn compute(nonce: SchnorrNonce) -> Self {
        let r_encoded = canonicalize_fp5(mul_generator(&nonce).encode());
        Self { nonce, r_encoded }
    }
}

/// What makes each precomputed nonce distinct: a seed drawn at startup, a
/// counter, and fresh bytes from the OS. The seed mixes OS randomness with the
/// clock and PID, so even an OS repeating its bytes repeats no nonce.
struct NonceSource {
    seed: [u8; 32],
    counter: u64,
}

impl Drop for NonceSource {
    fn drop(&mut self) {
        self.seed.zeroize();
    }
}

impl NonceSource {
    fn new() -> Result<Self, String> {
        let mut raw_seed = [0u8; 32];
        getrandom::fill(&mut raw_seed)
            .map_err(|error| format!("no randomness from the OS to seed signer: {error}"))?;
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut hasher = Sha3_256::new();
        hasher.update(b"monte/lighter/precompute-seed/v1");
        hasher.update(raw_seed);
        hasher.update(now_ns.to_le_bytes());
        hasher.update(std::process::id().to_le_bytes());
        raw_seed.zeroize();
        Ok(Self {
            seed: hasher.finalize().into(),
            counter: 0,
        })
    }

    /// Hash the seed, the next counter, and fresh bytes into a nonce's digest.
    fn add_to(&mut self, hasher: &mut impl Digest) -> Result<(), String> {
        let mut fresh = [0u8; 32];
        getrandom::fill(&mut fresh)
            .map_err(|error| format!("no randomness from the OS to precompute with: {error}"))?;
        hasher.update(self.seed);
        hasher.update(self.counter.to_le_bytes());
        hasher.update(fresh);
        self.counter = self.counter.wrapping_add(1);
        fresh.zeroize();
        Ok(())
    }
}

/// A fingerprint of every recent nonce `k`, to refuse a repeat: a hash, so
/// the nonces themselves are not kept.
struct SpentNonces {
    seen: HashSet<[u8; 16]>,
    order: VecDeque<[u8; 16]>,
    /// How many nonces to remember.
    limit: usize,
}

impl SpentNonces {
    /// Remember `limit` nonces, allocating as they arrive.
    fn growing(limit: usize) -> Self {
        Self {
            seen: HashSet::new(),
            order: VecDeque::new(),
            limit,
        }
    }

    /// Remember `limit` nonces, allocating now. Each holds one entry over the
    /// limit before it evicts. The set gets twice that, since with less room
    /// it reallocates, rather than cleaning up in place, after many evictions.
    fn preallocated(limit: usize) -> Self {
        Self {
            seen: HashSet::with_capacity(2 * (limit + 1)),
            order: VecDeque::with_capacity(limit + 1),
            limit,
        }
    }

    /// Record nonce `k`, refusing one already used.
    fn remember(&mut self, nonce: &[u8]) -> Result<(), String> {
        let key = nonce_fingerprint(nonce);
        if !self.seen.insert(key) {
            return Err(
                "a Lighter signature nonce repeated; refusing to sign, since two signatures \
                 with one nonce reveal the API key"
                    .to_owned(),
            );
        }
        self.order.push_back(key);
        if self.order.len() > self.limit
            && let Some(oldest) = self.order.pop_front()
        {
            self.seen.remove(&oldest);
        }
        Ok(())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.seen.len()
    }
}

/// One API key, signing as the exchange verifies. As in Lighter's SDKs, the
/// private key's length tells its kind: 32 bytes for ECDSA, 40 for Schnorr.
pub(crate) enum LighterSigner {
    Ecdsa(EcdsaSigner),
    Schnorr(SchnorrSigner),
}

impl std::fmt::Debug for LighterSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LighterSigner")
            .field("public", &self.public_key_hex())
            .finish_non_exhaustive()
    }
}

impl LighterSigner {
    /// The key from its hex, as Lighter's SDKs print it, with or without `0x`.
    pub(crate) fn new(private_key_hex: &str) -> Result<Self, String> {
        let digits = private_key_hex.trim();
        let digits = digits.strip_prefix("0x").unwrap_or(digits);
        if digits.len() != ECDSA_KEY_DIGITS {
            return SchnorrSigner::new(digits).map(Self::Schnorr);
        }
        EcdsaSigner::new(digits).map(Self::Ecdsa)
    }

    /// The key as the venue lists it (`apikeys`), lowercase hex without `0x`:
    /// a Schnorr key's public key, but an address derived from an ECDSA one.
    pub(crate) fn public_key_hex(&self) -> String {
        match self {
            Self::Ecdsa(key) => {
                let hash = Keccak256::new()
                    .chain_update(ECDSA_ADDRESS_DOMAIN)
                    .chain_update(key.public_key())
                    .finalize();
                hex::encode(&hash[12..])
            }
            Self::Schnorr(key) => key.public_key_hex(),
        }
    }

    /// Whether the precomputed pool has room for another entry.
    pub(crate) fn needs_precompute(&self) -> bool {
        match self {
            Self::Ecdsa(key) => key.needs_precompute(),
            Self::Schnorr(key) => key.needs_precompute(),
        }
    }

    /// Precompute one entry into the pool. Returns `Ok(false)` if it is
    /// already full.
    pub(crate) fn precompute_one(&mut self) -> Result<bool, String> {
        if !self.needs_precompute() {
            return Ok(false);
        }
        let nonce = self.next_precompute_nonce()?;
        self.install(PrecomputedCommitment::compute(nonce));
        Ok(true)
    }

    fn next_precompute_nonce(&mut self) -> Result<Nonce, String> {
        match self {
            Self::Ecdsa(key) => key.next_precompute_nonce().map(Nonce::Ecdsa),
            Self::Schnorr(key) => key.next_precompute_nonce().map(Nonce::Schnorr),
        }
    }

    /// Add an entry computed from this key's own nonce.
    pub(super) fn install(&mut self, item: PrecomputedCommitment) {
        match (self, item) {
            (Self::Ecdsa(key), PrecomputedCommitment::Ecdsa(item)) => key.install(item),
            (Self::Schnorr(key), PrecomputedCommitment::Schnorr(item)) => key.install(item),
            _ => unreachable!("a precomputed signature for another kind of key"),
        }
    }

    /// Sign a transaction's 40-byte message hash. An error is fatal.
    pub(crate) fn sign(&mut self, message: &[u8; ELEMENT_BYTES]) -> Result<Vec<u8>, String> {
        match self {
            Self::Ecdsa(key) => Ok(key.sign(message).into()),
            Self::Schnorr(key) => key.sign(message).map(Vec::from),
        }
    }
}

/// An ECgFp5 Schnorr key, which Lighter deprecates on 15 January 2027.
pub(crate) struct SchnorrSigner {
    /// The private key: a canonical, non-zero scalar, little-endian.
    secret: [u8; ELEMENT_BYTES],
    public: [u8; ELEMENT_BYTES],
    spent: SpentNonces,
    /// Precomputed `(k, encode(k·G))` commitments refilled during idle time so
    /// hot-path signing skips `mul_generator`.
    precomputed: VecDeque<SchnorrCommitment>,
    source: NonceSource,
}

impl Drop for SchnorrSigner {
    fn drop(&mut self) {
        self.secret.zeroize();
        self.precomputed.clear();
    }
}

impl SchnorrSigner {
    /// The key from its hex, as Lighter's SDKs print it: 40 bytes,
    /// little-endian, with or without `0x`.
    pub(crate) fn new(private_key_hex: &str) -> Result<Self, String> {
        let digits = private_key_hex.trim();
        let digits = digits.strip_prefix("0x").unwrap_or(digits);
        let mut decoded =
            hex::decode(digits).map_err(|_| "the Lighter API private key is not hex".to_owned())?;
        if decoded.len() != ELEMENT_BYTES {
            let length = decoded.len();
            decoded.zeroize();
            return Err(format!(
                "the Lighter API private key is {length} bytes, not 32 (ECDSA) or 40 (Schnorr)"
            ));
        }
        let mut secret = [0u8; ELEMENT_BYTES];
        secret.copy_from_slice(&decoded);
        decoded.zeroize();
        let valid = canonical_scalar(&secret).is_some_and(|value| value != BigUint::ZERO);
        if !valid {
            secret.zeroize();
            return Err("the Lighter API private key is not a valid scalar".to_owned());
        }
        // Warms the fixed-base generator table at startup so the first live
        // order pays no table-build latency.
        let public = canonicalize_fp5(mul_generator(&secret).encode()).to_bytes_le();
        Ok(Self {
            secret,
            public,
            spent: SpentNonces::growing(NONCES_REMEMBERED),
            precomputed: VecDeque::with_capacity(PRECOMPUTE_POOL_SIZE),
            source: NonceSource::new()?,
        })
    }

    /// The public key as the venue lists it (`apikeys`): lowercase hex,
    /// without `0x`.
    pub(crate) fn public_key_hex(&self) -> String {
        hex::encode(self.public)
    }

    /// Whether the precomputed commitment pool has room for another entry.
    pub(crate) fn needs_precompute(&self) -> bool {
        self.precomputed.len() < PRECOMPUTE_POOL_SIZE
    }

    pub(super) fn install(&mut self, item: SchnorrCommitment) {
        debug_assert!(self.needs_precompute());
        self.precomputed.push_back(item);
    }

    /// `SHA3-512(precompute_domain, key, seed, counter, fresh) mod n`:
    /// canonical and non-zero, distinct across calls even if OS randomness
    /// repeats.
    fn next_precompute_nonce(&mut self) -> Result<SchnorrNonce, String> {
        let mut hasher = Sha3_512::new();
        hasher.update(PRECOMPUTE_NONCE_DOMAIN);
        hasher.update(self.secret);
        self.source.add_to(&mut hasher)?;
        let nonce = reduce_nonce_digest(&mut hasher.finalize())?;
        Ok(Box::new(zeroize::Zeroizing::new(nonce)))
    }

    /// Sign a transaction's 40-byte message hash. An error is fatal: the OS
    /// gave no randomness, or a nonce repeated.
    pub(crate) fn sign(
        &mut self,
        message: &[u8; ELEMENT_BYTES],
    ) -> Result<[u8; SIGNATURE_BYTES], String> {
        if let Some(commitment) = self.precomputed.pop_front() {
            self.spent.remember(commitment.nonce.as_slice())?;
            return sign_with_commitment(
                &self.secret,
                message,
                &commitment.nonce,
                commitment.r_encoded,
            );
        }
        let mut fresh = [0u8; 32];
        getrandom::fill(&mut fresh)
            .map_err(|error| format!("no randomness from the OS to sign with: {error}"))?;
        let signature = self.sign_with_fresh_bytes(message, &fresh);
        fresh.zeroize();
        signature
    }

    /// [`Self::sign`] with its fresh bytes given: tests use it to show that
    /// even repeated randomness never repeats a nonce over two messages.
    fn sign_with_fresh_bytes(
        &mut self,
        message: &[u8; ELEMENT_BYTES],
        fresh: &[u8; 32],
    ) -> Result<[u8; SIGNATURE_BYTES], String> {
        let mut nonce = hedged_nonce(&self.secret, message, fresh)?;
        if let Err(error) = self.spent.remember(&nonce) {
            nonce.zeroize();
            return Err(error);
        }
        // The one place a nonce reaches the arithmetic.
        let signed = sign_hashed_message_fast(&self.secret, message, &nonce);
        nonce.zeroize();
        signed
    }
}

/// The first 16 bytes of `SHA3-256(domain, k)`. Two different nonces share
/// one with probability 2^-128, which would only refuse a signature.
fn nonce_fingerprint(nonce: &[u8]) -> [u8; 16] {
    let mut hasher = Sha3_256::new();
    hasher.update(FINGERPRINT_DOMAIN);
    hasher.update(nonce);
    let mut digest = hasher.finalize();
    let mut fingerprint = [0u8; 16];
    fingerprint.copy_from_slice(&digest[..16]);
    digest.as_mut_slice().zeroize();
    fingerprint
}

/// `SHA3-512(domain, key, message, fresh) mod n`: canonical and non-zero.
/// Reducing 512 bits modulo the 319-bit order leaves no measurable bias.
fn hedged_nonce(
    secret: &[u8; ELEMENT_BYTES],
    message: &[u8; ELEMENT_BYTES],
    fresh: &[u8; 32],
) -> Result<[u8; ELEMENT_BYTES], String> {
    let mut hasher = Sha3_512::new();
    hasher.update(NONCE_DOMAIN);
    hasher.update(secret);
    hasher.update(message);
    hasher.update(fresh);
    reduce_nonce_digest(&mut hasher.finalize())
}

fn reduce_nonce_digest(digest: &mut [u8]) -> Result<[u8; ELEMENT_BYTES], String> {
    let value = BigUint::from_bytes_le(digest) % order();
    digest.zeroize();
    if value == BigUint::ZERO {
        return Err("the Lighter signature nonce came out zero".to_owned());
    }
    Ok(scalar_bytes(&value))
}

/// Whether `signature` signs `message` for `public`, as the venue checks it:
/// both halves canonical, and `e = H(s·G + e·pk, m)`. Tests check our
/// signatures with it; nothing verifies them before they are sent.
#[cfg(test)]
pub(crate) fn verify(
    public: &[u8; ELEMENT_BYTES],
    message: &[u8; ELEMENT_BYTES],
    signature: &[u8; SIGNATURE_BYTES],
) -> bool {
    let (s, e) = signature.split_at(ELEMENT_BYTES);
    canonical_scalar(s).is_some()
        && canonical_scalar(e).is_some()
        && matches!(
            goldilocks_crypto::verify_signature(signature, message, public),
            Ok(true)
        )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A key the official signer generated for these tests (`GenerateAPIKey`
    /// in the `lighter-sdk` 1.2.0 shared library). It is registered nowhere.
    pub(crate) const TEST_KEY: &str =
        "0x81209612dbbed60bd97e24ca1b1d9a03bb5859c12f8f0e2a955b672534d2f6aef9c90cadd5e7c071";
    /// The public key the official signer printed for it.
    pub(crate) const TEST_PUBLIC_KEY: &str =
        "bb016b3f98872c2db007eec1448c8397be056570d465c77a67f592e34ac9c7b93ca5334b8c7100c9";

    fn message(seed: u8) -> [u8; ELEMENT_BYTES] {
        // Small limbs, so every element is canonical.
        let mut message = [0u8; ELEMENT_BYTES];
        for (index, byte) in message.iter_mut().enumerate() {
            if index % 8 < 7 {
                *byte = seed.wrapping_mul(31).wrapping_add(index as u8);
            }
        }
        message
    }

    #[test]
    fn the_public_key_matches_the_official_signer() {
        let signer = LighterSigner::new(TEST_KEY).unwrap();
        assert_eq!(signer.public_key_hex(), TEST_PUBLIC_KEY);
        assert!(
            !format!("{signer:?}").contains("8120961"),
            "Debug prints the key"
        );
    }

    #[test]
    fn a_key_that_is_not_a_scalar_is_refused() {
        for key in ["0x00", &"00".repeat(40), &"ff".repeat(40), "zz"] {
            assert!(LighterSigner::new(key).is_err(), "{key}");
        }
    }

    /// The address in Lighter's docs for private key 1.
    #[test]
    fn an_ecdsa_key_is_listed_by_its_address() {
        let signer = LighterSigner::new(&format!("{:064x}", 1)).unwrap();
        assert_eq!(
            signer.public_key_hex(),
            "c7cddbf948d1f78144306ac73f197482fe035c2a"
        );
    }

    /// The nonce is fresh per signature: one message signed twice gives two
    /// different signatures, and both verify.
    #[test]
    fn signing_one_message_twice_gives_two_valid_signatures() {
        let mut signer = SchnorrSigner::new(TEST_KEY).unwrap();
        let public = signer.public;
        let one = message(1);
        let first = signer.sign(&one).unwrap();
        let second = signer.sign(&one).unwrap();
        assert_ne!(first, second);
        assert!(verify(&public, &one, &first));
        assert!(verify(&public, &one, &second));
        let mut tampered = first;
        tampered[0] ^= 1;
        assert!(!verify(&public, &one, &tampered));
        assert!(!verify(&public, &message(2), &first));
    }

    /// No commitment repeats over many signatures, and every signature
    /// verifies. A repeat would give away the key: two signatures over
    /// different messages with one nonce give `x = (s2 - s1) / (e1 - e2)`.
    #[test]
    fn commitments_never_repeat() {
        let mut signer = SchnorrSigner::new(TEST_KEY).unwrap();
        let public = signer.public;
        let mut seen = HashSet::new();
        for index in 0..300u32 {
            let message = message((index % 3) as u8);
            let signature = signer.sign(&message).unwrap();
            assert!(verify(&public, &message, &signature));
            // `R = s·G + e·pk`, recovered from the signature itself.
            let s = ScalarField::from_bytes_le(&signature[..40]).unwrap();
            let e = ScalarField::from_bytes_le(&signature[40..]).unwrap();
            let pk =
                Point::decode(&poseidon_hash::Fp5Element::from_bytes_le(&public).unwrap()).unwrap();
            let r = Point::generator()
                .mul(&s)
                .add(&pk.mul(&e))
                .encode()
                .to_bytes_le();
            assert!(seen.insert(r), "commitment repeated at signature {index}");
        }
        assert_eq!(signer.spent.len(), 300);
    }

    /// Even if the OS returned the same bytes every time, two messages get two
    /// nonces; the same message with the same bytes would get the same nonce,
    /// and the signer refuses to make that second signature.
    #[test]
    fn repeated_randomness_never_repeats_a_nonce_over_two_messages() {
        let mut signer = SchnorrSigner::new(TEST_KEY).unwrap();
        let stuck = [7u8; 32];
        let a = hedged_nonce(&signer.secret, &message(1), &stuck).unwrap();
        let b = hedged_nonce(&signer.secret, &message(2), &stuck).unwrap();
        assert_ne!(a, b);
        signer.sign_with_fresh_bytes(&message(1), &stuck).unwrap();
        signer.sign_with_fresh_bytes(&message(2), &stuck).unwrap();
        let error = signer
            .sign_with_fresh_bytes(&message(1), &stuck)
            .unwrap_err();
        assert!(error.contains("nonce repeated"), "{error}");
    }

    #[test]
    fn mul_generator_matches_point_mul_on_edge_cases_and_nonces() {
        let mut cases: Vec<[u8; ELEMENT_BYTES]> = Vec::new();
        for small in [0u64, 1, 2, 127, 128, 129, 255, 256, 257, 0xffff, 0x1_0000] {
            let mut bytes = [0u8; ELEMENT_BYTES];
            bytes[..8].copy_from_slice(&small.to_le_bytes());
            cases.push(bytes);
        }
        // Carry cascade across all lower bytes, top byte 0x7e (< 0x7f).
        let mut cascade = [0xffu8; ELEMENT_BYTES];
        cascade[ELEMENT_BYTES - 1] = 0x7e;
        cases.push(cascade);
        // Maximum canonical scalar: n - 1.
        cases.push(scalar_bytes(&(order() - 1u32)));
        // Nonces produced by hedged_nonce.
        let signer = SchnorrSigner::new(TEST_KEY).unwrap();
        for i in 0..32u8 {
            let fresh = [i.wrapping_mul(17); 32];
            cases.push(hedged_nonce(&signer.secret, &message(i), &fresh).unwrap());
        }

        let g = Point::generator();
        for scalar_bytes in cases {
            let scalar = ScalarField::from_bytes_le(&scalar_bytes).unwrap();
            let expected = canonicalize_fp5(g.mul(&scalar).encode()).to_bytes_le();
            let actual = canonicalize_fp5(mul_generator(&scalar_bytes).encode()).to_bytes_le();
            assert_eq!(actual, expected, "mismatch for scalar {scalar_bytes:02x?}");
        }
    }

    #[test]
    fn fast_signer_matches_goldilocks_crypto_byte_for_byte() {
        let signer = SchnorrSigner::new(TEST_KEY).unwrap();
        for i in 0..20u8 {
            let msg = message(i);
            let fresh = [i.wrapping_add(3); 32];
            let nonce = hedged_nonce(&signer.secret, &msg, &fresh).unwrap();
            let expected =
                goldilocks_crypto::sign_hashed_message(&signer.secret, &msg, &nonce).unwrap();
            let actual = sign_hashed_message_fast(&signer.secret, &msg, &nonce).unwrap();
            assert_eq!(actual.as_slice(), expected.as_slice(), "case {i}");
        }
    }

    #[test]
    fn precomputed_commitments_verify_and_never_repeat() {
        let mut signer = SchnorrSigner::new(TEST_KEY).unwrap();
        let public = signer.public;
        let mut filled = 0;
        while signer.needs_precompute() {
            let nonce = signer.next_precompute_nonce().unwrap();
            signer.install(SchnorrCommitment::compute(nonce));
            filled += 1;
        }
        assert_eq!(filled, PRECOMPUTE_POOL_SIZE);
        assert!(!signer.needs_precompute());

        // Drain the entire precomputed pool plus 4 fallback signatures.
        let mut seen = HashSet::new();
        for i in 0..(PRECOMPUTE_POOL_SIZE + 4) {
            let msg = message((i % 5) as u8);
            let sig = signer.sign(&msg).unwrap();
            assert!(verify(&public, &msg, &sig), "failed verify at {i}");
            assert!(seen.insert(sig), "duplicate signature at {i}");
        }
        assert!(signer.needs_precompute());
        assert_eq!(signer.spent.len(), PRECOMPUTE_POOL_SIZE + 4);
    }

    #[test]
    fn fp5_to_scalar_matches_reference() {
        const GOLDILOCKS_MAX: u64 = 0xFFFF_FFFF_0000_0000;
        let order = ScalarField::N.0;
        let boundary_cases = [
            [0u64; 5],
            [1, 0, 0, 0, 0],
            order,
            [order[0] - 1, order[1], order[2], order[3], order[4]],
            [GOLDILOCKS_MAX; 5],
            [0, 0, 0, 0, 0xFFFF_FFFB_0000_000E],
            [0, 0, 0, 0, 0xFFFF_FFFB_0000_000F],
        ];
        for (i, limbs) in boundary_cases.into_iter().enumerate() {
            let fp5 = Fp5Element(limbs.map(Goldilocks::from_noncanonical_u64));
            assert_eq!(
                fp5_to_scalar(&fp5).to_bytes_le(),
                ScalarField::from_fp5_element(&fp5).to_bytes_le(),
                "boundary case {i}"
            );
        }
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for i in 0..1000 {
            let limbs = [next(), next(), next(), next(), next()];
            let fp5 = Fp5Element(limbs.map(Goldilocks::from_noncanonical_u64));
            assert_eq!(
                fp5_to_scalar(&fp5).to_bytes_le(),
                ScalarField::from_fp5_element(&fp5).to_bytes_le(),
                "random case {i}"
            );
        }
    }
}
