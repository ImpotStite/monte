//! ECDSA over secp256k1 with the message-independent work done ahead.
//!
//! A signature is `r = x(k·G)`, `s = k⁻¹(z + r·d)` for key `d`, message digest
//! `z`, and nonce `k`. Only `z` depends on the order, so idle time prepares
//! `(k, r, k⁻¹)` and signing is left with two scalar multiplications and an
//! addition. All arithmetic on secrets is libsecp256k1's, in constant time.
//!
//! With nothing prepared, libsecp256k1 signs with its own RFC 6979 nonce.

use super::{NonceSource, PRECOMPUTE_POOL_SIZE, SpentNonces};
use crate::evm::eip712::personal_message_digest;
use crate::evm::signer::EvmLocalSigner;
use secp256k1::constants::CURVE_ORDER;
use secp256k1::{PublicKey, SECP256K1, Scalar, SecretKey, ecdsa::Signature};
use sha3::{Digest, Sha3_256};
use std::collections::VecDeque;
use zeroize::Zeroizing;

/// Separates these nonces from any other use of the key's hash.
const PRECOMPUTE_NONCE_DOMAIN: &[u8] = b"monte/lighter/precomputed-ecdsa-nonce/v1";

/// How many precomputed nonces the repeat check remembers. The seed and counter
/// already keep them distinct, so this only backs them up against a bug, which
/// would most likely repeat a nonce at once. Small enough to allocate up front.
const PRECOMPUTED_NONCES_REMEMBERED: usize = 4096;

/// A secret scalar, non-zero and below the group order, erased on drop. This is
/// best effort: `SecretKey` is `Copy`, so passing one by value, as libsecp256k1's
/// wrapper does, can leave a copy on the stack that nothing erases.
struct SecretScalar(SecretKey);

impl Drop for SecretScalar {
    fn drop(&mut self) {
        self.0.non_secure_erase();
    }
}

/// A nonce `k` for one signature. Boxed, so moving it between threads and
/// queues copies no secret.
pub(in crate::lighter) struct EcdsaNonce(Box<SecretScalar>);

/// What one signature needs that does not depend on its message. `k` itself is
/// not needed once inverted, so it is erased then.
///
/// Signing two messages with one reveals the key, so [`Self::sign`] consumes it.
/// Never make this `Clone`: the repeat check runs before this is computed, and
/// would not notice.
pub(in crate::lighter) struct EcdsaCommitment {
    r: [u8; 32],
    inverse: Box<SecretScalar>,
}

impl EcdsaCommitment {
    pub(super) fn compute(nonce: EcdsaNonce) -> Self {
        let k = &nonce.0.0;
        let point = PublicKey::from_secret_key(SECP256K1, k).serialize();
        let mut r = [0u8; 32];
        r.copy_from_slice(&point[1..]);
        let inverse = Box::new(invert(k));
        Self { r, inverse }
    }

    /// `r ‖ s` over `digest`, with low `s` as libsecp256k1 returns. `None` if
    /// `r`, `digest`, or `s` is zero or not below the group order, which has
    /// probability around 2^-128.
    fn sign(self, key: &SecretKey, digest: [u8; 32]) -> Option<[u8; 64]> {
        let r = Scalar::from_be_bytes(self.r).ok()?;
        let z = Scalar::from_be_bytes(digest).ok()?;
        let r_d = SecretScalar(key.mul_tweak(&r).ok()?);
        let sum = SecretScalar(r_d.0.add_tweak(&z).ok()?);
        let s = multiply(&sum.0, &self.inverse.0).ok()?;
        let mut signature = [0u8; 64];
        signature[..32].copy_from_slice(&self.r);
        signature[32..].copy_from_slice(&s.secret_bytes());
        let mut signature = Signature::from_compact(&signature).ok()?;
        signature.normalize_s();
        Some(signature.serialize_compact())
    }
}

/// `a·b mod n`, erasing the copy of `b` that libsecp256k1's wrapper needs.
fn multiply(a: &SecretKey, b: &SecretKey) -> Result<SecretKey, secp256k1::Error> {
    let mut factor = Scalar::from(*b);
    let product = a.mul_tweak(&factor);
    factor.non_secure_erase();
    product
}

/// `k⁻¹ = k^(n - 2) mod n`. The exponent is public, so branching on its bits
/// reveals nothing about `k`.
fn invert(k: &SecretKey) -> SecretScalar {
    let mut exponent = CURVE_ORDER;
    exponent[31] -= 2;
    let product = |a: &SecretKey, b: &SecretKey| {
        multiply(a, b).expect("non-zero scalars modulo a prime have a non-zero product")
    };
    // The exponent's top bit is set: start from it.
    let mut power = SecretScalar(*k);
    for bit in 1..256 {
        power.0 = product(&power.0, &power.0);
        if exponent[bit / 8] >> (7 - bit % 8) & 1 == 1 {
            power.0 = product(&power.0, k);
        }
    }
    power
}

pub(crate) struct EcdsaSigner {
    key: EvmLocalSigner,
    source: NonceSource,
    /// Every recent precomputed nonce, recorded when it is made so that signing
    /// an order does not wait for the check. RFC 6979 nonces need no check: they
    /// repeat only for the same message, which gives the same signature.
    spent: SpentNonces,
    precomputed: VecDeque<EcdsaCommitment>,
}

impl EcdsaSigner {
    pub(super) fn new(private_key_hex: &str) -> Result<Self, String> {
        let key = EvmLocalSigner::from_private_key_hex(private_key_hex)
            .map_err(|_| "the Lighter API private key is not a valid secp256k1 key".to_owned())?;
        Ok(Self {
            key,
            source: NonceSource::new()?,
            spent: SpentNonces::preallocated(PRECOMPUTED_NONCES_REMEMBERED),
            precomputed: VecDeque::with_capacity(PRECOMPUTE_POOL_SIZE),
        })
    }

    pub(super) fn public_key(&self) -> [u8; 64] {
        self.key.public_key()
    }

    pub(super) fn needs_precompute(&self) -> bool {
        self.precomputed.len() < PRECOMPUTE_POOL_SIZE
    }

    pub(super) fn install(&mut self, item: EcdsaCommitment) {
        debug_assert!(self.needs_precompute());
        self.precomputed.push_back(item);
    }

    /// `k = SHA3-256(domain, key, seed, counter, 32 fresh bytes from the OS)`,
    /// refused if zero or not below the group order (probability 2^-128)
    /// rather than reduced, so it has no bias. An error is fatal.
    pub(super) fn next_precompute_nonce(&mut self) -> Result<EcdsaNonce, String> {
        let mut hasher = Sha3_256::new();
        hasher.update(PRECOMPUTE_NONCE_DOMAIN);
        hasher.update(self.key.secret_key().as_ref());
        self.source.add_to(&mut hasher)?;
        let digest: Zeroizing<[u8; 32]> = Zeroizing::new(hasher.finalize().into());
        let k = SecretKey::from_byte_array(*digest)
            .map_err(|_| "the Lighter signature nonce is not a valid scalar".to_owned())?;
        self.admit(SecretScalar(k))
    }

    /// Let `k` be used for one signature, refusing one already admitted. The
    /// nonce returned cannot be cloned, and computing its commitment consumes it.
    fn admit(&mut self, k: SecretScalar) -> Result<EcdsaNonce, String> {
        self.spent.remember(k.0.as_ref())?;
        Ok(EcdsaNonce(Box::new(k)))
    }

    /// `r ‖ s` of an EIP-191 signature over `message`, from a precomputed
    /// nonce if one is ready.
    pub(super) fn sign(&mut self, message: &[u8]) -> [u8; 64] {
        let digest = personal_message_digest(message);
        if let Some(commitment) = self.precomputed.pop_front()
            && let Some(signature) = commitment.sign(self.key.secret_key(), digest)
        {
            return signature;
        }
        self.key.sign(&digest).1
    }

    #[cfg(test)]
    pub(super) fn pool_len(&self) -> usize {
        self.precomputed.len()
    }

    /// [`Self::sign`] with the RFC 6979 nonce, leaving the precomputed ones
    /// for orders.
    pub(in crate::lighter) fn sign_deterministic(&self, message: &[u8]) -> [u8; 64] {
        self.key.sign(&personal_message_digest(message)).1
    }
}

#[cfg(test)]
mod tests {
    use super::super::{LighterSigner, PrecomputedCommitment};
    use super::*;
    use secp256k1::Message;
    use std::collections::HashSet;

    const KEY: &str = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";

    fn scalar(value: u8) -> SecretKey {
        let mut bytes = [0u8; 32];
        bytes[31] = value;
        SecretKey::from_byte_array(bytes).unwrap()
    }

    fn commitment(k: SecretKey) -> EcdsaCommitment {
        EcdsaCommitment::compute(EcdsaNonce(Box::new(SecretScalar(k))))
    }

    /// libsecp256k1 refuses a high `s`, so this checks that too.
    fn verifies(signer: &EcdsaSigner, message: &[u8], signature: &[u8; 64]) -> bool {
        let public = PublicKey::from_secret_key(SECP256K1, signer.key.secret_key());
        let digest = Message::from_digest(personal_message_digest(message));
        let signature = Signature::from_compact(signature).unwrap();
        SECP256K1.verify_ecdsa(digest, &signature, &public).is_ok()
    }

    fn fill(signer: &mut EcdsaSigner) {
        while signer.needs_precompute() {
            let nonce = signer.next_precompute_nonce().unwrap();
            signer.install(EcdsaCommitment::compute(nonce));
        }
    }

    #[test]
    fn an_inverse_times_its_scalar_is_one() {
        let mut largest = CURVE_ORDER;
        largest[31] -= 1;
        let mut cases = vec![scalar(1), scalar(2), scalar(3)];
        cases.push(SecretKey::from_byte_array(largest).unwrap());
        cases.extend(
            (0..32u8).map(|i| SecretKey::from_byte_array(Sha3_256::digest([i]).into()).unwrap()),
        );
        for k in cases {
            let one = invert(&k).0.mul_tweak(&Scalar::from(k)).unwrap();
            assert_eq!(one, scalar(1));
        }
    }

    /// Given libsecp256k1's own nonce, the split arithmetic returns its
    /// signature. With key 1 and digest `z`, `k = (z + r) / s` recovers that
    /// nonce up to sign, which low `s` cancels.
    #[test]
    fn the_same_nonce_gives_libsecp256k1s_signature() {
        let key = EvmLocalSigner::from_private_key_hex(&format!("{:064x}", 1)).unwrap();
        for i in 0..64u8 {
            let digest: [u8; 32] = Sha3_256::digest([i]).into();
            let (_, expected) = key.sign(&digest);
            let (r, s) = expected.split_at(32);
            let s = SecretKey::from_byte_array(s.try_into().unwrap()).unwrap();
            let k = SecretKey::from_byte_array(r.try_into().unwrap())
                .unwrap()
                .add_tweak(&Scalar::from_be_bytes(digest).unwrap())
                .unwrap()
                .mul_tweak(&Scalar::from(invert(&s).0))
                .unwrap();
            let actual = commitment(k).sign(key.secret_key(), digest).unwrap();
            assert_eq!(actual, expected, "case {i}");
        }
    }

    #[test]
    fn precomputed_signatures_verify_and_never_repeat_a_nonce() {
        let mut signer = EcdsaSigner::new(KEY).unwrap();
        let mut seen = HashSet::new();
        for round in 0..8u8 {
            fill(&mut signer);
            for _ in 0..PRECOMPUTE_POOL_SIZE {
                // The same message throughout a round.
                let signature = signer.sign(&[round; 40]);
                assert!(verifies(&signer, &[round; 40], &signature));
                assert!(!verifies(&signer, &[round + 1; 40], &signature));
                assert!(seen.insert(signature[..32].to_vec()), "`r` repeated");
            }
        }
        assert_eq!(signer.spent.len(), 8 * PRECOMPUTE_POOL_SIZE);
    }

    #[test]
    fn an_empty_pool_signs_with_the_deterministic_nonce() {
        let mut signer = EcdsaSigner::new(KEY).unwrap();
        fill(&mut signer);
        let deterministic = signer.sign_deterministic(&[1; 40]);
        assert!(!signer.needs_precompute(), "used a precomputed nonce");
        for _ in 0..PRECOMPUTE_POOL_SIZE {
            assert_ne!(signer.sign(&[1; 40]), deterministic);
        }
        assert_eq!(signer.sign(&[1; 40]), deterministic);
        assert!(verifies(&signer, &[1; 40], &deterministic));
    }

    #[test]
    fn a_repeated_nonce_is_refused() {
        let mut signer = EcdsaSigner::new(KEY).unwrap();
        assert!(signer.admit(SecretScalar(scalar(7))).is_ok());
        assert!(signer.admit(SecretScalar(scalar(8))).is_ok());
        let error = signer.admit(SecretScalar(scalar(7))).err().unwrap();
        assert!(error.contains("nonce repeated"), "{error}");
    }

    #[test]
    fn the_repeat_check_keeps_its_window_without_reallocating() {
        let mut signer = EcdsaSigner::new(KEY).unwrap();
        let seen = signer.spent.seen.capacity();
        let order = signer.spent.order.capacity();
        let nonce = |i: usize| (i as u64).to_le_bytes();
        let total = 20 * PRECOMPUTED_NONCES_REMEMBERED;
        for i in 0..total {
            signer.spent.remember(&nonce(i)).unwrap();
            // A set's capacity dips as evictions use up slots, but only
            // reallocating raises it above where it started.
            assert!(signer.spent.seen.capacity() <= seen, "grew at {i}");
            assert_eq!(signer.spent.order.capacity(), order);
        }
        assert_eq!(signer.spent.len(), PRECOMPUTED_NONCES_REMEMBERED);
        let oldest = total - PRECOMPUTED_NONCES_REMEMBERED;
        assert!(signer.spent.remember(&nonce(oldest)).is_err());
        assert!(signer.spent.remember(&nonce(oldest - 1)).is_ok());
    }

    #[test]
    #[should_panic(expected = "another kind of key")]
    fn a_commitment_for_another_kind_of_key_is_refused() {
        let mut schnorr = LighterSigner::new(super::super::tests::TEST_KEY).unwrap();
        schnorr.install(PrecomputedCommitment::Ecdsa(commitment(scalar(7))));
    }

    /// Run in release with `cargo test --release -p monte-venues
    /// ecdsa_signing_latency -- --ignored --nocapture`.
    #[test]
    #[ignore = "benchmark"]
    fn ecdsa_signing_latency() {
        use std::hint::black_box;
        use std::time::{Duration, Instant};
        let report = |step: &str, mut nanos: Vec<u128>| {
            nanos.sort_unstable();
            let at = |percent: usize| nanos[(nanos.len() - 1) * percent / 100] as f64 / 1e3;
            println!(
                "{step:<28} p50 {:>6.2} us  p90 {:>6.2}  p99 {:>6.2}",
                at(50),
                at(90),
                at(99)
            );
        };
        let mut signer = EcdsaSigner::new(KEY).unwrap();
        for (label, idle, rounds) in [("warm", false, 500), ("after 2 ms idle", true, 100)] {
            let (mut before, mut after, mut refill) = (vec![], vec![], vec![]);
            for round in 0..rounds {
                while signer.needs_precompute() {
                    let start = Instant::now();
                    let nonce = signer.next_precompute_nonce().unwrap();
                    signer.install(EcdsaCommitment::compute(nonce));
                    refill.push(start.elapsed().as_nanos());
                }
                for i in 0..PRECOMPUTE_POOL_SIZE {
                    let mut message = [i as u8; 40];
                    message[..4].copy_from_slice(&i32::to_le_bytes(round));
                    let pause = || {
                        if idle {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                    };
                    pause();
                    let start = Instant::now();
                    black_box(signer.sign_deterministic(&message));
                    before.push(start.elapsed().as_nanos());
                    pause();
                    let start = Instant::now();
                    black_box(signer.sign(&message));
                    after.push(start.elapsed().as_nanos());
                }
            }
            println!("{label}");
            report("  RFC 6979", before);
            report("  precomputed", after);
            report("  one refill", refill);
        }
    }
}
