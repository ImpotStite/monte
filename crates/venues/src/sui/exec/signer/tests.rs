use super::*;
use crate::sui::exec::ptb::Ptb;
use crate::sui::exec::tx::{GasPaymentSource, GasSettings, ValidDuring, assemble};
use sui_crypto::SuiVerifier;
use sui_crypto::UserSignatureVerifier;
use sui_crypto::ed25519::Ed25519VerifyingKey;
use sui_crypto::mldsa65::MlDsa65VerifyingKey;
use sui_sdk_types::{Digest, SimpleSignature};

/// Official Sui `sui-crypto` / `sui keytool` ML-DSA-65 vector for seed `[2; 32]`.
const OFFICIAL_MLDSA65_SEED: [u8; 32] = [2; 32];
const OFFICIAL_MLDSA65_ADDRESS: &str =
    "0xa44576e02f83a9e1bddac6fd742a77931d1689d9a61122eb3125dee425f6dd36";
const OFFICIAL_MLDSA65_SUIPRIVKEY: &str =
    "suiprivkey1qupqyqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgpqyghdug7";

fn sample_transaction(sender: Address) -> Transaction {
    let gas = GasSettings {
        price: 100,
        budget: 25_000_000,
        payment: GasPaymentSource::AddressBalance(ValidDuring {
            epoch: 145,
            through_next_epoch: false,
            chain: Digest::new([7; 32]),
            nonce: 42,
        }),
        sponsor: None,
    };
    assemble(sender, Ptb::new().finish(), &gas)
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

struct FailingRng;

impl rand_core::RngCore for FailingRng {
    fn next_u32(&mut self) -> u32 {
        unimplemented!("only try_fill_bytes is expected")
    }

    fn next_u64(&mut self) -> u64 {
        unimplemented!("only try_fill_bytes is expected")
    }

    fn fill_bytes(&mut self, _dst: &mut [u8]) {
        unimplemented!("only try_fill_bytes is expected")
    }

    fn try_fill_bytes(&mut self, _dst: &mut [u8]) -> Result<(), rand_core::Error> {
        Err(rand_core::Error::new("entropy source unavailable"))
    }
}

impl rand_core::CryptoRng for FailingRng {}

#[test]
fn mldsa65_matches_official_sui_vector_and_sizes() {
    let signer = MlDsa65Signer::from_seed(OFFICIAL_MLDSA65_SEED);
    assert_eq!(signer.scheme(), SignatureScheme::MlDsa65);
    assert_eq!(signer.scheme().to_u8(), 0x07);
    assert_eq!(signer.public_key().as_bytes().len(), 1_952);
    assert_eq!(signer.address().to_string(), OFFICIAL_MLDSA65_ADDRESS);
    assert_eq!(signer.key_address(), signer.address());
    assert_eq!(signer.to_suiprivkey().unwrap(), OFFICIAL_MLDSA65_SUIPRIVKEY);

    let from_bech32 = MlDsa65Signer::from_suiprivkey(OFFICIAL_MLDSA65_SUIPRIVKEY).unwrap();
    assert_eq!(from_bech32.address(), signer.address());
    assert_eq!(from_bech32.public_key(), signer.public_key());

    let b64 = signer.to_base64();
    let from_b64 = MlDsa65Signer::from_base64(&b64).unwrap();
    assert_eq!(from_b64.address(), signer.address());
    assert_eq!(
        from_b64.to_suiprivkey().unwrap(),
        OFFICIAL_MLDSA65_SUIPRIVKEY
    );
}

#[test]
fn mldsa65_generate_hedged_signatures_are_nondeterministic_and_verify() {
    let signer = MlDsa65Signer::generate().unwrap();
    let tx = sample_transaction(signer.address());

    let sig1 = signer.sign_transaction(&tx).unwrap();
    let sig2 = signer.sign_transaction(&tx).unwrap();
    assert_ne!(sig1, sig2, "hedged FIPS 204 signatures must vary per call");

    let wire1 = sig1.to_bytes();
    assert_eq!(wire1[0], 0x07);
    assert_eq!(wire1.len(), 5_262, "flag(1) + sig(3309) + pk(1952) = 5262");

    let UserSignature::Simple(SimpleSignature::MlDsa65 {
        signature,
        public_key,
    }) = &sig1
    else {
        panic!("expected SimpleSignature::MlDsa65");
    };
    assert_eq!(signature.as_bytes().len(), 3_309);
    assert_eq!(public_key.as_bytes().len(), 1_952);
    assert_eq!(public_key.as_ref(), &signer.public_key());

    let vk = MlDsa65VerifyingKey::new(&signer.public_key()).unwrap();
    vk.verify_transaction(&tx, &sig1).unwrap();
    vk.verify_transaction(&tx, &sig2).unwrap();
    UserSignatureVerifier::new()
        .verify_transaction(&tx, &sig1)
        .unwrap();

    // Tampered transaction fails verification.
    let mut modified_tx = tx.clone();
    modified_tx.gas_payment.budget += 1;
    assert!(vk.verify_transaction(&modified_tx, &sig1).is_err());
}

#[test]
fn mldsa65_os_rng_failure_returns_sign_error_without_panicking() {
    let signer = MlDsa65Signer::from_seed(OFFICIAL_MLDSA65_SEED);
    let tx = sample_transaction(signer.address());
    let err = signer
        .sign_transaction_with_rng(&mut FailingRng, &tx)
        .unwrap_err();
    assert!(err.0.contains("mldsa65 signing failed"), "{err}");
}

#[test]
fn mldsa65_address_alias_keeps_sender_address_while_signing_with_pq_key() {
    let existing_sender = Address::new([0xAA; 32]);
    let signer =
        MlDsa65Signer::from_seed(OFFICIAL_MLDSA65_SEED).with_sender_address(existing_sender);

    assert_eq!(signer.address(), existing_sender);
    assert_eq!(signer.key_address().to_string(), OFFICIAL_MLDSA65_ADDRESS);
    assert!(signer.is_aliased());

    let tx = sample_transaction(signer.address());
    assert_eq!(tx.sender, existing_sender);
    let sig = signer.sign_transaction(&tx).unwrap();
    assert_eq!(sig.derive_address(), signer.key_address());

    let vk = MlDsa65VerifyingKey::new(&signer.public_key()).unwrap();
    vk.verify_transaction(&tx, &sig).unwrap();
}

#[test]
fn ed25519_generate_suiprivkey_base64_and_alias_roundtrip() {
    let signer = Ed25519Signer::generate().unwrap();
    assert_eq!(signer.scheme(), SignatureScheme::Ed25519);
    assert_eq!(signer.public_key().as_bytes().len(), 32);

    let suiprivkey = signer.to_suiprivkey().unwrap();
    let b64 = signer.to_base64();
    assert_eq!(
        Ed25519Signer::from_suiprivkey(&suiprivkey)
            .unwrap()
            .address(),
        signer.address()
    );
    assert_eq!(
        Ed25519Signer::from_base64(&b64).unwrap().address(),
        signer.address()
    );

    // Cross-scheme decoding is rejected without leaking secret key text.
    let err = MlDsa65Signer::from_suiprivkey(&suiprivkey).unwrap_err();
    assert!(
        !err.0.contains(&suiprivkey),
        "secret leaked in error: {err}"
    );
    let pq_key = MlDsa65Signer::from_seed(OFFICIAL_MLDSA65_SEED)
        .to_suiprivkey()
        .unwrap();
    let err = Ed25519Signer::from_suiprivkey(&pq_key).unwrap_err();
    assert!(!err.0.contains(&pq_key), "secret leaked in error: {err}");

    let alias_sender = Address::new([0xBB; 32]);
    let aliased = signer.with_sender_address(alias_sender);
    assert_eq!(aliased.address(), alias_sender);
    assert_ne!(aliased.address(), aliased.key_address());
    let tx = sample_transaction(aliased.address());
    let sig = aliased.sign_transaction(&tx).unwrap();
    Ed25519VerifyingKey::new(&aliased.public_key())
        .unwrap()
        .verify_transaction(&tx, &sig)
        .unwrap();
}

#[test]
fn hybrid_pq_multisig_2of2_signs_and_verifies() {
    let hybrid = HybridPqMultisigSigner::generate().unwrap();
    assert_eq!(hybrid.scheme(), SignatureScheme::Multisig);
    assert_eq!(hybrid.committee().threshold(), 2);
    assert_eq!(hybrid.committee().members().len(), 2);
    assert_eq!(hybrid.address(), hybrid.committee().derive_address());

    let tx = sample_transaction(hybrid.address());
    let sig = hybrid.sign_transaction(&tx).unwrap();
    assert_eq!(sig.scheme(), SignatureScheme::Multisig);
    assert_eq!(sig.derive_address(), hybrid.key_address());

    let UserSignature::Multisig(ref aggregated) = sig else {
        panic!("expected UserSignature::Multisig");
    };
    assert_eq!(aggregated.bitmap(), 0b11);
    assert_eq!(aggregated.signatures().len(), 2);

    UserSignatureVerifier::new()
        .verify_transaction(&tx, &sig)
        .unwrap();

    // Wire round-trip via UserSignature::to_bytes / from_bytes.
    let wire = sig.to_bytes();
    assert_eq!(wire[0], SignatureScheme::Multisig.to_u8());
    assert_eq!(UserSignature::from_bytes(&wire).unwrap(), sig);

    // Dropping one signature fails verification (1 < threshold 2).
    let partial = UserSignature::Multisig(sui_sdk_types::MultisigAggregatedSignature::new(
        hybrid.committee().clone(),
        vec![aggregated.signatures()[0].clone()],
        0b01,
    ));
    assert!(
        UserSignatureVerifier::new()
            .verify_transaction(&tx, &partial)
            .is_err()
    );
}

#[test]
fn sui_account_signer_auto_dispatches_ed25519_and_mldsa65() {
    let ed = Ed25519Signer::from_secret_key([0x11; 32]);
    let pq = MlDsa65Signer::from_seed(OFFICIAL_MLDSA65_SEED);

    let ed_bech32 = SuiAccountSigner::from_suiprivkey(&ed.to_suiprivkey().unwrap()).unwrap();
    assert!(matches!(ed_bech32, SuiAccountSigner::Ed25519(_)));
    assert_eq!(ed_bech32.address(), ed.address());
    assert_eq!(ed_bech32.scheme(), SignatureScheme::Ed25519);
    assert!(!ed_bech32.is_post_quantum());

    let ed_b64 = SuiAccountSigner::from_base64(&ed.to_base64()).unwrap();
    assert!(matches!(ed_b64, SuiAccountSigner::Ed25519(_)));
    assert_eq!(ed_b64.address(), ed.address());

    let pq_bech32 = SuiAccountSigner::from_suiprivkey(&pq.to_suiprivkey().unwrap()).unwrap();
    assert!(matches!(pq_bech32, SuiAccountSigner::MlDsa65(_)));
    assert_eq!(pq_bech32.address(), pq.address());
    assert_eq!(pq_bech32.scheme(), SignatureScheme::MlDsa65);
    assert!(pq_bech32.is_post_quantum());

    let pq_b64 = SuiAccountSigner::from_base64(&pq.to_base64()).unwrap();
    assert!(matches!(pq_b64, SuiAccountSigner::MlDsa65(_)));
    assert_eq!(pq_b64.address(), pq.address());

    let hybrid = SuiAccountSigner::from(HybridPqMultisigSigner::new(ed, pq));
    assert!(matches!(hybrid, SuiAccountSigner::HybridMultisig(_)));
    assert_eq!(hybrid.scheme(), SignatureScheme::Multisig);
    assert!(hybrid.is_post_quantum());

    for signer in [ed_bech32, pq_bech32, hybrid] {
        let tx = sample_transaction(signer.address());
        let sig = signer.sign_transaction(&tx).unwrap();
        UserSignatureVerifier::new()
            .verify_transaction(&tx, &sig)
            .unwrap();
    }
}

#[test]
fn debug_formatting_redacts_all_secret_key_material() {
    let ed_seed = [0x3c; 32];
    let pq_seed = [0x5e; 32];
    let ed = Ed25519Signer::from_secret_key(ed_seed);
    let pq = MlDsa65Signer::from_seed(pq_seed);

    let ed_bech32 = ed.to_suiprivkey().unwrap();
    let ed_b64 = ed.to_base64();
    let ed_hex = hex_lower(&ed_seed);

    let pq_bech32 = pq.to_suiprivkey().unwrap();
    let pq_b64 = pq.to_base64();
    let pq_hex = hex_lower(&pq_seed);

    let ed_dbg = format!("{ed:?}");
    assert!(ed_dbg.contains(&ed.address().to_string()[2..]), "{ed_dbg}");
    for secret in [&ed_bech32, &ed_b64, &ed_hex] {
        assert!(
            !ed_dbg.contains(secret),
            "Ed25519 Debug leaked secret: {ed_dbg}"
        );
    }

    let pq_dbg = format!("{pq:?}");
    assert!(pq_dbg.contains(&pq.address().to_string()[2..]), "{pq_dbg}");
    for secret in [&pq_bech32, &pq_b64, &pq_hex] {
        assert!(
            !pq_dbg.contains(secret),
            "MlDsa65 Debug leaked secret: {pq_dbg}"
        );
    }

    let hybrid = HybridPqMultisigSigner::new(ed, pq);
    let hybrid_dbg = format!("{hybrid:?}");
    assert!(
        hybrid_dbg.contains(&hybrid.address().to_string()[2..]),
        "{hybrid_dbg}"
    );
    for secret in [&ed_bech32, &ed_b64, &ed_hex, &pq_bech32, &pq_b64, &pq_hex] {
        assert!(
            !hybrid_dbg.contains(secret),
            "HybridPqMultisig Debug leaked secret: {hybrid_dbg}"
        );
    }

    let wrapped = SuiAccountSigner::from(hybrid);
    let wrapped_dbg = format!("{wrapped:?}");
    for secret in [&ed_bech32, &ed_b64, &ed_hex, &pq_bech32, &pq_b64, &pq_hex] {
        assert!(
            !wrapped_dbg.contains(secret),
            "SuiAccountSigner Debug leaked secret: {wrapped_dbg}"
        );
    }
}
