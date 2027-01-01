use super::{Ed25519Signer, MlDsa65Signer, SignError, Signer};
use std::fmt;
use sui_crypto::multisig::MultisigAggregator;
use sui_sdk_types::{
    Address, MultisigCommittee, MultisigMember, MultisigMemberPublicKey, SignatureScheme,
    Transaction, UserSignature,
};

/// Hybrid 2-of-2 post-quantum Sui multisig combining classical Ed25519
/// (weight 1) and NIST FIPS 204 ML-DSA-65 (weight 1) with threshold 2.
///
/// Uses Sui's current non-legacy multisig wire format (`SignatureScheme::Multisig`,
/// flag `0x03`, `MultisigCommittee` + `MultisigAggregatedSignature`). Both keys
/// must sign every transaction, providing defense-in-depth against either a
/// future quantum break of Ed25519 or an unforeseen classical flaw in ML-DSA-65.
pub struct HybridPqMultisigSigner {
    ed25519: Ed25519Signer,
    mldsa65: MlDsa65Signer,
    committee: MultisigCommittee,
    key_address: Address,
    sender: Address,
}

impl HybridPqMultisigSigner {
    /// Generate a fresh Ed25519 + ML-DSA-65 keypair pair and assemble their
    /// 2-of-2 multisig committee.
    pub fn generate() -> Result<Self, SignError> {
        let ed25519 = Ed25519Signer::generate()?;
        let mldsa65 = MlDsa65Signer::generate()?;
        Ok(Self::new(ed25519, mldsa65))
    }

    /// Assemble a 2-of-2 hybrid multisig signer from an Ed25519 member and an
    /// ML-DSA-65 member (each weight 1, threshold 2).
    pub fn new(ed25519: Ed25519Signer, mldsa65: MlDsa65Signer) -> Self {
        let committee = MultisigCommittee::new(
            vec![
                MultisigMember::new(MultisigMemberPublicKey::Ed25519(ed25519.public_key()), 1),
                MultisigMember::new(
                    MultisigMemberPublicKey::MlDsa65(Box::new(mldsa65.public_key())),
                    1,
                ),
            ],
            2,
        );
        let key_address = committee.derive_address();
        Self {
            ed25519,
            mldsa65,
            committee,
            key_address,
            sender: key_address,
        }
    }

    /// The underlying 2-of-2 [`MultisigCommittee`].
    pub fn committee(&self) -> &MultisigCommittee {
        &self.committee
    }

    /// The Ed25519 member signer.
    pub fn ed25519(&self) -> &Ed25519Signer {
        &self.ed25519
    }

    /// The ML-DSA-65 member signer.
    pub fn mldsa65(&self) -> &MlDsa65Signer {
        &self.mldsa65
    }

    /// The multisig address derived from the committee (`BLAKE2b-256(0x03 || ...)`).
    pub fn key_address(&self) -> Address {
        self.key_address
    }

    /// Configure Address Alias rotation: sign for an existing Sui account
    /// `sender` (`A`) when this hybrid multisig address is authorized on-chain
    /// as an alias for `A`.
    pub fn with_sender_address(mut self, sender: Address) -> Self {
        self.sender = sender;
        self
    }
}

/// Public addresses and threshold only: never prints member secrets.
impl fmt::Debug for HybridPqMultisigSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("HybridPqMultisigSigner");
        s.field("address", &self.sender);
        if self.sender != self.key_address {
            s.field("key_address", &self.key_address);
        }
        s.field("ed25519_address", &self.ed25519.key_address())
            .field("mldsa65_address", &self.mldsa65.key_address())
            .field("threshold", &self.committee.threshold())
            .finish_non_exhaustive()
    }
}

impl Signer for HybridPqMultisigSigner {
    fn address(&self) -> Address {
        self.sender
    }

    fn scheme(&self) -> SignatureScheme {
        SignatureScheme::Multisig
    }

    fn sign_transaction(&self, transaction: &Transaction) -> Result<UserSignature, SignError> {
        let mut aggregator =
            MultisigAggregator::new_with_transaction(self.committee.clone(), transaction);
        let ed_sig = self.ed25519.sign_transaction(transaction)?;
        let pq_sig = self.mldsa65.sign_transaction(transaction)?;
        aggregator.add_signature(ed_sig).map_err(|err| {
            SignError(format!("hybrid multisig ed25519 aggregation failed: {err}"))
        })?;
        aggregator.add_signature(pq_sig).map_err(|err| {
            SignError(format!("hybrid multisig mldsa65 aggregation failed: {err}"))
        })?;
        let aggregated = aggregator
            .finish()
            .map_err(|err| SignError(format!("hybrid multisig finalization failed: {err}")))?;
        Ok(UserSignature::Multisig(aggregated))
    }
}
