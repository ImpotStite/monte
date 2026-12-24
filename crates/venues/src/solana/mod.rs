//! A minimal Solana L1 stack: public keys and program derived addresses,
//! an Ed25519 signer, legacy and v0 transaction messages, and a JSON-RPC
//! client. It depends on no Solana SDK crate; the wire formats are pinned by
//! `tests/solana_signing_vectors.rs` against vectors computed independently.
//!
//! Signers hold key material in memory only. Secret keys are never printed by
//! `Debug`, `Display`, or error messages.

pub mod pubkey;
pub mod rpc;
pub mod signer;
pub mod tx;

pub use pubkey::{COMPUTE_BUDGET_PROGRAM_ID, MAX_SEED_LEN, MAX_SEEDS, Pubkey, SYSTEM_PROGRAM_ID};
pub use rpc::{
    AccountInfo, BlockhashCache, BlockhashInfo, Commitment, SendTransactionOptions,
    SignatureStatus, SolanaRpcClient, recommended_priority_fee_lamports,
};
pub use signer::{Signature, SolanaSigner};
pub use tx::{
    AccountMeta, AddressLookupTableAccount, CompiledInstruction,
    DEFAULT_LOADED_ACCOUNTS_DATA_SIZE_LIMIT, Instruction, MAX_V1_TX_BYTES, Message,
    MessageAddressTableLookup, MessageHeader, MessageV0, MessageV1, Transaction,
    TransactionConfigV1, V1_PREFIX, VersionedMessage, compute_budget, encode_short_vec_len,
};

use std::fmt;

pub type Result<T> = std::result::Result<T, SolanaError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SolanaError {
    /// A base58 string that is not a 32-byte public key or 64-byte signature.
    InvalidEncoding(String),
    /// Seeds outside the PDA limits, or seeds whose address is on the curve.
    InvalidSeeds(String),
    /// Key material that does not decode to an Ed25519 keypair. Never holds
    /// the key bytes themselves.
    InvalidKey(String),
    /// Instructions that cannot be compiled into a message.
    Compile(String),
    /// A signer is missing for a required signature, or is not required.
    Sign(String),
    /// The request did not reach the node or the response was not JSON-RPC.
    Transport(String),
    /// The node answered with a JSON-RPC error.
    Rpc {
        code: i64,
        message: String,
        data: Option<serde_json::Value>,
    },
    /// The node answered, but the result did not have the expected shape.
    Decode(String),
}

impl SolanaError {
    /// Whether the node rejected a transaction because its recent blockhash is
    /// unknown or expired; a cached blockhash should then be refetched.
    ///
    /// With `skip_preflight: true` the node does not check the blockhash, so
    /// this rejection never arrives: callers must also compare the chain's
    /// block height with the blockhash's `last_valid_block_height`.
    pub fn is_blockhash_not_found(&self) -> bool {
        match self {
            Self::Rpc { message, data, .. } => {
                let message = message.to_ascii_lowercase();
                message.contains("blockhash not found")
                    || message.contains("blockhashnotfound")
                    || data.as_ref().is_some_and(|data| {
                        data == "BlockhashNotFound"
                            || data
                                .get("err")
                                .is_some_and(|err| err == "BlockhashNotFound")
                    })
            }
            _ => false,
        }
    }
}

impl fmt::Display for SolanaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEncoding(msg) => write!(f, "invalid encoding: {msg}"),
            Self::InvalidSeeds(msg) => write!(f, "invalid seeds: {msg}"),
            Self::InvalidKey(msg) => write!(f, "invalid key: {msg}"),
            Self::Compile(msg) => write!(f, "cannot compile the message: {msg}"),
            Self::Sign(msg) => write!(f, "cannot sign the transaction: {msg}"),
            Self::Transport(msg) => write!(f, "solana rpc transport error: {msg}"),
            Self::Rpc { code, message, .. } => write!(f, "solana rpc error {code}: {message}"),
            Self::Decode(msg) => write!(f, "cannot decode the solana rpc result: {msg}"),
        }
    }
}

impl std::error::Error for SolanaError {}
