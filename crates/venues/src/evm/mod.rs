//! EVM plumbing shared by the on-chain venues: JSON-RPC, hex and ABI encoding,
//! transaction and typed-data signing, fees, nonce allocation, sending, and the
//! polled transport and worker that Crystal order entry runs on. Hex
//! and ABI decoding are public so market-data recording uses the same code.

pub mod abi;
pub mod chains;
pub mod eip712;
pub mod fees;
pub mod gas_spent;
pub mod hex;
pub mod live;
pub mod market_definition;
pub mod multicall;
pub(crate) mod nonce;
pub(crate) mod rpc;
#[cfg(test)]
mod send_latency_bench;
pub(crate) mod send_threads;
pub(crate) mod signer;
pub(crate) mod sync_send;
pub(crate) mod trace;
pub mod transport;

use monte_execution::ExecutionError;

/// An EVM encoding, signing, or RPC failure, converted into each venue's own
/// error type at the boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvmError(pub(crate) String);

impl std::error::Error for EvmError {}

impl EvmError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for EvmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<EvmError> for ExecutionError {
    fn from(error: EvmError) -> Self {
        ExecutionError::new(error.0)
    }
}
