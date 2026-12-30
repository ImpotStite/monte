//! Reading `debug_traceTransaction` call trees, to tell a transaction that ran
//! out of gas from one a contract reverted.
//!
//! Monad reports a call that ran out of gas only in the frame that did, and
//! every enclosing frame as a plain revert. Its gas used is always the limit, so
//! a receipt alone cannot tell.

use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

pub(crate) const TRACE_METHOD: &str = "debug_traceTransaction";
/// Bounds how long a reject waits on the trace before it is reported without
/// its reason.
pub(crate) const TRACE_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const OUT_OF_GAS: &str = "out of gas";

/// One call in a `callTracer` trace.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CallFrame {
    pub(crate) error: Option<String>,
    pub(crate) output: Option<String>,
    pub(crate) revert_reason: Option<String>,
    /// Nested calls; only a trace without `onlyTopCall` has them.
    #[serde(default)]
    pub(crate) calls: Vec<CallFrame>,
}

impl CallFrame {
    /// Whether this call or any call nested in it ran out of gas.
    pub(crate) fn ran_out_of_gas(&self) -> bool {
        self.error.as_deref() == Some(OUT_OF_GAS) || self.calls.iter().any(Self::ran_out_of_gas)
    }
}

/// The [`TRACE_METHOD`] params for a transaction's calls.
pub(crate) fn trace_params(tx_hash: &str, only_top_call: bool) -> Value {
    json!([tx_hash, {"tracer": "callTracer", "tracerConfig": {"onlyTopCall": only_top_call}}])
}
