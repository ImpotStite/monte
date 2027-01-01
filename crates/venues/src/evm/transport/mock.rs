//! Scripted transports for venue tests.

use super::{ChainReceipt, ChainTransport, Result, SendWaker, error};
use monte_core::{ActionLifecycleTimestamps, Timestamp};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Records each send and returns the receipts a test queues.
#[derive(Default)]
pub(crate) struct Mock {
    pub(crate) sent: Vec<Vec<u8>>,
    pub(crate) gas_limits: Vec<u64>,
    pub(crate) receipts: VecDeque<ChainReceipt>,
    pub(crate) fail_send: bool,
    pub(crate) fail_poll: bool,
    /// One per send, its call start time the send's position.
    pub(crate) timings: Vec<(String, ActionLifecycleTimestamps)>,
    /// When the receipts of our own transactions arrived.
    pub(crate) answer_times: Vec<(String, Timestamp)>,
    pub(crate) waker: Option<SendWaker>,
    /// What [`ChainTransport::head_block`] and
    /// [`ChainTransport::loaded_through`] report.
    pub(crate) head: u64,
    pub(crate) loaded: u64,
}

impl ChainTransport for Mock {
    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String> {
        if self.fail_send {
            return Err(error("preflight failed"));
        }
        self.sent.push(data);
        self.gas_limits.push(gas_limit);
        let hash = format!("0x{:064x}", self.sent.len());
        let timing = ActionLifecycleTimestamps {
            send_start_ts: Some(self.sent.len() as u64),
            ..ActionLifecycleTimestamps::default()
        };
        self.timings.push((hash.clone(), timing));
        Ok(hash)
    }
    fn poll(&mut self) -> Result<Vec<ChainReceipt>> {
        if self.fail_poll {
            return Err(error("RPC down"));
        }
        Ok(self.receipts.drain(..).collect())
    }
    fn send_timings(&mut self) -> Vec<(String, ActionLifecycleTimestamps)> {
        std::mem::take(&mut self.timings)
    }
    fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
        std::mem::take(&mut self.answer_times)
    }
    fn on_send_done(&mut self, waker: SendWaker) {
        self.waker = Some(waker);
    }
    fn head_block(&self) -> u64 {
        self.head
    }
    fn loaded_through(&self) -> u64 {
        self.loaded
    }
}

/// The scripted transport, shared so a test can feed it while a worker runs.
#[derive(Clone, Default)]
pub(crate) struct Shared(pub(crate) Arc<Mutex<Mock>>);

impl ChainTransport for Shared {
    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String> {
        self.0.lock().unwrap().send(data, gas_limit)
    }
    fn poll(&mut self) -> Result<Vec<ChainReceipt>> {
        self.0.lock().unwrap().poll()
    }
    fn send_timings(&mut self) -> Vec<(String, ActionLifecycleTimestamps)> {
        self.0.lock().unwrap().send_timings()
    }
    fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
        self.0.lock().unwrap().take_answer_times()
    }
    fn on_send_done(&mut self, waker: SendWaker) {
        self.0.lock().unwrap().on_send_done(waker);
    }
}
