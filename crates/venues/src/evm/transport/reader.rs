//! Polling's reads on a thread of their own, so a live venue's worker never
//! waits on the node while a request is queued behind it.
//!
//! A poll makes several reads in a row (the head, block headers, logs,
//! receipts), and each is a round trip to the node. Made on the worker, they
//! hold every order request that arrives meanwhile. With a reader, a poll runs
//! until its first read whose answer has not arrived, asks the reader for it,
//! and returns having changed nothing the next run would not. The reader wakes
//! the owner with each answer, and the poll runs again from the top with every
//! answer it has so far, until it gets through. Requests are handled between
//! runs.
//!
//! A request handled between runs is the same as one handled just before the
//! poll began, with the poll's answers coming from a node a little behind:
//! a send records the newest head it has seen, and every run stops loading
//! blocks before one a send still in flight could land in.

use super::Result;
use crate::evm::rpc::{JsonRpc, post_json_rpc_with_timeout};
use crate::evm::trace::{TRACE_METHOD, TRACE_TIMEOUT};
use crate::evm::transport::SendWaker;
use monte_execution::ExecutionError;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::mpsc;
use std::thread;

struct Request {
    generation: u64,
    key: String,
    method: String,
    params: Value,
}

struct Answer {
    generation: u64,
    key: String,
    result: Result<Value>,
}

/// One of polling's reads, with a null result as `Value::Null`. A trace only
/// explains a revert, so it may not hold polling up for the full RPC timeout.
pub(super) fn rpc_read(rpc: &JsonRpc, method: &str, params: Value) -> Result<Value> {
    let result = if method == TRACE_METHOD {
        post_json_rpc_with_timeout(rpc.http(), rpc.url(), method, params, Some(TRACE_TIMEOUT))
    } else {
        rpc.nullable::<Value>(method, params)
    };
    Ok(result?.unwrap_or(Value::Null))
}

/// The worker's end of the reader thread, and the answers one poll has so far.
pub(super) struct Reader {
    requests: mpsc::Sender<Request>,
    answers: mpsc::Receiver<Answer>,
    /// Counts finished polls, so an answer a poll asked for but finished
    /// without is never taken for the next poll's.
    generation: u64,
    received: HashMap<String, Result<Value>>,
    asked: HashSet<String>,
    /// A read this run asked for has not been answered.
    waiting: bool,
}

impl Reader {
    /// Start the reader thread; it calls `waker` after each answer.
    pub(super) fn spawn(
        venue: &'static str,
        rpc: JsonRpc,
        waker: Option<SendWaker>,
    ) -> Result<Self> {
        let (requests, request_rx) = mpsc::channel::<Request>();
        let (answer_tx, answers) = mpsc::channel();
        thread::Builder::new()
            .name(format!("{}-reads", venue.to_ascii_lowercase()))
            .spawn(move || {
                // Ends when the transport, and with it the request sender, is
                // dropped.
                while let Ok(request) = request_rx.recv() {
                    let result = rpc_read(&rpc, &request.method, request.params);
                    let answer = Answer {
                        generation: request.generation,
                        key: request.key,
                        result,
                    };
                    if answer_tx.send(answer).is_err() {
                        return;
                    }
                    if let Some(waker) = &waker {
                        waker();
                    }
                }
            })
            .map_err(|e| ExecutionError::new(format!("failed to spawn {venue} reader: {e}")))?;
        Ok(Self {
            requests,
            answers,
            generation: 0,
            received: HashMap::new(),
            asked: HashSet::new(),
            waiting: false,
        })
    }

    /// The answer to `method` with `params`, if it has arrived. Otherwise ask
    /// for it, once per poll, and note that this run is waiting.
    pub(super) fn read(&mut self, method: &str, params: Value) -> Option<Result<Value>> {
        let mut disconnected = false;
        loop {
            match self.answers.try_recv() {
                Ok(answer) => {
                    if answer.generation == self.generation {
                        self.received.insert(answer.key, answer.result);
                    }
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    disconnected = true;
                    break;
                }
            }
        }
        let key = format!("{method} {params}");
        if let Some(result) = self.received.get(&key) {
            return Some(result.clone());
        }
        if disconnected {
            // The thread is gone; answer so the poll fails rather than waits forever.
            self.waiting = false;
            return Some(Err(ExecutionError::new("RPC reader thread stopped")));
        }
        self.waiting = true;
        if self.asked.insert(key.clone()) {
            let request = Request {
                generation: self.generation,
                key,
                method: method.to_owned(),
                params,
            };
            if self.requests.send(request).is_err() {
                // The thread is gone; answer so the poll fails rather than
                // waits forever.
                self.waiting = false;
                return Some(Err(ExecutionError::new("RPC reader thread stopped")));
            }
        }
        None
    }

    /// Whether this run asked for a read that has not been answered.
    pub(super) fn is_waiting(&self) -> bool {
        self.waiting
    }

    /// Whether this run stopped to wait for an answer; clears the flag.
    pub(super) fn take_waiting(&mut self) -> bool {
        std::mem::take(&mut self.waiting)
    }

    /// Polls that got through or failed so far.
    #[cfg(test)]
    pub(super) fn polls_finished(&self) -> u64 {
        self.generation
    }

    /// The poll got through, or failed: the next one reads afresh.
    pub(super) fn finish(&mut self) {
        self.generation += 1;
        self.received.clear();
        self.asked.clear();
        self.waiting = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn disconnected_reader_fails_even_for_in_flight_request() {
        let (requests, request_rx) = mpsc::channel();
        let (answer_tx, answers) = mpsc::channel();
        let mut reader = Reader {
            requests,
            answers,
            generation: 0,
            received: HashMap::new(),
            asked: HashSet::new(),
            waiting: false,
        };

        // First call puts the key in `asked` and waits for an answer.
        assert!(reader.read("eth_blockNumber", json!([])).is_none());
        assert!(reader.take_waiting());

        // Simulate the reader thread dying while that request is in flight.
        drop(request_rx);
        drop(answer_tx);

        let err = reader
            .read("eth_blockNumber", json!([]))
            .expect("must return error rather than wait forever")
            .unwrap_err();
        assert!(err.message().contains("stopped"), "{err}");
        assert!(!reader.take_waiting());
    }
}
