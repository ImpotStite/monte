//! The runner consumes one timing per request, FIFO for the same order.
//! Hold each send until its first status poll, even if the stream has
//! already answered the place or its deferred cancel.

use crate::worker::{WorkerCommand, WorkerOutput};
use monte_core::{ActionLifecycleTimestamps, InternalOrderId, Timestamp};
use std::collections::HashSet;

#[derive(Default)]
pub(super) struct ActionTimings(Vec<Request>);

struct Request {
    id: InternalOrderId,
    /// When the worker took it from the strategy.
    received: Timestamp,
    state: State,
}

enum State {
    Queued,
    Poll(String, ActionLifecycleTimestamps),
    Ready(ActionLifecycleTimestamps),
}

impl ActionTimings {
    /// Account for `command`'s requests, taken from the strategy at `received`.
    pub(super) fn take(&mut self, command: &WorkerCommand, received: Timestamp) {
        self.0
            .extend(command.internal_order_ids().into_iter().map(|id| Request {
                id: id.clone(),
                received,
                state: State::Queued,
            }));
    }

    /// The requests a transaction carried went out at `started`; `signature`
    /// is set if a node may have it. `sendTransaction` returns only with the
    /// node's reply, so nothing measures `send_done_ts`.
    pub(super) fn sent(
        &mut self,
        ids: &[InternalOrderId],
        started: Timestamp,
        signature: Option<&str>,
    ) {
        for id in ids {
            if let Some(request) = self
                .0
                .iter_mut()
                .find(|r| r.id == *id && matches!(r.state, State::Queued))
            {
                let timing = ActionLifecycleTimestamps {
                    worker_receive_ts: Some(request.received),
                    send_start_ts: Some(started),
                    ..Default::default()
                };
                request.state = match signature {
                    Some(signature) => State::Poll(signature.to_owned(), timing),
                    None => State::Ready(timing),
                };
            }
        }
    }

    pub(super) fn polling(
        &mut self,
        chunk: &[(String, [u8; 32], u64)],
        now: Timestamp,
        output: &WorkerOutput,
    ) {
        for request in &mut self.0 {
            if let State::Poll(signature, timing) = &mut request.state
                && chunk.iter().any(|tx| tx.0 == *signature)
            {
                timing.receipt_poll_start_ts = Some(now);
                request.state = State::Ready(*timing);
            }
        }
        self.settle(output, |_| true);
    }

    pub(super) fn settle(
        &mut self,
        output: &WorkerOutput,
        queued: impl Fn(&InternalOrderId) -> bool,
    ) {
        let mut blocked = HashSet::new();
        self.0.retain_mut(|request| {
            if matches!(request.state, State::Queued) && !queued(&request.id) {
                request.state = State::Ready(Default::default());
            }
            if let State::Ready(timing) = request.state
                && !blocked.contains(&request.id)
            {
                output.time(request.id.clone(), timing);
                return false;
            }
            blocked.insert(request.id.clone());
            true
        });
    }

    pub(super) fn drain(&mut self, output: &WorkerOutput) {
        for request in self.0.drain(..) {
            let timing = match request.state {
                State::Queued => Default::default(),
                State::Ready(timing) | State::Poll(_, timing) => timing,
            };
            output.time(request.id, timing);
        }
    }
}
