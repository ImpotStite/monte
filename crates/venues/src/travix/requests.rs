//! Requests the Travix worker has queued or sent.
//!
//! Submits and cancels go out concurrently, and neither can use up the other's
//! limit: a stuck submit must never delay a cancel. A submit is only prepared,
//! and so tracked, when it is sent. One still queued can be refused outright.

use super::rest::{OrderAck, PlaceOrderBody, RestClient, UserTradeRecord};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{CancelOrderRequest, RejectReason, SubmitOrderRequest};
use std::collections::VecDeque;
use std::time::Duration;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;

/// The default for `max_requests_in_flight`: the most submits, and separately
/// the most cancels, awaiting a reply at once.
pub(super) const DEFAULT_MAX_IN_FLIGHT: usize = 16;
/// How long REST may lag behind a reported fill, or take to answer one trade
/// read, before the worker recovers.
const TRADE_LAG_LIMIT: Duration = Duration::from_secs(2);
const FIRST_TRADE_RETRY: Duration = Duration::from_millis(50);
const MAX_TRADE_RETRY: Duration = Duration::from_millis(400);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriteKind {
    Submit,
    Cancel,
}

/// The outcome of one submit or cancel.
pub(super) struct WriteDone {
    pub(super) kind: WriteKind,
    pub(super) id: InternalOrderId,
    pub(super) send_start_ts: Timestamp,
    /// When the reply arrived, or the request failed.
    pub(super) reply_ts: Timestamp,
    pub(super) result: Result<Result<OrderAck, RejectReason>, String>,
}

pub(super) struct Writes {
    max_in_flight: usize,
    submits: VecDeque<SubmitOrderRequest>,
    cancels: VecDeque<CancelOrderRequest>,
    submits_sent: usize,
    cancels_sent: usize,
    sent: JoinSet<WriteDone>,
}

impl Writes {
    pub(super) fn new(max_in_flight: usize) -> Self {
        Self {
            max_in_flight,
            submits: VecDeque::new(),
            cancels: VecDeque::new(),
            submits_sent: 0,
            cancels_sent: 0,
            sent: JoinSet::new(),
        }
    }

    pub(super) fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    pub(super) fn queue_submit(&mut self, request: SubmitOrderRequest) {
        self.submits.push_back(request);
    }

    pub(super) fn queue_cancel(&mut self, request: CancelOrderRequest) {
        self.cancels.push_back(request);
    }

    pub(super) fn next_submit(&mut self) -> Option<SubmitOrderRequest> {
        (self.submits_sent < self.max_in_flight).then(|| self.submits.pop_front())?
    }

    pub(super) fn next_cancel(&mut self) -> Option<CancelOrderRequest> {
        (self.cancels_sent < self.max_in_flight).then(|| self.cancels.pop_front())?
    }

    /// Everything queued but not sent.
    pub(super) fn take_queued(&mut self) -> Vec<WorkerCommand> {
        let cancels = self.cancels.drain(..).map(WorkerCommand::Cancel);
        cancels
            .chain(self.submits.drain(..).map(WorkerCommand::Submit))
            .collect()
    }

    pub(super) fn send_submit(
        &mut self,
        rest: RestClient,
        token: String,
        id: InternalOrderId,
        body: PlaceOrderBody,
    ) {
        self.submits_sent += 1;
        self.sent.spawn(async move {
            let send_start_ts = now_timestamp_ns();
            let result = rest.place_order(&token, &body).await;
            WriteDone {
                kind: WriteKind::Submit,
                id,
                send_start_ts,
                reply_ts: now_timestamp_ns(),
                result,
            }
        });
    }

    pub(super) fn send_cancel(
        &mut self,
        rest: RestClient,
        token: String,
        id: InternalOrderId,
        venue_id: String,
        pair_id: i64,
    ) {
        self.cancels_sent += 1;
        self.sent.spawn(async move {
            let send_start_ts = now_timestamp_ns();
            let result = rest.cancel_order(&token, &venue_id, pair_id).await;
            WriteDone {
                kind: WriteKind::Cancel,
                id,
                send_start_ts,
                reply_ts: now_timestamp_ns(),
                result,
            }
        });
    }

    /// Whether every request sent has been answered.
    pub(super) fn all_answered(&self) -> bool {
        self.sent.is_empty()
    }

    /// The next answer, or `None` when nothing is in flight. Cancel-safe.
    pub(super) async fn next(&mut self) -> Option<Result<WriteDone, JoinError>> {
        let done = self.sent.join_next().await?;
        if let Ok(done) = &done {
            match done.kind {
                WriteKind::Submit => self.submits_sent -= 1,
                WriteKind::Cancel => self.cancels_sent -= 1,
            }
        }
        Some(done)
    }
}

type TradePage = Result<Vec<UserTradeRecord>, String>;

/// Reads trades after a reported fill, one read at a time. REST can lag behind
/// the private stream, so a read that misses a trade is retried briefly.
#[derive(Default)]
pub(super) struct TradeReads {
    read: JoinSet<TradePage>,
    /// A fill was reported since the last read began.
    wanted: bool,
    retry_at: Option<Instant>,
    retry_delay: Duration,
    missing_since: Option<Instant>,
}

impl TradeReads {
    pub(super) fn request(&mut self) {
        self.wanted = true;
    }

    /// Start a read if one is wanted and none is running.
    pub(super) fn start(&mut self, rest: &RestClient, token: &str, pair: &str) {
        if !self.wanted || !self.read.is_empty() {
            return;
        }
        self.wanted = false;
        self.retry_at = None;
        let (rest, token, pair) = (rest.clone(), token.to_owned(), pair.to_owned());
        self.read
            .spawn(async move {
                tokio::time::timeout(TRADE_LAG_LIMIT, rest.recent_trades(&token, &pair, 100))
                    .await
                    .unwrap_or_else(|_| Err("Travix trade read timed out".to_owned()))
            });
    }

    /// The next page, or `None` when no read is running. Cancel-safe.
    pub(super) async fn next(&mut self) -> Option<Result<TradePage, JoinError>> {
        self.read.join_next().await
    }

    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.retry_at
    }

    /// After a page: read again soon if a reported fill is `missing` from it,
    /// or a trade is `held` until its submit is answered. Returns `false` once
    /// fills have been missing too long. A held trade is not REST lagging.
    pub(super) fn settle(&mut self, missing: bool, held: bool) -> bool {
        let now = Instant::now();
        if !missing {
            self.missing_since = None;
        } else if now - *self.missing_since.get_or_insert(now) >= TRADE_LAG_LIMIT {
            return false;
        }
        if missing || held {
            self.retry_delay = (self.retry_delay * 2).clamp(FIRST_TRADE_RETRY, MAX_TRADE_RETRY);
            self.retry_at = Some(now + self.retry_delay);
        } else {
            self.retry_delay = Duration::ZERO;
        }
        true
    }
}
