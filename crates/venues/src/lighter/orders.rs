//! The order state behind Lighter order entry, with no I/O: requests in,
//! signed transaction batches out; venue messages in, order events out.
//!
//! Each order gets a client order index before it is sent: this run's start
//! in ms times 100, plus a counter, so no run reuses one and an update for
//! another run's order is never taken for ours. Cancels name the order by it,
//! and so do the venue's order updates and trades, so an order can be
//! cancelled before the venue acknowledges it: the API key's transactions
//! execute in nonce order, so the cancel can never overtake its order.
//!
//! Requests queue until the session flushes them as one batch (`sendTxBatch`,
//! at most 50 transactions), cancels first, each transaction taking the API
//! key's next transaction nonce. Each key has its own pipeline and ordered
//! WebSocket. All keys share the account's orders and position.
//! A cancel, or cancel-all, of an order
//! still queued removes it locally and accepts the cancel, so neither its
//! placement nor its cancel is signed or sent. The batch's reply says only whether
//! the API server took it: a refusal consumes no nonce, so the next batch
//! reuses them. What each transaction did comes later, on three channels in
//! no guaranteed order between them:
//!
//! - `account_tx`: each transaction's outcome. One the sequencer refused
//!   before applying it (status failed) consumed no nonce, and every later
//!   transaction already sent fails with it, so the nonce is read again
//!   before the next batch. One applied with an error (`ae`, such as a
//!   duplicate client order index) consumed its nonce and did nothing;
//! - `account_orders`: each order's status and how much of it filled. An
//!   order that ends (filled or cancelled) ends only once its trades add up
//!   to what the venue says it filled, since a cancel can overtake the last
//!   trade's report;
//! - `account_all_trades`: fills. A trade names our client order index, so
//!   it always finds its order, acknowledged or not. A trade for an index
//!   this run did not issue is fatal, and so is one liquidating or
//!   deleveraging the account. A liquidation that fills our resting order
//!   liquidates another account, and is an ordinary fill.
//!
//! A post-only order that would cross is cancelled by the matching engine
//! (`canceled-post-only`): a rejection. An IOC that matched nothing, or only
//! in part, expires.

pub(super) mod recovery;
mod settle;
mod updates;

use super::signing::{LighterSigner, PrecomputedCommitment, refill::Refill};
use super::tx::{SignedTx, TimeInForce, Tx, TxContext};
use super::units::MarketUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;

/// The most transactions one `sendTxBatch` may carry.
pub(crate) const MAX_BATCH: usize = 50;
/// How long a transaction may wait to execute before the sequencer drops it:
/// the official SDK's default, 10 minutes less a second.
const TX_LIFETIME_MS: i64 = 10 * 60 * 1_000 - 1_000;
/// How long a resting order lives: the official SDK's default, 28 days.
const ORDER_LIFETIME_MS: i64 = 28 * 24 * 60 * 60 * 1_000;
/// The venue's code for a nonce it did not expect, and for a batch whose
/// nonces do not increase.
const INVALID_NONCE: i64 = 21104;
const NON_INCREASING_NONCE: i64 = 21105;
/// The venue's code for a signature that does not verify: our signing is
/// wrong, which no retry fixes.
const INVALID_SIGNATURE: i64 = 21120;
/// A send over the account's rate limit, refused with HTTP 429 on REST.
/// Lighter's own codes are five digits, so the status stands in for one.
pub(crate) const RATE_LIMITED: i64 = 429;
/// Lighter's API error code for rate limits and exhausted volume quota
/// (returned on WebSocket `jsonapi/sendtx` / `jsonapi/sendtxbatch` replies
/// and in REST 429 bodies).
pub(crate) const TOO_MANY_REQUESTS: i64 = 23000;
/// A trade's fee is a rate in millionths of its notional.
const FEE_RATE_SCALE: f64 = 1_000_000.0;

pub(crate) type ClientIndex = i64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CancelState {
    None,
    /// Waiting for the next flush.
    Queued,
    Sent,
}

#[derive(Debug)]
struct Order {
    core: crate::recovery::Order,
    time_in_force: TimeInForce,
    price: u32,
    submitted_ms: u64,
    /// Survives the loss of the transport's in-flight batch ledger.
    placement: Option<recovery::Placement>,
    /// The venue's order index, once an update or trade names it.
    order_index: Option<i64>,
    cancel: CancelState,
    /// Whether its cancel is the strategy's cancel-all for the market rather
    /// than one of its own.
    in_cancel_all: bool,
    /// Live closure timestamp. Recovery takes over publication at disconnect.
    ending: Option<Stamp>,
}

/// What one transaction of a batch does.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Carried {
    Place(ClientIndex),
    Cancel(ClientIndex),
    /// Only the cancels sent by this transaction roll back if it fails.
    CancelAll(Vec<ClientIndex>),
}

/// The most transactions kept in flight across pipelined batches at once,
/// matching Lighter's per-API-key nonce window.
pub(crate) const MAX_IN_FLIGHT_TXS: usize = 16;

/// A batch the session sends: `jsonapi/sendtx` (`sendTx`) for one transaction,
/// `jsonapi/sendtxbatch` (`sendTxBatch`) for more.
#[derive(Clone, Debug)]
pub(crate) struct OutgoingBatch {
    /// Request correlation ID for WebSocket `jsonapi/sendtx` / `jsonapi/sendtxbatch`.
    pub(crate) id: String,
    pub(crate) txs: Vec<SignedTx>,
    /// The strategy's requests it carries, by order, in the order it sends
    /// them: a placement or cancel each, and every request a cancel-all
    /// covers. Empty for a batch the strategy did not ask for.
    pub(crate) requests: Vec<InternalOrderId>,
}

impl OutgoingBatch {
    /// The REST form fields of the request: `(path, fields)`. Used for startup
    /// and shutdown/fatal cancel sweeps.
    pub(crate) fn request(&self) -> (&'static str, Vec<(&'static str, String)>) {
        match self.txs.as_slice() {
            [tx] => (
                "sendTx",
                vec![
                    ("tx_type", tx.tx_type.to_string()),
                    ("tx_info", tx.tx_info.clone()),
                ],
            ),
            txs => {
                let types: Vec<u8> = txs.iter().map(|tx| tx.tx_type).collect();
                let infos: Vec<&str> = txs.iter().map(|tx| tx.tx_info.as_str()).collect();
                (
                    "sendTxBatch",
                    vec![
                        ("tx_types", serde_json::to_string(&types).expect("numbers")),
                        ("tx_infos", serde_json::to_string(&infos).expect("strings")),
                    ],
                )
            }
        }
    }

    /// The WebSocket JSON frame for `jsonapi/sendtx` (single tx, raw JSON
    /// object `tx_info`) or `jsonapi/sendtxbatch` (stringified `tx_types` and
    /// `tx_infos` arrays).
    pub(crate) fn ws_message(&self) -> String {
        match self.txs.as_slice() {
            [tx] => {
                let mut out = String::with_capacity(64 + self.id.len() + tx.tx_info.len());
                let _ = write!(
                    out,
                    r#"{{"type":"jsonapi/sendtx","data":{{"id":"{}","tx_type":{},"tx_info":{}}}}}"#,
                    self.id, tx.tx_type, tx.tx_info
                );
                out
            }
            txs => {
                let infos_len: usize = txs.iter().map(|tx| tx.tx_info.len()).sum();
                // Double-escaping `tx_info` expands each `"` to `\\\"` (+2 bytes)
                // plus ~8 bytes per tx for framing and types.
                let mut out =
                    String::with_capacity(96 + self.id.len() + infos_len * 2 + txs.len() * 12);
                let _ = write!(
                    out,
                    r#"{{"type":"jsonapi/sendtxbatch","data":{{"id":"{}","tx_types":"["#,
                    self.id
                );
                for (i, tx) in txs.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    let _ = write!(out, "{}", tx.tx_type);
                }
                out.push_str(r#"]","tx_infos":"["#);
                for (i, tx) in txs.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(r#"\""#);
                    write_double_escaped_json_str(&mut out, &tx.tx_info);
                    out.push_str(r#"\""#);
                }
                out.push_str(r#"]"}}"#);
                out
            }
        }
    }
}

/// Write `s` as a JSON string nested inside an outer JSON string (equivalent
/// to `serde_json::to_string(&serde_json::to_string(&[s]))`'s inner element).
fn write_double_escaped_json_str(out: &mut String, s: &str) {
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let replacement = match b {
            b'"' => r#"\\\""#,
            b'\\' => r#"\\\\"#,
            0x00..=0x1f => {
                if start < i {
                    out.push_str(&s[start..i]);
                }
                let _ = write!(out, r#"\\u{:04x}"#, b);
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        if start < i {
            out.push_str(&s[start..i]);
        }
        out.push_str(replacement);
        start = i + 1;
    }
    if start < s.len() {
        out.push_str(&s[start..]);
    }
}

/// One batch awaiting its reply. Each entry stays `Some` until either
/// `on_send_reply` moves it into `executing` or an early `account_tx` frame
/// settles it first.
#[derive(Debug)]
struct InFlight {
    key: usize,
    id: String,
    first_nonce: i64,
    entries: Vec<(String, Option<Carried>)>,
}

/// How the API server answered a batch.
#[derive(Clone, Debug)]
pub(crate) enum SendReply {
    /// `code` 200: the server took every transaction, to execute in turn.
    Accepted(Value),
    /// The server refused the batch, which consumed no nonce.
    Refused { code: Option<i64>, message: String },
}

/// What to do with a cancel request.
#[derive(Debug, PartialEq)]
pub(crate) enum CancelAction {
    /// Queued for the next flush.
    Queued,
    /// A cancel is already requested.
    Deferred,
    /// The order had not been sent yet, so it was removed locally without
    /// hitting the wire.
    CancelledLocally,
    /// Nothing will be sent: the reason for a cancel rejection.
    Refused(RejectReason),
}

/// Slot zero is the single generic key or the maker key. Slot one, when
/// present, is the unrestricted key for non-post-only orders.
struct OrderKey {
    signer: LighterSigner,
    context: TxContext,
    next_nonce: Option<i64>,
    queued_places: Vec<ClientIndex>,
    queued_cancels: Vec<ClientIndex>,
}

impl OrderKey {
    fn new(signer: LighterSigner, context: TxContext, next_nonce: Option<i64>) -> Self {
        Self {
            signer,
            context,
            next_nonce,
            queued_places: Vec::new(),
            queued_cancels: Vec::new(),
        }
    }
}

pub(crate) struct LighterOrders {
    instrument: InstrumentId,
    units: MarketUnits,
    keys: Vec<OrderKey>,
    next_client_index: ClientIndex,
    next_request_id: u64,
    orders: HashMap<ClientIndex, Order>,
    indexes: HashMap<InternalOrderId, ClientIndex>,
    /// Whether a cancel-all for the market waits to be sent.
    queued_cancel_all: bool,
    in_flight: VecDeque<InFlight>,
    /// Transactions the API server took, by hash, until `account_tx` says
    /// what they did.
    executing: HashMap<String, (usize, Carried)>,
    /// A recovery cancel can drop even after trading resumes. Keep its signing
    /// key until the outcome arrives or the next recovery refreshes nonces.
    sweeps: HashMap<String, recovery::SweepEvidence>,
    /// Startup seeds only IDs. For trades counted by this session, keep
    /// the execution after its order and recovery episode have ended.
    seen_trades: HashMap<i64, Option<updates::Execution>>,
    /// The account's signed position in size units: as read at startup, then
    /// moved by every fill counted.
    position: i128,
}

impl LighterOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        units: MarketUnits,
        signer: LighterSigner,
        context: TxContext,
        now: Timestamp,
    ) -> Self {
        Self {
            instrument,
            units,
            keys: vec![OrderKey::new(signer, context, None)],
            next_client_index: (now / 1_000_000) as i64 * 100,
            next_request_id: 1,
            orders: HashMap::new(),
            indexes: HashMap::new(),
            queued_cancel_all: false,
            in_flight: VecDeque::new(),
            executing: HashMap::new(),
            sweeps: HashMap::new(),
            seen_trades: HashMap::new(),
            position: 0,
        }
    }

    pub(crate) fn units(&self) -> &MarketUnits {
        &self.units
    }

    pub(crate) fn context(&self) -> &TxContext {
        &self.keys[0].context
    }

    pub(crate) fn signer(&mut self) -> &mut LighterSigner {
        &mut self.keys[0].signer
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty()
    }

    pub(crate) fn position(&self) -> i128 {
        self.position
    }

    /// Start counting from the account's position as the venue reports it.
    pub(crate) fn set_position(&mut self, position: i128) {
        self.position = position;
    }

    /// Whether the nonce must be read from the venue before the next batch.
    #[cfg(test)]
    pub(crate) fn needs_nonce(&self) -> bool {
        self.keys[0].next_nonce.is_none()
    }

    pub(crate) fn set_next_nonce(&mut self, nonce: i64) {
        self.keys[0].next_nonce = Some(nonce);
    }

    pub(crate) fn add_taker(&mut self, signer: LighterSigner, index: u8, nonce: i64) {
        assert_eq!(self.keys.len(), 1);
        let context = TxContext {
            api_key_index: index,
            ..self.keys[0].context
        };
        self.keys.push(OrderKey::new(signer, context, Some(nonce)));
    }
    pub(crate) fn needs_precompute(&self) -> bool {
        self.keys.iter().any(|key| key.signer.needs_precompute())
    }
    pub(super) fn start_refill(&mut self, refill: &mut Refill) -> Result<(), String> {
        for (index, key) in self.keys.iter_mut().enumerate() {
            if key.signer.needs_precompute() {
                return refill.start(index, &mut key.signer);
            }
        }
        Ok(())
    }

    pub(super) fn finish_refill(&mut self, key: usize, item: PrecomputedCommitment) {
        self.keys[key].signer.install(item);
    }

    /// Pick up a completed refill even when commands continuously win select.
    pub(super) fn take_for_flush(
        &mut self,
        refill: &mut Refill,
        key: usize,
        now: Timestamp,
    ) -> Result<Option<OutgoingBatch>, String> {
        if let Some((destination, item)) = refill.try_next()? {
            self.finish_refill(destination, item);
        }
        self.take_for(key, now)
    }

    pub(crate) fn precompute_one(&mut self) -> Result<bool, String> {
        for key in &mut self.keys {
            if key.signer.precompute_one()? {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub(crate) fn reset_nonce(&mut self, key: usize, nonce: i64) {
        self.keys[key].next_nonce = Some(nonce);
    }
    pub(crate) fn nonce_unknown(&self, key: usize) -> bool {
        self.keys[key].next_nonce.is_none()
    }
    /// Whether queued requests are waiting for `key`'s nonce to be read again.
    pub(crate) fn refresh_needed(&self, key: usize) -> bool {
        self.nonce_unknown(key) && self.has_queued_for(key) && self.flight_count(key) == 0
    }
    /// Whether to read `key`'s nonce before anything is queued, so the next
    /// order does not wait for it. Not while a transaction sent on the key has
    /// yet to execute, including a recovery cancel: it may still use its
    /// nonce or be dropped.
    pub(crate) fn early_refresh_needed(&self, key: usize) -> bool {
        self.nonce_unknown(key)
            && self.flight_count(key) == 0
            && !self.executing.values().any(|(sent_on, _)| *sent_on == key)
            && !self.sweep_pending(key)
    }
    /// Queue `request`, or say why it cannot be sent.
    pub(crate) fn submit(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<(), RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "Lighter venue trades {}, not {}",
                self.instrument, request.instrument
            )));
        }
        if self.indexes.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal order ID {}",
                request.internal_order_id
            )));
        }
        let resting = matches!(
            (request.order_type, request.time_in_force),
            (OrderType::Limit, monte_core::TimeInForce::Gtc)
        );
        let time_in_force = match (resting, request.post_only) {
            (true, true) => TimeInForce::PostOnly,
            (true, false) => TimeInForce::GoodTillTime,
            (false, false) => TimeInForce::ImmediateOrCancel,
            (false, true) => {
                return Err(RejectReason::InvalidOrder(
                    "Lighter post-only orders must rest".to_owned(),
                ));
            }
        };
        let price = self
            .units
            .price(request.price)
            .map_err(RejectReason::InvalidPrice)?;
        let quantity = self
            .units
            .quantity(request.quantity)
            .map_err(RejectReason::InvalidSize)?;
        if quantity < self.units.min_base {
            return Err(RejectReason::InvalidSize(format!(
                "size {} is under Lighter {}'s minimum {}",
                request.quantity,
                self.units.symbol,
                self.units.quantity_value(self.units.min_base)
            )));
        }
        let notional = self.units.price_value(price) * self.units.quantity_value(quantity);
        if notional < self.units.min_quote {
            return Err(RejectReason::BelowMinimumValue(format!(
                "order worth {notional:.6} USDC is under Lighter's minimum {}",
                self.units.min_quote
            )));
        }
        let index = self.next_client_index;
        self.next_client_index += 1;
        self.indexes
            .insert(request.internal_order_id.clone(), index);
        let key = usize::from(self.keys.len() == 2 && time_in_force != TimeInForce::PostOnly);
        let mut core = crate::recovery::Order::submitted_lots(
            request.internal_order_id.clone(),
            request.side,
            quantity,
            time_in_force == TimeInForce::ImmediateOrCancel,
        );
        core.key = key;
        self.orders.insert(
            index,
            Order {
                core,
                time_in_force,
                price,
                placement: None,
                submitted_ms: now / 1_000_000,
                order_index: None,
                cancel: CancelState::None,
                in_cancel_all: false,
                ending: None,
            },
        );
        self.keys[key].queued_places.push(index);
        Ok(())
    }

    pub(crate) fn cancel(&mut self, request: &CancelOrderRequest) -> CancelAction {
        let Some(&index) = self.indexes.get(&request.internal_order_id) else {
            return CancelAction::Refused(RejectReason::OrderNotLive(format!(
                "Lighter order {} is not open",
                request.internal_order_id
            )));
        };
        let key = self.orders[&index].core.key;
        if let Some(pos) = self.keys[key]
            .queued_places
            .iter()
            .position(|&queued| queued == index)
        {
            self.keys[key].queued_places.remove(pos);
            self.remove(index);
            return CancelAction::CancelledLocally;
        }
        let order = self
            .orders
            .get_mut(&index)
            .expect("indexed orders are open");
        match order.cancel {
            CancelState::None => {
                order.cancel = CancelState::Queued;
                self.keys[key].queued_cancels.push(index);
                CancelAction::Queued
            }
            CancelState::Queued | CancelState::Sent => CancelAction::Deferred,
        }
    }

    /// The strategy's cancel-all for the market: one `CancelAllOrders` in the
    /// next batch for orders already sent. Orders still queued (unsent) are
    /// removed locally and returned as `CancelAccepted`; orders that are not
    /// open are returned as `CancelRejected`.
    pub(crate) fn cancel_all(
        &mut self,
        requests: &[CancelOrderRequest],
        now: Timestamp,
    ) -> Vec<OrderEvent> {
        let mut events = Vec::new();
        for request in requests {
            let Some(&index) = self.indexes.get(&request.internal_order_id) else {
                events.push(OrderEvent::CancelRejected {
                    timestamp: now,
                    internal_order_id: request.internal_order_id.clone(),
                    reason: RejectReason::OrderNotLive(format!(
                        "Lighter order {} is not open",
                        request.internal_order_id
                    )),
                    transaction_hash: None,
                });
                continue;
            };
            let key = self.orders[&index].core.key;
            if let Some(pos) = self.keys[key]
                .queued_places
                .iter()
                .position(|&queued| queued == index)
            {
                self.keys[key].queued_places.remove(pos);
                let order = self.remove(index);
                events.push(OrderEvent::CancelAccepted {
                    timestamp: now,
                    internal_order_id: order.core.id,
                    transaction_hash: None,
                });
                continue;
            }
            let order = self
                .orders
                .get_mut(&index)
                .expect("indexed orders are open");
            // A maker-key sweep can overtake a taker-key placement. Queue
            // an explicit cancel behind that placement on its own key.
            if key != 0 {
                if order.cancel == CancelState::None {
                    order.cancel = CancelState::Queued;
                    self.keys[key].queued_cancels.push(index);
                }
                continue;
            }
            // An order whose own cancel is already sent needs nothing more.
            if order.cancel != CancelState::Sent {
                order.cancel = CancelState::Queued;
                order.in_cancel_all = true;
                self.queued_cancel_all = true;
            }
        }
        events
    }

    /// Number of transactions currently awaiting their WebSocket send reply.
    #[cfg(test)]
    pub(crate) fn in_flight_tx_count(&self) -> usize {
        self.in_flight.iter().map(|batch| batch.entries.len()).sum()
    }

    /// Whether any batch is currently awaiting its WebSocket send reply.
    pub(crate) fn has_in_flight(&self) -> bool {
        !self.in_flight.is_empty()
    }

    /// Whether `id` matches an in-flight batch's request ID.
    pub(crate) fn has_in_flight_id(&self, id: &str) -> bool {
        self.in_flight.iter().any(|batch| batch.id == id)
    }

    fn flight_count(&self, key: usize) -> usize {
        self.in_flight
            .iter()
            .filter(|b| b.key == key)
            .map(|b| b.entries.len())
            .sum()
    }
    fn has_queued_for(&self, key: usize) -> bool {
        let queue = &self.keys[key];
        !queue.queued_places.is_empty()
            || !queue.queued_cancels.is_empty()
            || (key == 0 && self.queued_cancel_all)
    }
    #[cfg(test)]
    pub(crate) fn has_queued_requests(&self) -> bool {
        (0..self.keys.len()).any(|k| self.has_queued_for(k))
    }
    #[cfg(test)]
    pub(crate) fn can_send(&self) -> bool {
        self.has_queued_for(0)
            && self.keys[0].next_nonce.is_some()
            && self.flight_count(0) < MAX_IN_FLIGHT_TXS
    }

    /// Whether a request for `internal_order_id` still waits to be sent: its
    /// placement, or a cancel of it.
    pub(crate) fn is_queued(&self, internal_order_id: &InternalOrderId) -> bool {
        self.indexes.get(internal_order_id).is_some_and(|index| {
            self.keys[self.orders[index].core.key]
                .queued_places
                .contains(index)
                || self.orders[index].cancel == CancelState::Queued
        })
    }

    /// Sign what is queued into one batch, up to [`MAX_BATCH`]: cancels of
    /// orders already sent, then placements, then any market-wide cancel-all.
    /// Cancels of unsent orders are short-circuited locally before reaching
    /// here. An error is fatal: the signer refused to sign.
    #[cfg(test)]
    pub(crate) fn take_batch(&mut self, now: Timestamp) -> Result<Option<OutgoingBatch>, String> {
        self.take_for(0, now)
    }
    pub(crate) fn take_for(
        &mut self,
        key: usize,
        now: Timestamp,
    ) -> Result<Option<OutgoingBatch>, String> {
        let outstanding = self.flight_count(key);
        if !self.has_queued_for(key)
            || outstanding >= MAX_IN_FLIGHT_TXS
            || self.keys[key].next_nonce.is_none()
        {
            return Ok(None);
        }
        let mut carried = Vec::new();
        let cancels: Vec<ClientIndex> = std::mem::take(&mut self.keys[key].queued_cancels)
            .into_iter()
            .filter(|index| {
                self.orders.get(index).is_some_and(|order| {
                    order.cancel == CancelState::Queued && !order.in_cancel_all
                })
            })
            .collect();
        carried.extend(cancels.iter().map(|index| Carried::Cancel(*index)));
        let places: Vec<ClientIndex> = std::mem::take(&mut self.keys[key].queued_places)
            .into_iter()
            .filter(|index| self.orders.contains_key(index))
            .collect();
        carried.extend(places.iter().map(|index| Carried::Place(*index)));
        if key == 0 && std::mem::take(&mut self.queued_cancel_all) {
            carried.push(Carried::CancelAll(Vec::new()));
        }
        // Anything past the batch limit (or remaining pipelining window when
        // another batch is already in flight) waits for the next flush, in order.
        let limit = if outstanding == 0 {
            MAX_BATCH
        } else {
            MAX_IN_FLIGHT_TXS.saturating_sub(outstanding).min(MAX_BATCH)
        };
        let rest = carried.split_off(carried.len().min(limit));
        for entry in rest {
            match entry {
                Carried::Place(index) => self.keys[key].queued_places.push(index),
                Carried::Cancel(index) => self.keys[key].queued_cancels.push(index),
                Carried::CancelAll(_) => self.queued_cancel_all = true,
            }
        }
        if carried.is_empty() {
            return Ok(None);
        }
        self.sign_batch(key, carried, now).map(Some)
    }

    pub(crate) fn has_taker_gtc(&self) -> bool {
        self.orders
            .values()
            .any(|o| o.core.key == 1 && o.time_in_force == TimeInForce::GoodTillTime)
    }

    pub(crate) fn cancel_all_batch(
        &mut self,
        key: usize,
        now: Timestamp,
    ) -> Result<OutgoingBatch, String> {
        for order in self.orders.values_mut() {
            if order.cancel == CancelState::Queued {
                order.in_cancel_all = true;
            }
        }
        for key in &mut self.keys {
            key.queued_cancels.clear();
        }
        self.queued_cancel_all = false;
        let batch = self.sign_batch(key, vec![Carried::CancelAll(Vec::new())], now)?;
        self.remember_sweep(key, &batch.txs);
        Ok(batch)
    }

    /// A batch cancelling `order_indexes` by the venue's order index, for the
    /// startup sweep of orders an earlier run left. It is not tracked: the
    /// sweep reads the account again to see what is left.
    pub(crate) fn startup_cancel_batch(
        &mut self,
        order_indexes: &[i64],
        now: Timestamp,
    ) -> Result<OutgoingBatch, String> {
        self.cancel_indexes(0, order_indexes, now)
    }

    pub(crate) fn cancel_indexes(
        &mut self,
        key: usize,
        order_indexes: &[i64],
        now: Timestamp,
    ) -> Result<OutgoingBatch, String> {
        let first_nonce = self.keys[key]
            .next_nonce
            .ok_or_else(|| "Lighter transaction nonce unknown".to_owned())?;
        let now_ms = (now / 1_000_000) as i64;
        let mut txs = Vec::with_capacity(order_indexes.len());
        for (offset, &index) in order_indexes.iter().enumerate() {
            let tx = Tx::CancelOrder {
                market_index: self.units.market_index,
                index,
            };
            let signing = &mut self.keys[key];
            txs.push(tx.sign(
                &signing.context,
                &mut signing.signer,
                first_nonce + offset as i64,
                now_ms + TX_LIFETIME_MS,
            )?);
        }
        self.remember_sweep(key, &txs);
        self.keys[key].next_nonce = Some(first_nonce + txs.len() as i64);
        let id = self.allocate_request_id();
        Ok(OutgoingBatch {
            id,
            txs,
            requests: Vec::new(),
        })
    }

    fn allocate_request_id(&mut self) -> String {
        let id = format!("tx-{}", self.next_request_id);
        self.next_request_id += 1;
        id
    }

    fn sign_batch(
        &mut self,
        key: usize,
        carried: Vec<Carried>,
        now: Timestamp,
    ) -> Result<OutgoingBatch, String> {
        let first_nonce = self.keys[key]
            .next_nonce
            .ok_or_else(|| "Lighter transaction nonce unknown".to_owned())?;
        let now_ms = (now / 1_000_000) as i64;
        let mut txs = Vec::with_capacity(carried.len());
        let mut entries = Vec::with_capacity(carried.len());
        let mut requests = Vec::new();
        for (offset, mut entry) in carried.into_iter().enumerate() {
            let tx = self.tx_for(&entry, now_ms);
            let signing = &mut self.keys[key];
            let signed = tx.sign(
                &signing.context,
                &mut signing.signer,
                first_nonce + offset as i64,
                now_ms + TX_LIFETIME_MS,
            )?;
            match entry {
                Carried::Cancel(index) => {
                    if let Some(order) = self.orders.get_mut(&index) {
                        order.cancel = CancelState::Sent;
                        requests.push(order.core.id.clone());
                    }
                }
                Carried::CancelAll(ref mut covered) => {
                    for (&index, order) in &mut self.orders {
                        if order.in_cancel_all && order.cancel == CancelState::Queued {
                            covered.push(index);
                            order.cancel = CancelState::Sent;
                            requests.push(order.core.id.clone());
                        }
                    }
                }
                Carried::Place(index) => {
                    let order = self.orders.get_mut(&index).unwrap();
                    order.placement = Some(recovery::Placement::new(key, &signed));
                    requests.push(order.core.id.clone());
                }
            }
            entries.push((signed.hash.clone(), Some(entry)));
            txs.push(signed);
        }
        self.keys[key].next_nonce = Some(first_nonce + txs.len() as i64);
        let id = self.allocate_request_id();
        self.in_flight.push_back(InFlight {
            key,
            id: id.clone(),
            first_nonce,
            entries,
        });
        Ok(OutgoingBatch { id, txs, requests })
    }

    fn tx_for(&self, entry: &Carried, now_ms: i64) -> Tx {
        let market_index = self.units.market_index;
        match *entry {
            Carried::Place(index) => {
                let order = &self.orders[&index];
                Tx::CreateOrder {
                    market_index,
                    client_order_index: index,
                    base_amount: order.core.quantity as i64,
                    price: order.price,
                    is_ask: order.core.side == Side::Sell,
                    time_in_force: order.time_in_force,
                    order_expiry: match order.time_in_force {
                        TimeInForce::ImmediateOrCancel => 0,
                        _ => now_ms + ORDER_LIFETIME_MS,
                    },
                }
            }
            Carried::Cancel(index) => Tx::CancelOrder {
                market_index,
                index,
            },
            Carried::CancelAll(_) => Tx::CancelAllOrders {
                market_index: Some(market_index),
            },
        }
    }

    /// Take a transaction's `Carried` entry from `executing`, or from
    /// `in_flight` if its `account_tx` outcome arrived before the send reply.
    fn take_tracked_tx(&mut self, hash: &str) -> Option<(usize, Carried)> {
        if let Some(entry) = self.executing.remove(hash) {
            return Some(entry);
        }
        for batch in &mut self.in_flight {
            if let Some((_, entry)) = batch.entries.iter_mut().find(|(ours, _)| ours == hash)
                && let Some(taken) = entry.take()
            {
                return Some((batch.key, taken));
            }
        }
        None
    }

    /// The reply to the in-flight batch identified by `request_id`, parsed
    /// without constructing a `serde_json::Value` tree. An error is fatal.
    pub(crate) fn on_send_reply_view(
        &mut self,
        request_id: &str,
        reply: SendReplyView<'_>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(pos) = self.in_flight.iter().position(|b| b.id == request_id) else {
            return Ok(Vec::new());
        };
        let batch = self.in_flight.remove(pos).expect("position valid");
        self.apply_send_reply_view(batch, reply, now)
    }

    /// A failed REST send has no socket reply to wait for. Its nonce may
    /// have been consumed, so the next sweep must read it from the venue.
    pub(super) fn abandon_sweep(&mut self, request_id: &str) {
        if let Some(pos) = self
            .in_flight
            .iter()
            .position(|batch| batch.id == request_id)
        {
            let batch = self.in_flight.remove(pos).expect("matched sweep");
            self.keys[batch.key].next_nonce = None;
        }
    }

    /// The reply to the in-flight batch identified by `request_id`. An error is fatal.
    pub(crate) fn on_send_reply_for(
        &mut self,
        request_id: &str,
        reply: SendReply,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(pos) = self.in_flight.iter().position(|b| b.id == request_id) else {
            return Ok(Vec::new());
        };
        let batch = self.in_flight.remove(pos).expect("position valid");
        self.apply_send_reply(batch, reply, now)
    }

    /// Convenience for tests that send one batch at a time without tracking IDs.
    #[cfg(test)]
    pub(crate) fn on_send_reply(
        &mut self,
        reply: SendReply,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(batch) = self.in_flight.pop_front() else {
            return Ok(Vec::new());
        };
        self.apply_send_reply(batch, reply, now)
    }

    fn apply_send_reply(
        &mut self,
        batch: InFlight,
        reply: SendReply,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        match reply {
            SendReply::Accepted(body) => {
                let hashes = reply_hashes(&body)
                    .into_iter()
                    .map(std::borrow::Cow::Owned)
                    .collect();
                self.apply_send_reply_view(
                    batch,
                    SendReplyView::Accepted { hashes, raw: &body },
                    now,
                )
            }
            SendReply::Refused { code, message } => self.apply_send_reply_view(
                batch,
                SendReplyView::Refused {
                    code,
                    message: std::borrow::Cow::Borrowed(&message),
                },
                now,
            ),
        }
    }

    fn apply_send_reply_view(
        &mut self,
        batch: InFlight,
        reply: SendReplyView<'_>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        match reply {
            SendReplyView::Accepted { hashes, raw } => {
                // The venue hashes what it received: a different hash means
                // it read another transaction than the one we signed.
                if !hashes.is_empty()
                    && hashes.len() == batch.entries.len()
                    && hashes
                        .iter()
                        .zip(&batch.entries)
                        .any(|(theirs, (ours, _))| theirs.trim_start_matches("0x") != ours)
                {
                    return Err(fatal(format!(
                        "Lighter hashed our transactions differently: {raw}"
                    )));
                }
                self.executing.extend(
                    batch
                        .entries
                        .into_iter()
                        .filter_map(|(hash, entry)| entry.map(|entry| (hash, (batch.key, entry)))),
                );
            }
            SendReplyView::Refused { code, message } => {
                if code == Some(INVALID_SIGNATURE) {
                    return Err(fatal(format!(
                        "Lighter refused our signature ({message}); signing is broken"
                    )));
                }
                // Nothing in the batch consumed a nonce. If later pipelined
                // batches are still in flight, or if `next_nonce` was already
                // cleared (e.g. by an earlier pipelined refusal or dropped tx),
                // keep `next_nonce` as `None` so we re-read the venue's nonce
                // once in-flight batches settle.
                let key = batch.key;
                let expected = batch.first_nonce + batch.entries.len() as i64;
                self.keys[key].next_nonce = if self.flight_count(key) == 0
                    && self.keys[key].next_nonce == Some(expected)
                    && !matches!(code, Some(INVALID_NONCE | NON_INCREASING_NONCE))
                {
                    Some(batch.first_nonce)
                } else {
                    None
                };
                let reason = refusal_reason(code, &message);
                // One bad placement refuses the whole batch, so a cancel sent
                // with it is not at fault and has to go again on its own.
                let rolled_back = !matches!(
                    reason,
                    RejectReason::NotSent(_) | RejectReason::RateLimited(_)
                ) && batch
                    .entries
                    .iter()
                    .any(|(_, entry)| matches!(entry, Some(Carried::Place(_))));
                for (_, entry) in batch.entries {
                    if let Some(entry) = entry {
                        let reason = match &entry {
                            Carried::Cancel(_) | Carried::CancelAll(_) if rolled_back => {
                                RejectReason::BatchRolledBack
                            }
                            _ => reason.clone(),
                        };
                        self.refuse(entry, reason, now, &mut events);
                    }
                }
            }
        }
        Ok(events)
    }

    /// One transaction did not happen: reject its order, or roll back its
    /// cancel, which leaves the order resting.
    fn refuse(
        &mut self,
        entry: Carried,
        reason: RejectReason,
        timestamp: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        match entry {
            Carried::Place(index) => {
                if self
                    .orders
                    .get(&index)
                    .is_some_and(|order| order.core.venue().is_none())
                {
                    let order = self.remove(index);
                    events.push(VenueEvent::local(OrderEvent::Rejected {
                        timestamp,
                        internal_order_id: order.core.id,
                        reason,
                        transaction_hash: None,
                    }));
                }
            }
            Carried::Cancel(index) => {
                if let Some(order) = self.orders.get_mut(&index)
                    && order.ending.is_none()
                {
                    order.cancel = CancelState::None;
                    events.push(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp,
                        internal_order_id: order.core.id.clone(),
                        reason,
                        transaction_hash: None,
                    }));
                }
            }
            // Each order the strategy's cancel-all covered keeps resting.
            Carried::CancelAll(covered) => {
                for index in covered {
                    if let Some(order) = self.orders.get_mut(&index)
                        && order.in_cancel_all
                        && order.cancel == CancelState::Sent
                        && order.ending.is_none()
                    {
                        order.cancel = CancelState::None;
                        order.in_cancel_all = false;
                        events.push(VenueEvent::local(OrderEvent::CancelRejected {
                            timestamp,
                            internal_order_id: order.core.id.clone(),
                            reason: reason.clone(),
                            transaction_hash: None,
                        }));
                    }
                }
            }
        }
    }

    fn remove(&mut self, index: ClientIndex) -> Order {
        let order = self.orders.remove(&index).expect("removed orders are open");
        self.indexes.remove(&order.core.id);
        order
    }
}

/// Borrowed view of a WebSocket or REST send reply.
pub(crate) enum SendReplyView<'a> {
    Accepted {
        hashes: Vec<std::borrow::Cow<'a, str>>,
        raw: &'a dyn std::fmt::Display,
    },
    Refused {
        code: Option<i64>,
        message: std::borrow::Cow<'a, str>,
    },
}

/// The hashes a `sendTx` or `sendTxBatch` reply lists.
fn reply_hashes(body: &Value) -> Vec<String> {
    match &body["tx_hash"] {
        Value::String(hash) => vec![hash.clone()],
        Value::Array(hashes) => hashes
            .iter()
            .filter_map(|hash| hash.as_str().map(str::to_owned))
            .collect(),
        _ => Vec::new(),
    }
}

/// Why the API server refused a batch, by its code.
fn refusal_reason(code: Option<i64>, message: &str) -> RejectReason {
    let text = match code {
        Some(code) => format!("Lighter refused ({code}): {message}"),
        None => format!("Lighter refused: {message}"),
    };
    match code {
        // Not the order's fault: the batch can go again under the right
        // nonce.
        Some(INVALID_NONCE | NON_INCREASING_NONCE) => RejectReason::NotSent(text),
        // The strategy backs off the venue rather than stopping.
        Some(RATE_LIMITED | TOO_MANY_REQUESTS) => RejectReason::RateLimited(text),
        // The same order fails the same way every time, so these count as
        // local checks and stop a strategy that keeps sending them.
        Some(21702) => RejectReason::InvalidPrice(text),
        Some(21701 | 21706) => RejectReason::InvalidSize(text),
        Some(21727 | 21728 | 21704 | 21705 | 21743) => RejectReason::InvalidOrder(text),
        // Margin, and anything else.
        _ => RejectReason::VenueError(text),
    }
}

fn fatal(message: String) -> ExecutionError {
    ExecutionError::new(message)
}
