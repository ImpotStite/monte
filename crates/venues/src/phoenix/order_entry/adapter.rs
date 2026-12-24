//! Order state for Phoenix order entry. The tracker turns the strategy's
//! requests into Phoenix instructions, and turns what the chain and the
//! `traderState` stream report back into order events. It does no I/O: the
//! session in `worker.rs` sends what it asks for and feeds it the answers.
//!
//! Phoenix orders carry no client order ID on the stream, so an order is
//! matched to its `traderState` row by side, price, and size, oldest first;
//! two orders alike in all three are interchangeable. Fills come from the
//! `tradeHistory` rows of each delta:
//!
//! - an order's taker fills carry the signature of the transaction that
//!   placed it, which takes liquidity with at most one order;
//! - a resting order's maker fills carry only a side and a price, so each
//!   delta's maker rows go to the orders of that side and price whose rows
//!   show them filling (a falling `sizeRemainingLots`, or a `closed` row),
//!   and then to orders placed in the same delta that never showed a row.
//!
//! A `closed` row repeats the order's last values, so what of a closed order
//! filled is what the maker rows say; the rest was cancelled or expired. A
//! fall in `sizeRemainingLots` no maker row covers is still a fill, without
//! the row's fee or time. Any position the session's fills do not add up to
//! for longer than [`POSITION_GRACE`] is fatal.

use super::instructions::{FifoOrderId, OrderPacket, PacketKind};
use super::reconcile::{failing_instruction, reject_reason};
use super::wire::SubaccountSnapshot;
use crate::units::DecimalStep;
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

/// How long after the stream reports a landed transaction's slot the
/// tracker settles what the transaction left open without a row: an
/// unfilled rest expires, a cancel that left the order resting is refused.
/// The server batches deltas for up to 500 ms.
pub(crate) const STREAM_FLUSH_GRACE: Duration = Duration::from_secs(1);
/// How long a landed transaction may wait for the stream to report its
/// slot. The server sends a snapshot at least every 30 s, so a stream that
/// has not reached the slot by then has lost the account.
pub(crate) const STREAM_LAG_LIMIT: Duration = Duration::from_secs(45);
/// How long the position may differ from what the fills add up to.
pub(crate) const POSITION_GRACE: Duration = Duration::from_secs(10);
/// Signatures remembered for matching late taker rows.
const SIGNATURES_KEPT: usize = 4096;
/// Fill IDs remembered so a repeated `tradeHistory` row is not a second fill.
pub(crate) const FILLS_KEPT: usize = 4096;

/// What a market's grid and fees are.
#[derive(Clone, Debug)]
pub(crate) struct MarketRules {
    pub symbol: String,
    pub instrument: InstrumentId,
    pub price_tick: DecimalStep,
    pub quantity_step: DecimalStep,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
    /// Only an explicit override for this liquidity replaces a reported fee.
    pub maker_fee_configured: bool,
    pub taker_fee_configured: bool,
}

impl MarketRules {
    fn ticks(&self, price: f64) -> Result<u64, RejectReason> {
        self.price_tick
            .quantize_positive(price, "price")
            .map(|(ticks, _)| ticks)
            .map_err(RejectReason::InvalidPrice)
    }

    fn lots(&self, quantity: f64) -> Result<u64, RejectReason> {
        self.quantity_step
            .quantize_positive(quantity, "quantity")
            .map(|(lots, _)| lots)
            .map_err(RejectReason::InvalidSize)
    }

    pub(crate) fn price(&self, ticks: u64) -> f64 {
        self.price_tick
            .format_units(ticks)
            .parse()
            .unwrap_or(f64::NAN)
    }

    pub(crate) fn quantity(&self, lots: i64) -> f64 {
        self.quantity_step
            .format_signed_units(i128::from(lots))
            .parse()
            .unwrap_or(f64::NAN)
    }

    /// The fee of a fill: the one it reports, unless the config set fees.
    pub(super) fn fee(
        &self,
        price: f64,
        quantity: f64,
        liquidity: FillLiquidity,
        reported: Option<f64>,
    ) -> f64 {
        let (bps, configured) = match liquidity {
            FillLiquidity::Passive => (self.maker_fee_bps, self.maker_fee_configured),
            _ => (self.taker_fee_bps, self.taker_fee_configured),
        };
        if let Some(fee) = reported.filter(|_| !configured) {
            return fee;
        }
        price * quantity * bps / 10_000.0
    }
}

/// One Phoenix instruction of a transaction, as the strategy asked for it.
#[derive(Clone, Debug)]
pub(crate) enum Op {
    Place {
        order: InternalOrderId,
        packet: OrderPacket,
    },
    Cancel {
        order: InternalOrderId,
        id: FifoOrderId,
    },
    CancelAll {
        orders: Vec<InternalOrderId>,
    },
}

impl Op {
    /// Whether the op can take liquidity. A transaction carries at most one,
    /// so its taker fills name their order.
    pub(crate) fn takes(&self) -> bool {
        match self {
            Self::Place { packet, .. } => packet.kind != PacketKind::PostOnly,
            _ => false,
        }
    }

    pub(crate) fn is_cancel_all(&self) -> bool {
        matches!(self, Self::CancelAll { .. })
    }

    /// The requests the strategy times this op's send by.
    pub(crate) fn timed_ids(&self) -> Vec<&InternalOrderId> {
        match self {
            Self::Place { order, .. } | Self::Cancel { order, .. } => vec![order],
            Self::CancelAll { orders } => orders.iter().collect(),
        }
    }

    pub(super) fn placed(&self) -> Option<&InternalOrderId> {
        match self {
            Self::Place { order, .. } => Some(order),
            _ => None,
        }
    }

    pub(super) fn cancelled(&self) -> Vec<&InternalOrderId> {
        match self {
            Self::Cancel { order, .. } => vec![order],
            Self::CancelAll { orders } => orders.iter().collect(),
            Self::Place { .. } => vec![],
        }
    }
}

/// A transaction sent, until its orders settle.
#[derive(Clone, Debug)]
pub(crate) struct SentTx {
    pub signature: String,
    pub blockhash: [u8; 32],
    pub last_valid_block_height: u64,
    pub ops: Vec<Op>,
    /// Instructions ahead of the first op's (the compute budget's).
    pub first_ix: usize,
    /// `true` when one Phoenix instruction (`PlaceMultiLimitOrder` or
    /// coalesced `CancelOrdersById`) carries every op in `ops`.
    pub coalesced: bool,
    /// The slot it landed in, and when that was learned.
    pub(super) landed: Option<(u64, Instant)>,
    /// When the stream first reported a slot at or past `landed`'s.
    pub(super) stream_reached: Option<Instant>,
}

impl SentTx {
    pub(crate) fn new(
        signature: String,
        blockhash: [u8; 32],
        last_valid_block_height: u64,
        ops: Vec<Op>,
        first_ix: usize,
        coalesced: bool,
    ) -> Self {
        Self {
            signature,
            blockhash,
            last_valid_block_height,
            ops,
            first_ix,
            coalesced,
            landed: None,
            stream_reached: None,
        }
    }

    /// The op at transaction instruction `ix`, as a Solana
    /// `InstructionError` counts them (the compute budget's included).
    /// Returns `None` for coalesced instructions so a failure is attributed
    /// to every op carried by that instruction.
    pub(crate) fn op_at(&self, ix: usize) -> Option<usize> {
        if self.coalesced {
            return None;
        }
        ix.checked_sub(self.first_ix)
            .filter(|&at| at < self.ops.len())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum State {
    Placing,
    Resting(u64),
    Done,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Cancel {
    None,
    /// Asked for before the order's row arrived; sent once it does.
    Deferred,
    /// Admitted, waiting for its transaction to go out.
    Sending,
    Sent(String),
}

#[derive(Clone, Debug)]
pub(super) struct Order {
    pub(super) ledger: crate::recovery::Order,
    pub(super) kind: PacketKind,
    pub(super) price_ticks: u64,
    pub(super) state: State,
    pub(super) placed_by: Option<String>,
    pub(super) cancel: Cancel,
}

impl Order {
    pub(super) fn sign(&self) -> i64 {
        match self.ledger.side {
            Side::Buy => 1,
            Side::Sell => -1,
        }
    }

    pub(super) fn unfilled(&self) -> u64 {
        self.ledger
            .quantity
            .saturating_sub(self.ledger.fills.executed())
    }

    pub(super) fn can_make_at(&self, side: Side, ticks: u64) -> bool {
        self.ledger.side == side
            && self.price_ticks == ticks
            && self.unfilled() > 0
            && self.kind != PacketKind::ImmediateOrCancel
            && match self.state {
                State::Placing => self.placed_by.is_some(),
                State::Resting(_) => true,
                State::Done => false,
            }
    }

    /// Whether `other` would match the same rows.
    pub(super) fn alike(&self, other: &Order) -> bool {
        self.ledger.side == other.ledger.side
            && self.kind == other.kind
            && self.price_ticks == other.price_ticks
            && self.ledger.quantity == other.ledger.quantity
    }
}

/// A cancel the tracker admitted.
pub(crate) enum CancelAdmit {
    Send(Op),
    /// Waits for the order's row.
    Deferred,
    Answered(Vec<OrderEvent>),
}

/// Why the tracker cannot go on.
#[derive(Debug)]
pub(crate) enum Fault {
    /// The stream skipped a delta: a fresh snapshot settles it.
    Resync(String),
    Fatal(String),
}

pub(crate) struct Tracker {
    pub(super) rules: MarketRules,
    pub(super) subaccount: u8,
    pub(super) sequence: Option<u64>,
    pub(super) venue_position: i64,
    pub(super) expected_position: i64,
    pub(super) drift_since: Option<Instant>,
    pub(super) orders: HashMap<InternalOrderId, Order>,
    /// FIFO order ID -> order, for orders resting on the book.
    pub(super) by_seq: HashMap<u64, InternalOrderId>,
    /// Terminal sequences, including startup cancels. Delayed rows must
    /// never match a new placement, even after a snapshot or order pruning.
    pub(super) terminal_seqs: HashSet<u64>,
    pub(super) txs: Vec<SentTx>,
    pub(super) signatures: VecDeque<String>,
    pub(super) deferred_ready: Vec<InternalOrderId>,
    pub(super) next_client_id: u128,
    pub(super) last_slot: u64,
    /// The `slotIndex` of the last message at `last_slot`.
    pub(super) last_slot_index: u64,
    /// The slot of the message being applied.
    pub(super) message_slot: u64,
    /// Maker lots filled from a falling `sizeRemainingLots` before any
    /// `tradeHistory` row showed them, by side and price ticks: a later
    /// maker row there is the same fill, not a new one. Keyed by whether
    /// the side is the bid, as `Side` does not hash.
    pub(super) fallback_lots: HashMap<(bool, u64), u64>,
    /// Why the tracker can no longer be trusted, found where no error can
    /// be returned; the next tick fails with it.
    pub(super) fatal: Option<String>,
    /// `tradeHistory` fill IDs already applied, oldest first.
    pub(super) seen_fills: HashSet<String>,
    pub(super) seen_fill_order: VecDeque<String>,
}

impl Tracker {
    pub(crate) fn new(rules: MarketRules, subaccount: u8, client_id_seed: u128) -> Self {
        Self {
            rules,
            subaccount,
            sequence: None,
            venue_position: 0,
            expected_position: 0,
            drift_since: None,
            orders: HashMap::new(),
            by_seq: HashMap::new(),
            terminal_seqs: HashSet::new(),
            txs: Vec::new(),
            signatures: VecDeque::new(),
            deferred_ready: Vec::new(),
            next_client_id: client_id_seed,
            last_slot: 0,
            last_slot_index: 0,
            message_slot: 0,
            fallback_lots: HashMap::new(),
            fatal: None,
            seen_fills: HashSet::new(),
            seen_fill_order: VecDeque::new(),
        }
    }

    pub(crate) fn rules(&self) -> &MarketRules {
        &self.rules
    }

    /// Seed only from a stream snapshot consistent with the confirmed
    /// startup sweep. An older snapshot can omit fills before the sweep.
    pub(crate) fn start(
        &mut self,
        snapshot: &SubaccountSnapshot,
        cursor: (u64, u64),
        cancelled_at: Option<u64>,
    ) -> Result<(), String> {
        let (slot, slot_index) = cursor;
        self.sequence = Some(snapshot.sequence);
        self.venue_position = snapshot.position_lots(&self.rules.symbol)?;
        self.expected_position = self.venue_position;
        self.last_slot = slot;
        self.last_slot_index = slot_index;
        if cancelled_at.is_some_and(|cancelled| slot < cancelled) {
            return Err(format!(
                "Phoenix startup snapshot at slot {slot} predates the cancel-all"
            ));
        }
        if let Some(row) = snapshot.orders_in(&self.rules.symbol).next() {
            return Err(format!(
                "Phoenix {} lists an order startup did not cancel ({:?} {} lots at {} \
                 ticks, sequence {}) in the stream's snapshot at slot {slot}",
                self.rules.symbol,
                row.side,
                row.size_remaining_lots,
                row.price_ticks,
                row.order_sequence_number
            ));
        }
        Ok(())
    }

    pub(crate) fn position_lots(&self) -> i64 {
        self.venue_position
    }

    /// Whether any order may still rest or be placed: what a cancel-all at
    /// shutdown is for.
    pub(crate) fn has_live_orders(&self) -> bool {
        self.orders.values().any(|order| order.state != State::Done)
    }

    /// Count transactions independently of the stream's order state: a
    /// provisional row may have matched another placement.
    pub(super) fn pending_placements(&self) -> usize {
        self.txs
            .iter()
            .filter(|tx| tx.landed.is_none() && tx.ops.iter().any(|op| op.placed().is_some()))
            .count()
    }

    pub(super) fn pending_sweep(&self) -> bool {
        self.txs
            .iter()
            .any(|tx| tx.landed.is_none() && tx.ops.iter().any(Op::is_cancel_all))
    }

    /// Whether a request for `id` is still waiting to be sent.
    pub(crate) fn awaits_send(&self, id: &InternalOrderId) -> bool {
        self.orders
            .get(id)
            .is_some_and(|order| order.cancel == Cancel::Deferred)
    }

    fn client_id(&mut self) -> u128 {
        self.next_client_id = self.next_client_id.wrapping_add(1);
        self.next_client_id
    }

    fn packet(&mut self, request: &SubmitOrderRequest) -> Result<OrderPacket, RejectReason> {
        if request.instrument != self.rules.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "Phoenix order entry trades {}, not {}",
                self.rules.instrument, request.instrument
            )));
        }
        if self.orders.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "order {} was already submitted",
                request.internal_order_id
            )));
        }
        let ioc = request.order_type == OrderType::Ioc || request.time_in_force == TimeInForce::Ioc;
        let kind = match (ioc, request.post_only) {
            (true, true) => {
                return Err(RejectReason::InvalidOrder(
                    "an order cannot be both post-only and IOC".to_string(),
                ));
            }
            (true, false) => PacketKind::ImmediateOrCancel,
            (false, true) => PacketKind::PostOnly,
            (false, false) => PacketKind::Limit,
        };
        Ok(OrderPacket {
            kind,
            side: request.side,
            price_in_ticks: self.rules.ticks(request.price)?,
            num_base_lots: self.rules.lots(request.quantity)?,
            client_order_id: self.client_id(),
        })
    }

    fn insert_placing(&mut self, id: InternalOrderId, packet: &OrderPacket) {
        self.orders.insert(
            id.clone(),
            Order {
                ledger: crate::recovery::Order::submitted_lots(
                    id,
                    packet.side,
                    packet.num_base_lots,
                    packet.kind == PacketKind::ImmediateOrCancel,
                ),
                kind: packet.kind,
                price_ticks: packet.price_in_ticks,
                state: State::Placing,
                placed_by: None,
                cancel: Cancel::None,
            },
        );
    }

    pub(crate) fn admit_submit(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<Op, Vec<OrderEvent>> {
        match self.packet(request) {
            Ok(packet) => {
                self.insert_placing(request.internal_order_id.clone(), &packet);
                Ok(Op::Place {
                    order: request.internal_order_id.clone(),
                    packet,
                })
            }
            Err(reason) => Err(vec![OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }]),
        }
    }

    /// Why `id` cannot be cancelled now, or `None` if it rests.
    fn not_cancellable(&self, id: &InternalOrderId) -> Option<RejectReason> {
        match self.orders.get(id) {
            None => Some(RejectReason::OrderNotLive(format!(
                "Phoenix order {id} is unknown"
            ))),
            Some(order) if order.state == State::Done => {
                if order.ledger.fills.executed() >= order.ledger.quantity {
                    Some(RejectReason::OrderAlreadyFilled)
                } else {
                    Some(RejectReason::OrderNotLive(format!(
                        "Phoenix order {id} is no longer live"
                    )))
                }
            }
            Some(order) if order.cancel != Cancel::None => Some(RejectReason::OrderNotLive(
                format!("a cancel of Phoenix order {id} is already pending"),
            )),
            Some(_) => None,
        }
    }

    pub(crate) fn admit_cancel(
        &mut self,
        request: &CancelOrderRequest,
        now: Timestamp,
    ) -> CancelAdmit {
        let id = &request.internal_order_id;
        if let Some(reason) = self.not_cancellable(id) {
            return CancelAdmit::Answered(vec![cancel_rejected(now, id, reason)]);
        }
        let order = self.orders.get_mut(id).expect("checked above");
        match order.state {
            State::Resting(seq) => {
                order.cancel = Cancel::Sending;
                CancelAdmit::Send(Op::Cancel {
                    order: id.clone(),
                    id: FifoOrderId {
                        price_in_ticks: order.price_ticks,
                        order_sequence_number: seq,
                    },
                })
            }
            _ => {
                order.cancel = Cancel::Deferred;
                CancelAdmit::Deferred
            }
        }
    }

    /// A shutdown's cancels: one `CancelAll` for every order resting, the
    /// rest answered or deferred.
    pub(crate) fn admit_cancel_all(
        &mut self,
        requests: &[CancelOrderRequest],
        now: Timestamp,
    ) -> (Option<Op>, Vec<OrderEvent>) {
        let mut orders = Vec::new();
        let mut events = Vec::new();
        for request in requests {
            match self.admit_cancel(request, now) {
                CancelAdmit::Send(_) => orders.push(request.internal_order_id.clone()),
                CancelAdmit::Deferred => {}
                CancelAdmit::Answered(answer) => events.extend(answer),
            }
        }
        let op = (!orders.is_empty()).then_some(Op::CancelAll { orders });
        (op, events)
    }

    /// Cancels deferred until their order's row arrived, now ready to send.
    pub(crate) fn take_ready_cancels(&mut self) -> Vec<Op> {
        std::mem::take(&mut self.deferred_ready)
            .into_iter()
            .filter_map(|id| {
                let order = self.orders.get_mut(&id)?;
                let State::Resting(seq) = order.state else {
                    return None;
                };
                order.cancel = Cancel::Sending;
                Some(Op::Cancel {
                    id: FifoOrderId {
                        price_in_ticks: order.price_ticks,
                        order_sequence_number: seq,
                    },
                    order: id,
                })
            })
            .collect()
    }

    /// `tx` went out, or may have.
    pub(crate) fn sent(&mut self, tx: SentTx) {
        for op in &tx.ops {
            if let Some(id) = op.placed()
                && let Some(order) = self.orders.get_mut(id)
            {
                order.placed_by = Some(tx.signature.clone());
            }
            for id in op.cancelled() {
                if let Some(order) = self.orders.get_mut(id)
                    && order.cancel == Cancel::Sending
                {
                    order.cancel = Cancel::Sent(tx.signature.clone());
                }
            }
        }
        if self.signatures.len() == SIGNATURES_KEPT {
            self.signatures.pop_front();
        }
        self.signatures.push_back(tx.signature.clone());
        self.txs.push(tx);
    }

    /// The transactions not yet landed: `(signature, blockhash, last valid
    /// block height)`.
    pub(crate) fn unlanded(&self) -> Vec<(String, [u8; 32], u64)> {
        self.txs
            .iter()
            .filter(|tx| tx.landed.is_none())
            .map(|tx| {
                (
                    tx.signature.clone(),
                    tx.blockhash,
                    tx.last_valid_block_height,
                )
            })
            .collect()
    }

    /// Refuse `ops`, none of which took effect: the op at `failing` with
    /// `reason`, the others as rolled back with it (all with `reason` when
    /// none is named).
    pub(crate) fn refuse(
        &mut self,
        ops: &[Op],
        reason: &RejectReason,
        failing: Option<usize>,
        signature: Option<&str>,
        now: Timestamp,
    ) -> Vec<OrderEvent> {
        let hash = signature.map(str::to_owned);
        let mut events = Vec::new();
        for (index, op) in ops.iter().enumerate() {
            let reason = match failing {
                Some(at) if at != index => RejectReason::BatchRolledBack,
                _ => reason.clone(),
            };
            match op {
                Op::Place { order, .. } => {
                    let accepted = self
                        .orders
                        .get(order)
                        .is_some_and(|order| order.ledger.venue().is_some());
                    // An acknowledged order took the row of an identical one
                    // whose transaction did land: it keeps the row and that
                    // transaction, and the twin is the one refused.
                    let order = match accepted.then(|| self.adopt_twin(order)) {
                        None => order.clone(),
                        Some(Some(twin)) => twin,
                        Some(None) => {
                            self.fatal.get_or_insert_with(|| {
                                format!(
                                    "Phoenix order {order} was acknowledged, but transaction {} \
                                     that placed it did not land",
                                    hash.as_deref().unwrap_or("(unsent)")
                                )
                            });
                            continue;
                        }
                    };
                    let refused = self.orders.remove(&order);
                    events.push(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: order.clone(),
                        reason,
                        transaction_hash: hash.clone(),
                    });
                    if refused.is_some_and(|refused| refused.cancel != Cancel::None) {
                        events.push(cancel_rejected(
                            now,
                            &order,
                            RejectReason::OrderNotLive(format!(
                                "Phoenix order {order} was never placed"
                            )),
                        ));
                    }
                }
                Op::Cancel { .. } | Op::CancelAll { .. } => {
                    for id in op.cancelled() {
                        let Some(order) = self.orders.get_mut(id) else {
                            continue;
                        };
                        // A fill or close can already have answered this cancel.
                        // A later cancel of the same ID belongs to its own tx.
                        let outstanding = match &order.cancel {
                            Cancel::Sending => signature.is_none(),
                            Cancel::Sent(sent) => signature == Some(sent.as_str()),
                            _ => false,
                        };
                        if outstanding {
                            order.cancel = Cancel::None;
                            events.push(cancel_rejected(now, id, reason.clone()));
                        }
                    }
                }
            }
        }
        events
    }

    /// The resting order `id`'s transaction did not land, so the row it
    /// rests under is an identical order's still being placed: `id` takes
    /// over that order's transaction, and the twin is returned to refuse.
    fn adopt_twin(&mut self, id: &InternalOrderId) -> Option<InternalOrderId> {
        let order = self.orders.get(id)?;
        order.ledger.venue()?;
        let twin = self
            .orders
            .iter()
            .filter(|(other, twin)| {
                *other != id
                    && twin.state == State::Placing
                    && twin.ledger.venue().is_none()
                    && twin.ledger.fills.executed() == 0
                    && twin.placed_by.as_deref().is_some_and(|signature| {
                        self.txs.iter().any(|tx| tx.signature == signature)
                    })
                    && twin.alike(order)
            })
            .min_by_key(|(_, twin)| {
                let signature = twin.placed_by.as_deref();
                (
                    !self.landed_by(signature, u64::MAX),
                    self.tx_position(signature),
                )
            })
            .map(|(twin, _)| twin.clone())?;
        let signature = self.orders[&twin].placed_by.clone();
        for op in self.txs.iter_mut().flat_map(|tx| tx.ops.iter_mut()) {
            if let Op::Place { order, .. } = op
                && *order == twin
            {
                *order = id.clone();
            }
        }
        self.orders.get_mut(id).expect("checked above").placed_by = signature;
        Some(twin)
    }

    pub(super) fn landed_after(&self, signature: Option<&str>, slot: u64) -> bool {
        self.txs.iter().any(|tx| {
            Some(tx.signature.as_str()) == signature
                && tx.landed.is_some_and(|(landed, _)| landed > slot)
        })
    }

    /// Whether `signature`'s transaction landed at or before `slot`.
    pub(super) fn landed_by(&self, signature: Option<&str>, slot: u64) -> bool {
        signature
            .and_then(|signature| self.txs.iter().find(|tx| tx.signature == signature))
            .and_then(|tx| tx.landed)
            .is_some_and(|(landed, _)| landed <= slot)
    }

    pub(super) fn tx_position(&self, signature: Option<&str>) -> usize {
        signature
            .and_then(|signature| self.txs.iter().position(|tx| tx.signature == signature))
            .unwrap_or(usize::MAX)
    }

    /// Whether `id`, being placed, has an identical order resting under a
    /// row whose own transaction has not landed: the row may be `id`'s.
    pub(super) fn twin_holds_row(&self, id: &InternalOrderId) -> bool {
        let Some(order) = self
            .orders
            .get(id)
            .filter(|order| order.state == State::Placing)
        else {
            return false;
        };
        self.orders.iter().any(|(other, twin)| {
            other != id
                && twin.ledger.venue().is_some()
                && twin.alike(order)
                && twin.placed_by.as_deref().is_some_and(|signature| {
                    self.txs
                        .iter()
                        .any(|tx| tx.signature == signature && tx.landed.is_none())
                })
        })
    }

    pub(super) fn clear_cancel(&mut self, id: &InternalOrderId) {
        if let Some(order) = self.orders.get_mut(id) {
            order.cancel = Cancel::None;
        }
    }

    fn take_tx(&mut self, signature: &str) -> Option<SentTx> {
        let at = self.txs.iter().position(|tx| tx.signature == signature)?;
        Some(self.txs.remove(at))
    }

    /// `signature` failed on chain with `err`.
    pub(crate) fn failed(
        &mut self,
        signature: &str,
        err: &Value,
        now: Timestamp,
    ) -> Vec<OrderEvent> {
        let Some(tx) = self.take_tx(signature) else {
            return Vec::new();
        };
        let failing = failing_instruction(err).and_then(|ix| tx.op_at(ix));
        let reason = reject_reason(err);
        self.refuse(&tx.ops, &reason, failing, Some(signature), now)
    }

    /// `signature` never landed: its blockhash expired, or the node refused it.
    pub(crate) fn not_landed(
        &mut self,
        signature: &str,
        reason: RejectReason,
        now: Timestamp,
    ) -> Vec<OrderEvent> {
        match self.take_tx(signature) {
            Some(tx) => self.refuse(&tx.ops, &reason, None, Some(signature), now),
            None => Vec::new(),
        }
    }

    /// `signature` landed in `slot`.
    pub(crate) fn landed(&mut self, signature: &str, slot: u64, at: Instant) {
        if let Some(tx) = self.txs.iter_mut().find(|tx| tx.signature == signature) {
            tx.landed.get_or_insert((slot, at));
        }
    }
}

pub(super) fn cancel_rejected(
    now: Timestamp,
    id: &InternalOrderId,
    reason: RejectReason,
) -> OrderEvent {
    OrderEvent::CancelRejected {
        timestamp: now,
        internal_order_id: id.clone(),
        reason,
        transaction_hash: None,
    }
}
