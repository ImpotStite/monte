//! The order state behind Hyperliquid order entry, with no I/O: requests in,
//! signed websocket `post`s out; venue messages in, order events out.
//!
//! Each fresh submit gets a cloid, our 128-bit client order ID:
//! this run's start time in the high 64 bits and a counter in the low 64, so
//! no run reuses one and an update for another run's order is never taken
//! for ours. The venue's `oid` comes from the placement reply or the first
//! order update, and fills name only the `oid`.
//!
//! Requests queue until the session flushes them, then go out as few actions
//! as possible: one `cancelByCloid` for every queued cancel, and one `order`
//! per time in force (post-only orders apart, as the venue prioritizes
//! batches of only them). Each action takes one action nonce and one
//! signature however many orders it carries. It does not spare the address
//! request budget: the venue counts each order in a batch.
//!
//! Three streams speak about an order, in no guaranteed order between them:
//! the placement reply, `orderUpdates`, and `userFills`. So:
//!
//! - an order is accepted by whichever of the reply and an update names its
//!   `oid` first. For shared cloids the post reply identifies the request;
//! - an update that ends an order (canceled, or filled) carries how much of
//!   it filled, and the order ends only once its fills add up to that: a
//!   cancel can overtake the last fill's report;
//! - a fill for an `oid` not yet known waits while any placement is
//!   unacknowledged, since it may be that order's; otherwise it is a fill
//!   this strategy did not place, which is fatal.
//!
//! An IOC that matches nothing expires rather than being rejected: the venue
//! calls it a rejection, but it is no fault of the order's.
//!
//! A cancel goes out at the next flush, even while its order's placement is
//! unanswered: it names the order by cloid, so it needs no `oid`. A cancel
//! requested before its placement is sent cancels the order locally without
//! sending either to the venue. The venue was not seen to apply a cancel ahead
//! of the placement sent before it (80 of 80 on testnet), but in case it does,
//! a cancel sent before the acknowledgment and refused as [`ORDER_GONE`] while
//! the order has not ended is sent once more, at the acknowledgment if there
//! is none yet. At most one cancel per wire cloid is in flight.
//!
//! A replace keeps the original wire cloid. Local keys still distinguish
//! every price and quantity. Post replies associate those keys with venue
//! oids, and terminal updates identify which order survived a race.

mod modify;
mod replies;
mod settle;
pub(crate) use settle::GroupPlan;

use super::signing::HyperliquidSigner;
use super::units::OrderUnits;
use super::wire::Wire;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::VenueTime;
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

/// Posts awaiting a reply, below the venue's limit of 100 per connection.
pub(crate) const MAX_POSTS_IN_FLIGHT: usize = 64;
/// Number of rows returned by historicalOrders.
const HISTORY_LIMIT: usize = 2000;
/// Completed orders with fills remembered for delayed open updates.
const RECENTLY_FILLED_OID_LIMIT: usize = 200;

/// Maximum entries in a single signed `order`, `cancelByCloid`, `cancel`, or
/// `batchModify` action, keeping every signed action safely below Hyperliquid's
/// per-action weight limit of 200 (`Signed action over weight limit of 200.`).
pub(crate) const MAX_BATCH_SIZE: usize = 50;

/// The venue's reply to a cancel whose order already left the book.
const ORDER_GONE: &str = "never placed, already canceled, or filled";
/// The start of the venue's reply to a post-only order that would cross.
const WOULD_CROSS: &str = "Post only order would have immediately matched";
/// The start of the venue's reply to an IOC that found nothing to match.
const IOC_MISSED: &str = "Order could not immediately match against any resting orders";
/// The start of the venue's reply to a price off its tick (`tickRejected`).
const OFF_TICK: &str = "Price must be divisible by tick size";
/// The start of the venue's reply to an order worth less than its minimum
/// value (`minTradeNtlRejected`).
const BELOW_MINIMUM_VALUE: &str = "Order must have minimum value";
/// The venue's reply to a modify whose old order it does not hold: never
/// placed yet, already cancelled, or filled.
const MODIFY_TARGET_GONE: &str = "Cannot modify canceled or filled order";
/// The start of the venue's reply to a modify whose old order it cancelled
/// but whose new order it refused; the reason follows.
const MODIFY_PLACEMENT_FAILED: &str = "Error placing new order during modify: ";

/// Whether the venue refused a request over one of its rate limits, so the
/// strategy's rate-limit backoff, not a reject policy, handles it:
///
/// - While its L1 is congested, an address may use only its previous day's
///   maker share of block space: "L1 is congested. Rate limited based on
///   master account maker share." (seen live).
/// - An address's cumulative request budget, one request per USDC traded:
///   "Too many cumulative requests sent ..." (from the venue's API; not yet
///   seen live).
///
/// See [rate limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits).
pub(crate) fn is_rate_limited(reason: &str) -> bool {
    reason.contains("Rate limited") || reason.starts_with("Too many cumulative requests")
}

pub(crate) type Cloid = u128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CancelState {
    None,
    /// Refused as sent ahead of its unacknowledged placement: sent again at
    /// the acknowledgment.
    Deferred,
    /// Waiting for the next flush.
    Queued,
    Sent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndKind {
    Filled,
    /// By our cancel, or by the venue on its own.
    Cancelled,
}

#[derive(Clone, Copy, Debug)]
struct Ending {
    kind: EndKind,
    /// How much the venue says the order filled before it ended, in lots.
    venue_filled: u64,
    at: Stamp,
}

/// How long after the post's reply, which accepts the order on our clock,
/// the venue's `open` update has to bring the accept's venue time. The
/// update follows the reply on the same socket.
pub(crate) const ACCEPT_WAIT_NS: Timestamp = 200 * 1_000_000;

#[derive(Debug)]
struct Order {
    wire_cloid: Cloid,
    /// A modify was sent in place of this order. Its cancellation is
    /// provisional until we know which oid actually left the book.
    replacing: bool,
    /// Orders known to have landed before this modify was sent.
    predecessors: Vec<Cloid>,
    internal_order_id: InternalOrderId,
    side: Side,
    tif: &'static str,
    price: String,
    /// In lots.
    quantity: u64,
    submitted_ms: u64,
    oid: Option<u64>,
    /// The placement has had no reply or update yet.
    placing: bool,
    /// The placement, or the modify carrying it, has been posted.
    placement_sent: bool,
    accepted: bool,
    /// When the post's reply accepted the order, while the accept's venue
    /// time waits for the venue's `open` update; see [`ACCEPT_WAIT_NS`].
    venue_time_due: Option<Timestamp>,
    cancel: CancelState,
    /// The cancel in flight was sent before the placement was acknowledged,
    /// and has not been sent again.
    cancel_early: bool,
    /// Filled so far, in lots.
    filled: u64,
    ending: Option<Ending>,
}

/// An explicit cancel can outlive the local order that requested it.
/// Keep the request ID for send timing even after that order is removed.
#[derive(Debug)]
struct CancelTarget {
    wire: Cloid,
    key: Cloid,
    request_id: Option<InternalOrderId>,
}

/// What a sent post carried, to read its reply by.
#[derive(Debug)]
enum Batch {
    Place(Vec<Cloid>),
    Cancel(Vec<CancelTarget>),
    /// Each modify's old and new order.
    Modify(Vec<(Cloid, Cloid)>),
}

impl Batch {
    fn len(&self) -> usize {
        match self {
            Self::Place(cloids) => cloids.len(),
            Self::Cancel(targets) => targets.len(),
            Self::Modify(pairs) => pairs.len(),
        }
    }
}

/// A signed websocket post, and the strategy's requests it carries, by
/// order, in the order it sends them: for a modify, the new order.
#[derive(Debug)]
pub(crate) struct Post {
    pub(crate) id: u64,
    pub(crate) text: String,
    pub(crate) requests: Vec<InternalOrderId>,
}

/// What to do with a cancel request.
#[derive(Debug, PartialEq)]
pub(crate) enum CancelAction {
    /// Queued for the next flush.
    Queued,
    /// A cancel already requested for the order decides the outcome.
    Deferred,
    /// The order had not been sent yet, so it was removed locally without
    /// hitting the wire.
    CancelledLocally(Vec<InternalOrderId>),
    /// Nothing will be sent: the reason for a cancel rejection.
    Refused(RejectReason),
}

pub(crate) struct HyperliquidOrders {
    instrument: InstrumentId,
    units: OrderUnits,
    signer: HyperliquidSigner,
    /// The account traded, lowercase: a fill liquidating it is fatal.
    account: String,
    /// The high 64 bits of every cloid this run issues.
    session: u64,
    next_sequence: u64,
    // Keys here and in batches are local, unique even across modifies.
    orders: HashMap<Cloid, Order>,
    groups: HashMap<Cloid, modify::ModifyGroup>,
    changed_groups: BTreeSet<Cloid>,
    cloids: HashMap<InternalOrderId, Cloid>,
    oids: HashMap<u64, Cloid>,
    /// Fills can end an order before the corresponding open update. Keep
    /// the venue ID even after the last member of a modify group is gone.
    recently_filled_oids: VecDeque<u64>,
    /// Live orders on this coin with no local request, e.g. from a previous run.
    /// Reconcile by venue ID without creating a strategy order or emitting an ack.
    unexpected_oids: BTreeSet<u64>,
    queued_places: Vec<Cloid>,
    /// Wire cloid and local target. The target may end before a slot opens.
    queued_cancels: Vec<CancelTarget>,
    /// Each queued modify's old and new order.
    queued_modifies: Vec<(Cloid, Cloid)>,
    /// Post IDs increase in send order. A missing reply must trigger
    /// recovery even while pongs and unrelated replies keep arriving.
    in_flight: BTreeMap<u64, (Timestamp, Batch)>,
    next_post_id: u64,
    /// Trade IDs already counted, so a fill that two streams report (or a
    /// recovery reads again) counts once.
    seen_fills: HashSet<u64>,
    /// Fills for an `oid` not yet known, while a placement is unacknowledged.
    parked_fills: Vec<Value>,
    /// Venue times for accepts already reported, for the worker to send
    /// ahead of the events they come with.
    venue_times: Vec<VenueTime>,
    /// The account's signed position, in lots: as read at startup, then moved
    /// by every fill counted.
    position: i128,
}

impl HyperliquidOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        units: OrderUnits,
        signer: HyperliquidSigner,
        account: &str,
        now: Timestamp,
    ) -> Self {
        Self {
            instrument,
            units,
            signer,
            account: account.to_ascii_lowercase(),
            session: now,
            next_sequence: 1,
            orders: HashMap::new(),
            groups: HashMap::new(),
            changed_groups: Default::default(),
            cloids: HashMap::new(),
            oids: HashMap::new(),
            recently_filled_oids: VecDeque::new(),
            unexpected_oids: Default::default(),
            queued_places: Vec::new(),
            queued_cancels: Vec::new(),
            queued_modifies: Vec::new(),
            in_flight: BTreeMap::new(),
            next_post_id: 1,
            seen_fills: HashSet::new(),
            parked_fills: Vec::new(),
            venue_times: Vec::new(),
            position: 0,
        }
    }

    pub(crate) fn units(&self) -> &OrderUnits {
        &self.units
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty() || !self.unexpected_oids.is_empty()
    }

    pub(crate) fn unexpected_oids(&self) -> &BTreeSet<u64> {
        &self.unexpected_oids
    }

    pub(crate) fn position(&self) -> i128 {
        self.position
    }

    /// Start counting from the account's position as the venue reports it.
    pub(crate) fn set_position(&mut self, position: i128) {
        self.position = position;
    }

    /// Queue `request`, or say why it cannot be sent.
    pub(crate) fn submit(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<(), RejectReason> {
        let cloid = self.open_order(request, now)?;
        self.queued_places.push(cloid);
        Ok(())
    }

    /// Allocate a unique local key. A modify inherits its wire cloid in replace.
    pub(super) fn open_order(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<Cloid, RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "Hyperliquid venue trades {}, not {}",
                self.instrument, request.instrument
            )));
        }
        if self.cloids.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal order ID {}",
                request.internal_order_id
            )));
        }
        let resting = matches!(
            (request.order_type, request.time_in_force),
            (OrderType::Limit, TimeInForce::Gtc)
        );
        let tif = match (resting, request.post_only) {
            (true, true) => "Alo",
            (true, false) => "Gtc",
            (false, false) => "Ioc",
            (false, true) => {
                return Err(RejectReason::InvalidOrder(
                    "Hyperliquid post-only orders must rest".to_owned(),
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
        let cloid = (Cloid::from(self.session) << 64) | Cloid::from(self.next_sequence);
        self.next_sequence += 1;
        self.cloids.insert(request.internal_order_id.clone(), cloid);
        self.orders.insert(
            cloid,
            Order {
                wire_cloid: cloid,
                replacing: false,
                predecessors: Vec::new(),
                internal_order_id: request.internal_order_id.clone(),
                side: request.side,
                tif,
                price,
                quantity,
                submitted_ms: now / 1_000_000,
                oid: None,
                placing: true,
                placement_sent: false,
                accepted: false,
                venue_time_due: None,
                cancel: CancelState::None,
                cancel_early: false,
                filled: 0,
                ending: None,
            },
        );
        Ok(cloid)
    }

    pub(crate) fn cancel(&mut self, request: &CancelOrderRequest) -> CancelAction {
        let Some(&cloid) = self.cloids.get(&request.internal_order_id) else {
            return CancelAction::Refused(RejectReason::OrderNotLive(format!(
                "Hyperliquid order {} is not open",
                request.internal_order_id
            )));
        };
        let order = self
            .orders
            .get_mut(&cloid)
            .expect("indexed orders are open");
        // A stale command can race a terminal update. A cancel by the
        // shared cloid would now target a different version.
        if order.ending.is_some() {
            return CancelAction::Deferred;
        }
        match order.cancel {
            CancelState::None => {
                if let Some(group) = self.groups.get_mut(&order.wire_cloid) {
                    group.cancel = modify::GroupCancel::Queued;
                }
                if !order.placement_sent {
                    return CancelAction::CancelledLocally(self.cancel_unsent(cloid));
                }
                order.cancel = CancelState::Queued;
                self.queued_cancels.push(CancelTarget {
                    wire: order.wire_cloid,
                    key: cloid,
                    request_id: Some(request.internal_order_id.clone()),
                });
                CancelAction::Queued
            }
            // The cancel already requested decides the outcome.
            CancelState::Deferred | CancelState::Queued | CancelState::Sent => {
                CancelAction::Deferred
            }
        }
    }

    /// Remove an unsent order (from `queued_places` or `queued_modifies`)
    /// locally. If it was the child of a queued modify, its already-sent
    /// parent still needs to be cancelled via `queued_cancels` if not yet
    /// ending.
    fn cancel_unsent(&mut self, target: Cloid) -> Vec<InternalOrderId> {
        let mut cancelled = Vec::new();
        if let Some(pos) = self.queued_places.iter().position(|&c| c == target) {
            self.queued_places.remove(pos);
            cancelled.push(self.remove(target).internal_order_id);
            return cancelled;
        }
        // An order not yet sent waits in one of the two queues; anywhere
        // else, nothing would ever answer its cancel.
        let modify = self
            .queued_modifies
            .iter()
            .position(|&(_, child)| child == target);
        debug_assert!(modify.is_some(), "an unsent order is in no queue");
        let Some(pos) = modify else {
            return cancelled;
        };
        let (parent, _) = self.queued_modifies.remove(pos);
        let removed = self.remove(target);
        cancelled.push(removed.internal_order_id);
        self.queued_cancels.push(CancelTarget {
            wire: removed.wire_cloid,
            key: parent,
            // The child was canceled locally. The parent cancel is automatic.
            request_id: None,
        });
        let Some(parent_order) = self.orders.get_mut(&parent) else {
            return cancelled;
        };
        debug_assert!(
            parent_order.placement_sent,
            "queued modify parent must already have been sent"
        );
        if parent_order.ending.is_none() {
            parent_order.replacing = false;
            parent_order.cancel = CancelState::Queued;
        }
        cancelled
    }

    /// Whether `internal_order_id` is tracked and its placement or modify has
    /// not yet been sent over the wire.
    pub(crate) fn has_unsent_order(&self, internal_order_id: &InternalOrderId) -> bool {
        self.cloids
            .get(internal_order_id)
            .and_then(|cloid| self.orders.get(cloid))
            .is_some_and(|order| !order.placement_sent)
    }

    /// Whether a request for `internal_order_id` still waits to be posted:
    /// its placement, a modify carrying it, or a cancel of it.
    pub(crate) fn is_queued(&self, internal_order_id: &InternalOrderId) -> bool {
        self.cloids.get(internal_order_id).is_some_and(|cloid| {
            self.queued_places.contains(cloid)
                || self.queued_modifies.iter().any(|(_, child)| child == cloid)
        }) || self
            .queued_cancels
            .iter()
            .any(|target| target.request_id.as_ref() == Some(internal_order_id))
    }

    pub(crate) fn has_queued(&self) -> bool {
        !self.queued_places.is_empty()
            || !self.queued_cancels.is_empty()
            || !self.queued_modifies.is_empty()
    }

    /// Sign the queued requests into websocket posts: cancels of placements
    /// already sent, modifies, then placements, chunked to at most
    /// [`MAX_BATCH_SIZE`] entries per signed action. Cancels of unsent
    /// placements are short-circuited locally before reaching here. Requests
    /// past the in-flight limit wait for replies. An error is fatal: the signer
    /// refused to sign.
    pub(crate) fn take_posts(&mut self, now: Timestamp) -> Result<Vec<Post>, String> {
        let mut posts = Vec::new();
        let mut ready: Vec<_> = std::mem::take(&mut self.queued_cancels)
            .into_iter()
            .filter(|target| {
                if let Some(group) = self.groups.get(&target.wire) {
                    // The cloid is established even when the surviving
                    // version has no oid yet. Its reply can follow the cancel.
                    matches!(group.cancel, modify::GroupCancel::Queued)
                        && group
                            .members
                            .iter()
                            .any(|id| self.orders[id].ending.is_none())
                } else {
                    self.orders.get(&target.key).is_some_and(|order| {
                        order.cancel == CancelState::Queued && order.ending.is_none()
                    })
                }
            })
            .collect();
        while !ready.is_empty() && self.in_flight.len() < MAX_POSTS_IN_FLIGHT {
            let take = ready.len().min(MAX_BATCH_SIZE);
            let chunk = ready.drain(..take).collect();
            posts.push(self.cancel_post(chunk, now)?);
        }
        if !ready.is_empty() {
            self.queued_cancels.extend(ready);
        }
        self.modify_posts(now, &mut posts)?;
        for tif in ["Alo", "Gtc", "Ioc"] {
            if self.in_flight.len() >= MAX_POSTS_IN_FLIGHT {
                break;
            }
            let (mut batch, rest): (Vec<Cloid>, Vec<Cloid>) = std::mem::take(&mut self.queued_places)
                .into_iter()
                .filter(|cloid| self.orders.contains_key(cloid))
                .partition(|cloid| self.orders[cloid].tif == tif);
            while !batch.is_empty() && self.in_flight.len() < MAX_POSTS_IN_FLIGHT {
                let take = batch.len().min(MAX_BATCH_SIZE);
                let chunk: Vec<Cloid> = batch.drain(..take).collect();
                let orders = chunk.iter().map(|cloid| self.order_wire(*cloid)).collect();
                let action = Wire::Map(vec![
                    ("type", Wire::StaticStr("order")),
                    ("orders", Wire::Array(orders)),
                    ("grouping", Wire::StaticStr("na")),
                ]);
                posts.push(self.post(action, Some(Batch::Place(chunk)), now)?);
            }
            batch.extend(rest);
            self.queued_places = batch;
        }
        Ok(posts)
    }

    /// A failed write has an unknown outcome. Later signed posts in the
    /// same flush are still local until their own write starts.
    pub(crate) fn mark_sending(&mut self, id: u64) {
        let orders = &mut self.orders;
        let mut mark = |key| {
            orders
                .get_mut(key)
                .expect("prepared order is open")
                .placement_sent = true;
        };
        match &self.in_flight[&id].1 {
            Batch::Place(keys) => keys.iter().for_each(mark),
            Batch::Modify(pairs) => pairs.iter().for_each(|(_, child)| mark(child)),
            Batch::Cancel(_) => {}
        }
    }

    /// Sign a non-empty chunk of cancels into one websocket post.
    fn cancel_post(&mut self, targets: Vec<CancelTarget>, now: Timestamp) -> Result<Post, String> {
        let action = self.cancel_action(targets.iter().map(|target| target.wire));
        for &CancelTarget { wire, key, .. } in &targets {
            if let Some(order) = self.orders.get_mut(&key) {
                order.cancel = CancelState::Sent;
                // Only a fresh submit can be overtaken by a cancel.
                order.cancel_early = order.placing && key == wire;
            }
            if let Some(group) = self.groups.get_mut(&wire) {
                group.cancel = modify::GroupCancel::Sent;
            }
        }
        self.post(action, Some(Batch::Cancel(targets)), now)
    }

    fn order_wire(&self, cloid: Cloid) -> Wire {
        let order = &self.orders[&cloid];
        Wire::Map(vec![
            ("a", Wire::UInt(u64::from(self.units.asset))),
            ("b", Wire::Bool(order.side == Side::Buy)),
            ("p", Wire::Str(order.price.clone())),
            ("s", Wire::Str(self.units.quantity_text(order.quantity))),
            ("r", Wire::Bool(false)),
            (
                "t",
                Wire::Map(vec![(
                    "limit",
                    Wire::Map(vec![("tif", Wire::StaticStr(order.tif))]),
                )]),
            ),
            ("c", Wire::Str(cloid_text(order.wire_cloid))),
        ])
    }

    fn cancel_action(&self, cloids: impl Iterator<Item = Cloid>) -> Wire {
        let cancels = cloids
            .map(|cloid| {
                Wire::Map(vec![
                    ("asset", Wire::UInt(u64::from(self.units.asset))),
                    ("cloid", Wire::Str(cloid_text(cloid))),
                ])
            })
            .collect();
        Wire::Map(vec![
            ("type", Wire::StaticStr("cancelByCloid")),
            ("cancels", Wire::Array(cancels)),
            // Fast cancels are prioritized in the mempool and only reject
            // trigger orders, which this adapter never places.
            ("f", Wire::Bool(true)),
        ])
    }

    /// Sign `action` as a websocket post, remembering what it carried if its
    /// reply is to be read here.
    fn post(&mut self, action: Wire, batch: Option<Batch>, now: Timestamp) -> Result<Post, String> {
        let signed = self.signer.sign(action, now / 1_000_000)?;
        let id = self.next_post_id;
        self.next_post_id += 1;
        let requests = batch.as_ref().map_or_else(Vec::new, |batch| {
            let cloids: Vec<Cloid> = match batch {
                Batch::Place(cloids) => cloids.clone(),
                Batch::Cancel(targets) => {
                    return targets
                        .iter()
                        .filter_map(|target| target.request_id.clone())
                        .collect();
                }
                Batch::Modify(pairs) => pairs.iter().map(|(_, key)| *key).collect(),
            };
            cloids
                .iter()
                .filter_map(|cloid| self.orders.get(cloid))
                .map(|order| order.internal_order_id.clone())
                .collect()
        });
        if let Some(batch) = batch {
            self.in_flight.insert(id, (now, batch));
        }
        Ok(Post {
            id,
            text: post_message(id, &signed),
            requests,
        })
    }

    pub(super) fn oldest_post_sent(&self) -> Option<Timestamp> {
        self.in_flight.first_key_value().map(|(_, (sent, _))| *sent)
    }

    /// The body of a POST to `/exchange` carrying `action`, signed now.
    pub(crate) fn exchange_body(&mut self, action: Wire, now: Timestamp) -> Result<String, String> {
        let signed = self.signer.sign(action, now / 1_000_000)?;
        let mut out = String::with_capacity(512);
        signed.write_payload_json(&mut out);
        Ok(out)
    }

    /// Apply one raw JSON websocket text frame without constructing a
    /// `serde_json::Value` tree. An error is fatal: the venue did something
    /// this state cannot account for, such as filling an order this strategy
    /// did not place.
    pub(crate) fn on_text(
        &mut self,
        text: &str,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let envelope: WsEnvelope<'_> = serde_json::from_str(text).map_err(|error| {
            fatal(format!("Hyperliquid sent invalid JSON ({error}): {text}"))
        })?;
        let mut events = Vec::new();
        match (envelope.channel.as_deref(), envelope.data) {
            (Some("post"), Some(data)) => self.on_post_raw(data, now, &mut events)?,
            (Some("orderUpdates"), Some(data)) => {
                if let Ok(updates) = serde_json::from_str::<Vec<&RawValue>>(data.get()) {
                    for raw in updates {
                        let update: WsOrderUpdate<'_> =
                            serde_json::from_str(raw.get()).map_err(|error| {
                                fatal(format!("Hyperliquid order update invalid JSON ({error}): {raw}"))
                            })?;
                        let order = update.order.as_ref();
                        let view = OrderUpdateView {
                            coin: order.and_then(|o| o.coin.as_deref()),
                            cloid: order.and_then(|o| o.cloid.as_deref()),
                            oid: order.and_then(|o| o.oid),
                            orig_sz: order.and_then(|o| o.orig_sz.as_deref()),
                            sz: order.and_then(|o| o.sz.as_deref()),
                            status: update.status.as_deref().unwrap_or_default(),
                            status_timestamp: update.status_timestamp,
                            raw: &raw,
                        };
                        self.on_order_update_view(&view, now, &mut events)?;
                    }
                }
            }
            // The snapshot on subscribing repeats fills from before this
            // session; recovery reads the ones it missed itself.
            (Some("userFills"), Some(data)) => {
                if let Ok(user_fills) = serde_json::from_str::<WsUserFills<'_>>(data.get())
                    && !user_fills.is_snapshot
                {
                    for raw in user_fills.fills {
                        let fill: WsFill<'_> =
                            serde_json::from_str(raw.get()).map_err(|error| {
                                fatal(format!("Hyperliquid fill invalid JSON ({error}): {raw}"))
                            })?;
                        let liquidated_user = fill
                            .liquidation
                            .filter(|liq| liq.get() != "null")
                            .map(|liq| {
                                serde_json::from_str::<WsLiquidation<'_>>(liq.get())
                                    .ok()
                                    .and_then(|parsed| parsed.liquidated_user)
                            });
                        let view = FillView {
                            liquidated_user: liquidated_user.as_ref().map(|u| u.as_deref()),
                            coin: fill.coin.as_deref(),
                            tid: fill.tid,
                            oid: fill.oid,
                            side: fill.side.as_deref(),
                            sz: fill.sz.as_deref(),
                            px: fill.px.as_deref(),
                            fee: fill.fee.as_deref(),
                            time: fill.time,
                            crossed: fill.crossed,
                            raw: &raw,
                        };
                        self.apply_fill_view(&view, now, &mut events, || {
                            serde_json::from_str::<Value>(raw.get()).map_err(|error| {
                                fatal(format!("Hyperliquid invalid fill JSON ({error}): {raw}"))
                            })
                        })?;
                    }
                }
            }
            (Some("error"), data) => {
                let detail = data.map_or("null", RawValue::get);
                return Err(fatal(format!("Hyperliquid websocket error: {detail}")));
            }
            _ => {}
        }
        self.reconcile_modifies(now, &mut events)?;
        self.check_parked_fills()?;
        Ok(events)
    }

    /// Apply one message from the websocket. An error is fatal: the venue did
    /// something this state cannot account for, such as filling an order this
    /// strategy did not place.
    #[cfg(test)]
    pub(crate) fn on_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        let data = &message["data"];
        match message["channel"].as_str() {
            Some("post") => self.on_post(data, now, &mut events)?,
            Some("orderUpdates") => {
                for update in data.as_array().into_iter().flatten() {
                    self.on_order_update(update, now, &mut events)?;
                }
            }
            // The snapshot on subscribing repeats fills from before this
            // session; recovery reads the ones it missed itself.
            Some("userFills") if data["isSnapshot"] != true => {
                for fill in data["fills"].as_array().into_iter().flatten() {
                    self.apply_fill(fill, now, &mut events)?;
                }
            }
            Some("error") => {
                return Err(fatal(format!("Hyperliquid websocket error: {data}")));
            }
            _ => {}
        }
        self.reconcile_modifies(now, &mut events)?;
        self.check_parked_fills()?;
        Ok(events)
    }

    /// The venue has the order, as `oid`: accept it, release a cancel waiting
    /// on the placement, and count fills that waited for its `oid`. Accepted
    /// on our clock, by the post's reply, the accept's venue time follows
    /// with the venue's `open` update, up to [`ACCEPT_WAIT_NS`] later.
    fn acknowledge(
        &mut self,
        cloid: Cloid,
        oid: u64,
        at: Stamp,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get_mut(&cloid) else {
            return Ok(());
        };
        match order.oid {
            None => {
                order.oid = Some(oid);
                if self.oids.insert(oid, cloid).is_some() {
                    return Err(fatal(format!("Hyperliquid reused active oid {oid}")));
                }
                if self.groups.contains_key(&order.wire_cloid) {
                    self.changed_groups.insert(order.wire_cloid);
                }
            }
            Some(known) if known != oid => {
                return Err(fatal(format!(
                    "Hyperliquid reported order {} as oid {oid} after {known}",
                    order.internal_order_id
                )));
            }
            Some(_) => {}
        }
        if !order.accepted {
            order.accepted = true;
            let accepted = OrderEvent::Accepted {
                timestamp: at.timestamp(),
                internal_order_id: order.internal_order_id.clone(),
                venue_order_id: oid.to_string().into(),
                transaction_hash: None,
            };
            events.push(match at {
                Stamp::Venue(_) => VenueEvent::venue(accepted),
                Stamp::Local(timestamp) => {
                    order.venue_time_due = Some(timestamp);
                    VenueEvent::venue_time_follows(accepted)
                }
            });
        }
        // A buffered open can predate both the post reply and a fill.
        // Resolve its timestamp before a parked fill releases the accept.
        if order.venue_time_due.is_some() {
            let venue_ts = match at {
                Stamp::Venue(timestamp) => Some(timestamp),
                Stamp::Local(_) => self.groups.get(&order.wire_cloid).and_then(|group| {
                    group.waiting.iter().find_map(|update| {
                        if update["status"] == "open"
                            && update["order"]["oid"].as_u64() == Some(oid)
                            && let Stamp::Venue(timestamp) =
                                Stamp::from_ms(update["statusTimestamp"].as_u64(), now)
                        {
                            return Some(timestamp);
                        }
                        None
                    })
                }),
            };
            if let Some(timestamp) = venue_ts {
                order.venue_time_due = None;
                self.venue_times.push(VenueTime {
                    internal_order_id: order.internal_order_id.clone(),
                    venue_ts: Some(timestamp),
                });
            }
        }
        if order.placing {
            order.placing = false;
            if order.cancel == CancelState::Deferred {
                order.cancel = CancelState::Queued;
                self.queued_cancels.push(CancelTarget {
                    wire: order.wire_cloid,
                    key: cloid,
                    request_id: None,
                });
            }
        }
        let (waiting, rest): (Vec<Value>, Vec<Value>) = std::mem::take(&mut self.parked_fills)
            .into_iter()
            .partition(|fill| fill["oid"].as_u64() == Some(oid));
        self.parked_fills = rest;
        for fill in &waiting {
            self.apply_fill(fill, now, events)?;
        }
        Ok(())
    }

    /// Give up on the venue time of an order's accept: something else about
    /// the order, a fill or its end, is about to be reported, and the
    /// accept's `open` update has not come.
    fn release_venue_time(&mut self, cloid: Cloid) {
        let Some(order) = self.orders.get_mut(&cloid) else {
            return;
        };
        if order.venue_time_due.take().is_some() {
            self.venue_times.push(VenueTime {
                internal_order_id: order.internal_order_id.clone(),
                venue_ts: None,
            });
        }
    }

    /// Give up on the venue time of every accept whose `open` update has
    /// not come within [`ACCEPT_WAIT_NS`] of its reply.
    pub(crate) fn release_due_venue_times(&mut self, now: Timestamp) {
        let due: Vec<Cloid> = self
            .orders
            .iter()
            .filter(|(_, order)| {
                order
                    .venue_time_due
                    .is_some_and(|acked| now.saturating_sub(acked) >= ACCEPT_WAIT_NS)
            })
            .map(|(cloid, _)| *cloid)
            .collect();
        for cloid in due {
            self.release_venue_time(cloid);
        }
    }

    /// Give up on every accept's venue time: the venue is stopping.
    pub(crate) fn release_all_venue_times(&mut self) {
        let waiting: Vec<Cloid> = self
            .orders
            .iter()
            .filter(|(_, order)| order.venue_time_due.is_some())
            .map(|(cloid, _)| *cloid)
            .collect();
        for cloid in waiting {
            self.release_venue_time(cloid);
        }
    }

    /// When the earliest accept waiting for its venue time gives up, if any.
    pub(crate) fn next_accept_due(&self) -> Option<Timestamp> {
        self.orders
            .values()
            .filter_map(|order| order.venue_time_due)
            .min()
            .map(|acked| acked + ACCEPT_WAIT_NS)
    }

    /// The venue times found since the last call, to send ahead of the
    /// events that came with them.
    pub(crate) fn take_venue_times(&mut self) -> Vec<VenueTime> {
        std::mem::take(&mut self.venue_times)
    }

    /// The venue refused the placement.
    fn reject(
        &mut self,
        cloid: Cloid,
        reason: &str,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get(&cloid) else {
            return Ok(());
        };
        if order.accepted {
            return Err(fatal(format!(
                "Hyperliquid rejected order {} after accepting it: {reason}",
                order.internal_order_id
            )));
        }
        let order = self.remove(cloid);
        let text = format!("Hyperliquid: {reason}");
        let reason = if reason.starts_with(WOULD_CROSS) || reason == "badAloPxRejected" {
            RejectReason::PostOnlyWouldCross("post-only order would have crossed".to_owned())
        } else if reason.starts_with(OFF_TICK) || reason == "tickRejected" {
            // The same order fails the same way every time, so these count
            // as local checks and stop a strategy that keeps sending them.
            RejectReason::InvalidPrice(text)
        } else if reason.starts_with(BELOW_MINIMUM_VALUE) || reason == "minTradeNtlRejected" {
            RejectReason::BelowMinimumValue(text)
        } else if is_rate_limited(reason) {
            RejectReason::RateLimited(text)
        } else {
            // Insufficient margin, or any other refusal.
            RejectReason::VenueError(text)
        };
        events.push(at.event(OrderEvent::Rejected {
            timestamp: at.timestamp(),
            internal_order_id: order.internal_order_id,
            reason,
            transaction_hash: None,
        }));
        Ok(())
    }

    /// One `orderUpdates` entry, or the `order` of an `orderStatus` reply,
    /// which has the same shape.
    fn on_order_update(
        &mut self,
        update: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let order = &update["order"];
        let view = OrderUpdateView {
            coin: order["coin"].as_str(),
            cloid: order["cloid"].as_str(),
            oid: order["oid"].as_u64(),
            orig_sz: order["origSz"].as_str(),
            sz: order["sz"].as_str(),
            status: update["status"].as_str().unwrap_or_default(),
            status_timestamp: update["statusTimestamp"].as_u64(),
            raw: update,
        };
        self.on_order_update_view(&view, now, events)
    }

    fn untracked_update(&mut self, update: &OrderUpdateView<'_>) -> Result<(), ExecutionError> {
        if update.status == "open" {
            let oid = update.oid.ok_or_else(|| {
                fatal(format!(
                    "Hyperliquid open order without oid: {}",
                    update.raw
                ))
            })?;
            if self.recently_filled_oids.contains(&oid) {
                return Ok(());
            }
            if self.unexpected_oids.insert(oid) {
                eprintln!(
                    "Hyperliquid unexpected open order {oid} on {}",
                    self.units.coin
                );
            }
        } else if let Some(oid) = update.oid
            && self.unexpected_oids.contains(&oid)
        {
            match update.status {
                "filled" | "liquidatedCanceled" => {
                    return Err(fatal(format!(
                        "Hyperliquid unexpected order {oid} ended as {}",
                        update.status
                    )));
                }
                status
                    if matches!(status, "canceled" | "scheduledCancel")
                        || status.ends_with("Canceled") =>
                {
                    self.unexpected_oids.remove(&oid);
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn on_order_update_view(
        &mut self,
        update: &OrderUpdateView<'_>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if update.coin != Some(self.units.coin.as_str()) {
            return Ok(());
        }
        let Some(wire) = update.cloid.and_then(parse_cloid) else {
            if update.oid.is_some_and(|oid| self.oids.contains_key(&oid)) {
                return Ok(());
            }
            return self.untracked_update(update);
        };
        if update
            .oid
            .is_some_and(|oid| self.unexpected_oids.contains(&oid))
        {
            return self.untracked_update(update);
        }
        let cloid = if let Some(group) = self.groups.get_mut(&wire) {
            if let Some(&key) = update.oid.and_then(|oid| self.oids.get(&oid)) {
                if self.orders[&key].wire_cloid != wire {
                    return Err(fatal("Hyperliquid oid and cloid disagree".to_owned()));
                }
                key
            } else {
                // Only the post binds an ambiguous oid to a specific request.
                // Late updates for retired oids are discarded after all replies.
                if update.oid.is_none() {
                    return Err(fatal(format!("Hyperliquid order update without oid: {}", update.raw)));
                }
                if group.members.iter().any(|key| self.orders[key].placing) {
                    let value = serde_json::from_str(&update.raw.to_string())
                        .map_err(|e| fatal(format!("invalid order update: {e}")))?;
                    group.waiting.push(value);
                    return Ok(());
                }
                if update.oid.is_some_and(|oid| group.retired.contains(&oid)) {
                    return Ok(());
                }
                return self.untracked_update(update);
            }
        } else if self
            .orders
            .get(&wire)
            .is_some_and(|order| order.wire_cloid == wire)
        {
            wire
        } else {
            return self.untracked_update(update);
        };
        let at = Stamp::from_ms(update.status_timestamp, now);
        let Some(oid) = update.oid else {
            return Err(fatal(format!(
                "Hyperliquid order update without oid: {}",
                update.raw
            )));
        };
        let kind = match update.status {
            "open" => return self.acknowledge(cloid, oid, at, now, events),
            "filled" => EndKind::Filled,
            "liquidatedCanceled" => {
                return Err(fatal(format!(
                    "Hyperliquid cancelled an order in a liquidation: {}",
                    update.raw
                )));
            }
            // An IOC that found nothing to match expires; it is no reject.
            "canceled" | "scheduledCancel" | "iocCancelRejected" => EndKind::Cancelled,
            status if status.ends_with("Canceled") => EndKind::Cancelled,
            status if status == "rejected" || status.ends_with("Rejected") => {
                return self.reject(cloid, status, at, events);
            }
            // Trigger orders only.
            _ => return Ok(()),
        };
        let lots = |value: Option<&str>, field: &str| {
            value
                .ok_or_else(|| format!("no {field}"))
                .and_then(|text| self.units.reported_quantity(text))
                .map_err(|error| {
                    fatal(format!(
                        "Hyperliquid order update {error}: {}",
                        update.raw
                    ))
                })
        };
        let (original, remaining) = (lots(update.orig_sz, "origSz")?, lots(update.sz, "sz")?);
        let quantity = self.orders[&cloid].quantity;
        if original != quantity || remaining > original {
            return Err(fatal(format!(
                "Hyperliquid order update does not match the order's size {}: {}",
                self.units.quantity_text(quantity),
                update.raw
            )));
        }
        // Only an `open` update times the accept. One that ends the order
        // shows the venue had it, but its time is the end's: an accept it
        // brings is on our clock, and one waiting for its time gives up.
        self.acknowledge(cloid, oid, Stamp::Local(now), now, events)?;
        if let Some(order) = self.orders.get_mut(&cloid) {
            if self.groups.contains_key(&wire) {
                self.changed_groups.insert(wire);
                // A later request may have landed first. Its order is no
                // longer a quote, even if the fill stream is lagging. Keep
                // the exposure reserved until we can account for the fills.
                if kind == EndKind::Cancelled
                    && order.filled < original - remaining
                    && order.ending.is_none()
                {
                    events.push(at.event(OrderEvent::CancelRejected {
                        reason: RejectReason::ModifyFillPending,
                        timestamp: at.timestamp(),
                        internal_order_id: order.internal_order_id.clone(),
                        transaction_hash: None,
                    }));
                }
            }
            order.ending = Some(Ending {
                kind,
                venue_filled: original - remaining,
                at,
            });
        }
        self.try_finish(cloid, events)
    }

    /// End an order the venue has ended, once its fills add up to what the
    /// venue says it filled.
    fn try_finish(
        &mut self,
        cloid: Cloid,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get(&cloid) else {
            return Ok(());
        };
        let Some(ending) = order.ending else {
            return Ok(());
        };
        if order.filled < ending.venue_filled {
            return Ok(());
        }
        if order.filled > ending.venue_filled {
            return Err(fatal(format!(
                "Hyperliquid says order {} filled {}, but its fills add up to {}",
                order.internal_order_id,
                self.units.quantity_text(ending.venue_filled),
                self.units.quantity_text(order.filled)
            )));
        }
        let requested = order.cancel != CancelState::None;
        self.release_venue_time(cloid);
        let order = self.remove(cloid);
        // A partial IOC can expire before its open update arrives. Its
        // fills now match the venue total, so the order is accounted for.
        if order.tif == "Ioc"
            && order.filled > 0
            && let Some(oid) = order.oid
        {
            self.remember_completed_fill(oid);
        }
        match ending.kind {
            // The fills ended it.
            EndKind::Filled if order.filled == order.quantity => {}
            EndKind::Filled => {
                return Err(fatal(format!(
                    "Hyperliquid says order {} filled, but only {} of {} did",
                    order.internal_order_id,
                    self.units.quantity_text(order.filled),
                    self.units.quantity_text(order.quantity)
                )));
            }
            // Anything we did not ask for, such as self-trade prevention or
            // margin, left the book on the venue's own.
            EndKind::Cancelled => events.push(ending.at.event(if requested {
                OrderEvent::CancelAccepted {
                    timestamp: ending.at.timestamp(),
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: ending.at.timestamp(),
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                }
            })),
        }
        Ok(())
    }

    /// Count one fill, from `userFills` or the fill history.
    fn apply_fill(
        &mut self,
        fill: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let view = FillView {
            liquidated_user: fill
                .get("liquidation")
                .filter(|value| !value.is_null())
                .map(|liq| liq["liquidatedUser"].as_str()),
            coin: fill["coin"].as_str(),
            tid: fill["tid"].as_u64(),
            oid: fill["oid"].as_u64(),
            side: fill["side"].as_str(),
            sz: fill["sz"].as_str(),
            px: fill["px"].as_str(),
            fee: fill["fee"].as_str(),
            time: fill["time"].as_u64(),
            crossed: fill["crossed"].as_bool(),
            raw: fill,
        };
        self.apply_fill_view(&view, now, events, || Ok(fill.clone()))
    }

    fn apply_fill_view(
        &mut self,
        fill: &FillView<'_>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
        to_parked: impl FnOnce() -> Result<Value, ExecutionError>,
    ) -> Result<(), ExecutionError> {
        // A fill against someone else's liquidation, such as one that took a
        // resting quote, names that user and is an ordinary fill.
        if let Some(liquidated_user) = fill.liquidated_user
            && liquidated_user.is_none_or(|user| user.eq_ignore_ascii_case(&self.account))
        {
            return Err(fatal(format!(
                "Hyperliquid liquidated the account: {}",
                fill.raw
            )));
        }
        if fill.coin != Some(self.units.coin.as_str()) {
            return Ok(());
        }
        let Some(tid) = fill.tid else {
            return Err(fatal(format!("Hyperliquid fill without tid: {}", fill.raw)));
        };
        if self.seen_fills.contains(&tid) {
            return Ok(());
        }
        let Some(&cloid) = fill.oid.and_then(|oid| self.oids.get(&oid)) else {
            if self.orders.values().any(|order| order.oid.is_none()) {
                self.parked_fills.push(to_parked()?);
                return Ok(());
            }
            return Err(fatal(format!(
                "Hyperliquid filled an order this strategy did not place: {}",
                fill.raw
            )));
        };
        let order = self
            .orders
            .get_mut(&cloid)
            .expect("indexed orders are open");
        let side = match fill.side {
            Some("B") => Side::Buy,
            Some("A") => Side::Sell,
            _ => {
                return Err(fatal(format!(
                    "Hyperliquid fill without a side: {}",
                    fill.raw
                )));
            }
        };
        if side != order.side {
            return Err(fatal(format!(
                "Hyperliquid fill side does not match order {}: {}",
                order.internal_order_id, fill.raw
            )));
        }
        let lots = fill
            .sz
            .ok_or_else(|| "no sz".to_owned())
            .and_then(|text| self.units.reported_quantity(text))
            .map_err(|error| fatal(format!("Hyperliquid fill {error}: {}", fill.raw)))?;
        order.filled += lots;
        if order.filled > order.quantity {
            return Err(fatal(format!(
                "Hyperliquid filled order {} past its size: {}",
                order.internal_order_id, fill.raw
            )));
        }
        self.seen_fills.insert(tid);
        let internal_order_id = order.internal_order_id.clone();
        let filled_all = order.filled == order.quantity;
        self.release_venue_time(cloid);
        self.position += match side {
            Side::Buy => i128::from(lots),
            Side::Sell => -i128::from(lots),
        };
        let at = Stamp::from_ms(fill.time, now);
        events.push(at.event(OrderEvent::Filled {
            timestamp: at.timestamp(),
            internal_order_id,
            fill_id: tid.to_string(),
            liquidity: match fill.crossed {
                Some(true) => FillLiquidity::Aggressive,
                Some(false) => FillLiquidity::Passive,
                None => FillLiquidity::Unknown,
            },
            side,
            price: decimal_opt(fill.px, "px", fill.raw)?,
            quantity: decimal_opt(fill.sz, "sz", fill.raw)?,
            // Negative for a maker rebate.
            fee_quote: decimal_opt(fill.fee, "fee", fill.raw)?,
            transaction_hash: None,
            left_book: false,
        }));
        if filled_all {
            // A full fill consumes the shared cloid. Other versions may
            // still be waiting for their cancellation updates.
            let wire = self.orders[&cloid].wire_cloid;
            if let Some(group) = self.groups.get(&wire) {
                for key in &group.members {
                    self.orders.get_mut(key).unwrap().replacing = false;
                }
            }
            let order = self.remove(cloid);
            self.remember_completed_fill(order.oid.expect("a fill matched this order by oid"));
            return Ok(());
        }
        self.try_finish(cloid, events)
    }

    fn remember_completed_fill(&mut self, oid: u64) {
        if self.recently_filled_oids.len() == RECENTLY_FILLED_OID_LIMIT {
            self.recently_filled_oids.pop_front();
        }
        self.recently_filled_oids.push_back(oid);
    }

    /// A fill can wait for its `oid` only while some placement has none yet.
    fn check_parked_fills(&self) -> Result<(), ExecutionError> {
        match self.parked_fills.first() {
            Some(fill) if !self.orders.values().any(|order| order.oid.is_none()) => Err(fatal(
                format!("Hyperliquid filled an order this strategy did not place: {fill}"),
            )),
            _ => Ok(()),
        }
    }

    fn remove(&mut self, cloid: Cloid) -> Order {
        let order = self.orders.remove(&cloid).expect("removed orders are open");
        if let Some(group) = self.groups.get_mut(&order.wire_cloid) {
            if let Some(oid) = order.oid {
                group.retire_oid(oid);
            }
            group.members.retain(|key| *key != cloid);
            if group.members.is_empty() {
                self.groups.remove(&order.wire_cloid);
            } else {
                self.changed_groups.insert(order.wire_cloid);
            }
        }
        self.cloids.remove(&order.internal_order_id);
        if let Some(oid) = order.oid {
            self.oids.remove(&oid);
        }
        order
    }
}

#[derive(Deserialize)]
struct WsEnvelope<'a> {
    #[serde(default)]
    channel: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsOrderUpdate<'a> {
    #[serde(borrow, default)]
    order: Option<WsOrder<'a>>,
    #[serde(default)]
    status: Option<Cow<'a, str>>,
    #[serde(rename = "statusTimestamp", default)]
    status_timestamp: Option<u64>,
}

#[derive(Deserialize)]
struct WsOrder<'a> {
    #[serde(default)]
    coin: Option<Cow<'a, str>>,
    #[serde(default)]
    cloid: Option<Cow<'a, str>>,
    #[serde(default)]
    oid: Option<u64>,
    #[serde(rename = "origSz", default)]
    orig_sz: Option<Cow<'a, str>>,
    #[serde(default)]
    sz: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct WsUserFills<'a> {
    #[serde(rename = "isSnapshot", default)]
    is_snapshot: bool,
    #[serde(borrow, default)]
    fills: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsFill<'a> {
    #[serde(default)]
    coin: Option<Cow<'a, str>>,
    #[serde(default)]
    tid: Option<u64>,
    #[serde(default)]
    oid: Option<u64>,
    #[serde(default)]
    side: Option<Cow<'a, str>>,
    #[serde(default)]
    sz: Option<Cow<'a, str>>,
    #[serde(default)]
    px: Option<Cow<'a, str>>,
    #[serde(default)]
    fee: Option<Cow<'a, str>>,
    #[serde(default)]
    time: Option<u64>,
    #[serde(default)]
    crossed: Option<bool>,
    #[serde(borrow, default)]
    liquidation: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsLiquidation<'a> {
    #[serde(rename = "liquidatedUser", default)]
    liquidated_user: Option<Cow<'a, str>>,
}

struct OrderUpdateView<'a> {
    coin: Option<&'a str>,
    cloid: Option<&'a str>,
    oid: Option<u64>,
    orig_sz: Option<&'a str>,
    sz: Option<&'a str>,
    status: &'a str,
    status_timestamp: Option<u64>,
    raw: &'a dyn std::fmt::Display,
}

struct FillView<'a> {
    /// `Some(user)` when a non-null `liquidation` object is present.
    liquidated_user: Option<Option<&'a str>>,
    coin: Option<&'a str>,
    tid: Option<u64>,
    oid: Option<u64>,
    side: Option<&'a str>,
    sz: Option<&'a str>,
    px: Option<&'a str>,
    fee: Option<&'a str>,
    time: Option<u64>,
    crossed: Option<bool>,
    raw: &'a dyn std::fmt::Display,
}

/// A websocket post of a signed action.
fn post_message(id: u64, signed: &super::signing::SignedAction) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(512);
    let _ = write!(
        out,
        r#"{{"method":"post","id":{id},"request":{{"type":"action","payload":"#
    );
    signed.write_payload_json(&mut out);
    out.push_str("}}");
    out
}

pub(crate) fn cloid_text(cloid: Cloid) -> String {
    format!("0x{cloid:032x}")
}

fn parse_cloid(text: &str) -> Option<Cloid> {
    let digits = text.strip_prefix("0x")?;
    (digits.len() == 32)
        .then(|| Cloid::from_str_radix(digits, 16).ok())
        .flatten()
}

/// A venue message's text: the string itself, or the JSON of anything else.
#[cfg(test)]
fn text(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

/// Zero-copy equivalent of [`text`] for a raw JSON slice.
pub(super) fn raw_text(raw: &RawValue) -> Cow<'_, str> {
    let text = raw.get();
    if text.as_bytes().first() == Some(&b'"')
        && let Ok(parsed) = serde_json::from_str::<Cow<'_, str>>(text)
    {
        return parsed;
    }
    Cow::Borrowed(text)
}

fn decimal_opt(
    text: Option<&str>,
    field: &str,
    raw: &dyn std::fmt::Display,
) -> Result<f64, ExecutionError> {
    text.and_then(|text| text.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .ok_or_else(|| fatal(format!("Hyperliquid fill has no valid {field}: {raw}")))
}

fn fatal(message: String) -> ExecutionError {
    ExecutionError::new(message)
}
