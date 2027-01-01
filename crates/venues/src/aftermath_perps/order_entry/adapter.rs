//! Monte's order requests as one venue transaction, and that transaction's
//! outcome as order events.
//!
//! The adapter does no I/O. [`AftermathPerpsOrderEntry::build`] turns a
//! strategy cycle's requests into one programmable transaction, refusing
//! locally what the venue would refuse; the caller signs it and runs it
//! through `crate::sui::exec`; then [`AftermathPerpsOrderEntry::executed`],
//! [`AftermathPerpsOrderEntry::failed`], or
//! [`AftermathPerpsOrderEntry::not_sent`] turns what happened into events.
//! A submit with no definite answer produces no events: reconcile the
//! transaction by digest first, then report what it turns out to be.
//!
//! One transaction is atomic: if any command aborts, none of it happened.
//!
//! - A cancel uses `try_cancel_orders`, which skips an order that is gone,
//!   so a cancel that lost a race with a fill does not undo the batch.
//! - A replace cancels its parent with `cancel_orders`, which aborts if the
//!   parent is gone, and places the new order in the same transaction: both
//!   happen or neither does, and a parent that just filled never leaves a
//!   second order resting.
//!
//! # Self-matching
//!
//! An incoming order that meets a resting order of the SAME account does not
//! trade with it, and a post-only order that meets only such orders does not
//! abort: the venue removes the resting order and goes on matching (mainnet
//! transaction simulation, 2026-12-09: a post-only ask at the account's own
//! best bid posted in full, and the bid was gone). No `CanceledOrder` event
//! is emitted for the removed order. What does show it is the incoming
//! order's `FilledMakerOrders` event: an entry with our account as maker,
//! nothing filled, nothing remaining, and the order's size as
//! `canceled_size` (cancelation reason 6 in that simulation).
//! [`AftermathPerpsOrderEntry::executed`] reports every such entry of ours
//! as [`OrderEvent::Expired`], monte's event for an order that left the book
//! on the venue's own, matched to our order through the entry's client
//! order ID, so the order is never left "resting" in monte's state. The
//! cancelation reason is not relied on: an expired order of ours swept by
//! our own new order leaves the same kind of entry and ends the same way.
//! An entry that shows one of our resting orders trading against our own
//! order has never been observed and stops order entry.
//!
//! # Order types
//!
//! All five Aftermath Perpetuals order types are supported end-to-end:
//! Post-Only GTC (`VenueOrderType::PostOnly`, code 2), Standard GTC
//! (`VenueOrderType::Standard`, code 0), Immediate-or-Cancel
//! (`VenueOrderType::ImmediateOrCancel`, code 3), Fill-or-Kill
//! (`VenueOrderType::FillOrKill`, code 1), and Market
//! (`clearing_house::place_market_order`). At most one taking order is packed
//! per PTB batch so immediate taker fills from `FilledMakerOrders` /
//! `FilledTakerOrder` attribute unambiguously, while passive maker fills arrive
//! on the checkpoint / executed-finality fill stream.

use super::aborts::{is_missed_ioc, is_missing_order, is_missing_position, reject_reason};
use super::calls::{
    CancelMode, LimitOrder, MarketOrder, SessionEnd, SessionOrder, VenueOrderType, cancel_orders,
    place_session_orders,
};
use super::contracts::{BuilderCode, Deployment, Market, TradingAccount};
use super::events::{CanceledOrder, PostedOrder, decode};
use super::ids::{ClientOrderIds, parse_venue_order_id, venue_order_id};
use super::units::{price_to_raw, size_to_raw};
use crate::sui::exec::{Execution, ExecutionFailure, ProgrammableTransaction, Ptb, PtbError};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, FillLiquidity, OrderEvent, OrderRequest, RejectReason, Replacement,
    SubmitOrderRequest,
};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Why an invalid order-type combination (such as post-only IOC) is refused.
pub const UNSUPPORTED_ORDER_TYPE: &str =
    "unsupported order type: post_only is incompatible with IOC orders";

/// How Monte `OrderType::Ioc` requests execute on Aftermath Perpetuals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IocOrderMode {
    /// `place_limit_order` with `VenueOrderType::ImmediateOrCancel` (code 3).
    #[default]
    ImmediateOrCancel,
    /// `place_limit_order` with `VenueOrderType::FillOrKill` (code 1).
    FillOrKill,
    /// `clearing_house::place_market_order` (crosses without a limit price).
    Market,
}

#[derive(Clone, Debug)]
pub struct OrderEntryConfig {
    pub deployment: Deployment,
    pub market: Market,
    pub account: TradingAccount,
    /// The instrument this market is configured as. A request for any other
    /// is refused.
    pub instrument: InstrumentId,
    pub session_end: SessionEnd,
    /// How long an order stays matchable after it is built. The venue stops
    /// matching an expired order, so this bounds how long a quote outlives
    /// the process that placed it. `None` places orders that never expire.
    pub order_ttl_ms: Option<u64>,
    /// Optional v3 global builder code (`account::IntegratorInfo`) attached to
    /// each session. Charged on taker volume only.
    pub builder_code: Option<BuilderCode>,
    /// Which Aftermath taking order type handles Monte `OrderType::Ioc`.
    pub ioc_mode: IocOrderMode,
}

/// One request's part in a transaction.
#[derive(Clone, Debug, PartialEq)]
pub enum Leg {
    Submit {
        internal_order_id: InternalOrderId,
        client_order_id: u64,
        side: Side,
        may_take: bool,
        is_ioc: bool,
        /// The index of its `place_limit_order` command.
        command: u16,
    },
    Cancel {
        internal_order_id: InternalOrderId,
        order_id: u128,
    },
    Replace {
        replacement: Replacement,
        parent_order_id: u128,
        client_order_id: u64,
        side: Side,
        may_take: bool,
        is_ioc: bool,
        command: u16,
    },
}

/// A transaction and what each request asked of it.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub programmable: ProgrammableTransaction,
    pub legs: Vec<Leg>,
    /// The `cancel_orders` command that cancels the replaces' parents.
    strict_cancel_command: Option<u16>,
    /// The `start_session` command, if the batch places orders.
    session_command: Option<u16>,
}

/// What [`AftermathPerpsOrderEntry::build`] made of a cycle's requests.
#[derive(Clone, Debug, PartialEq)]
pub struct Built {
    /// The transaction to sign and send; `None` if every request was
    /// refused.
    pub batch: Option<Batch>,
    /// The requests refused before anything was built, as their events.
    pub refused: Vec<OrderEvent>,
}

pub struct AftermathPerpsOrderEntry {
    pub(super) config: OrderEntryConfig,
    /// When each posted order expires, soonest first.
    pub(super) expirations: BTreeSet<(u64, u128)>,
    /// Orders reported expired but still on the book: the next transaction
    /// cancels them.
    pub(super) expired_order_ids: BTreeSet<u128>,
    pub(super) client_order_ids: ClientOrderIds,
    pub(super) resting_order_ids: HashMap<u128, u64>,
    /// Orders our own transactions took off the book, until the checkpoint
    /// stream shows it: fills from before then are still to come.
    pub(super) ended_orders: HashMap<u128, InternalOrderId>,
}

fn rejected(
    timestamp: Timestamp,
    internal_order_id: &InternalOrderId,
    reason: RejectReason,
    transaction_hash: Option<String>,
) -> OrderEvent {
    OrderEvent::Rejected {
        timestamp,
        internal_order_id: internal_order_id.clone(),
        reason,
        transaction_hash,
    }
}

fn cancel_rejected(
    timestamp: Timestamp,
    internal_order_id: &InternalOrderId,
    reason: RejectReason,
    transaction_hash: Option<String>,
) -> OrderEvent {
    OrderEvent::CancelRejected {
        timestamp,
        internal_order_id: internal_order_id.clone(),
        reason,
        transaction_hash,
    }
}

impl AftermathPerpsOrderEntry {
    /// `first_client_order_id` seeds the venue client order IDs; see
    /// [`ClientOrderIds::starting_at`].
    pub fn new(config: OrderEntryConfig, first_client_order_id: u64) -> Self {
        Self {
            config,
            expirations: BTreeSet::new(),
            expired_order_ids: BTreeSet::new(),
            client_order_ids: ClientOrderIds::starting_at(first_client_order_id),
            resting_order_ids: HashMap::new(),
            ended_orders: HashMap::new(),
        }
    }

    /// Venue order IDs still on the book, expired ones included, for
    /// shutdown/fatal cancel sweeps.
    pub fn resting_order_ids(&self) -> Vec<u128> {
        let mut ids: Vec<u128> = self.resting_order_ids.keys().copied().collect();
        ids.extend(&self.expired_order_ids);
        ids.sort_unstable();
        ids
    }

    /// Build a standalone `try_cancel_orders` PTB for sweeping resting orders on
    /// shutdown or after a fatal error.
    pub fn build_cancel_sweep(
        &self,
        order_ids: &[u128],
    ) -> Result<Option<ProgrammableTransaction>, PtbError> {
        if order_ids.is_empty() {
            return Ok(None);
        }
        let mut ptb = Ptb::new();
        cancel_orders(
            &mut ptb,
            &self.config.deployment,
            &self.config.market,
            &self.config.account,
            order_ids,
            CancelMode::SkipMissing,
        )?;
        Ok(Some(ptb.finish()))
    }

    pub fn config(&self) -> &OrderEntryConfig {
        &self.config
    }

    /// The venue client order IDs of the orders sent so far.
    pub fn client_order_ids(&mut self) -> &mut ClientOrderIds {
        &mut self.client_order_ids
    }

    fn order(
        &self,
        request: &SubmitOrderRequest,
        now_ms: u64,
    ) -> Result<(SessionOrder, bool, bool), RejectReason> {
        if request.instrument != self.config.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "order is for {}, and this venue trades {}",
                request.instrument, self.config.instrument
            )));
        }
        let is_ioc =
            request.order_type == OrderType::Ioc || request.time_in_force == TimeInForce::Ioc;
        if is_ioc && request.post_only {
            return Err(RejectReason::InvalidOrder(
                UNSUPPORTED_ORDER_TYPE.to_owned(),
            ));
        }
        let grid = self.config.market.grid;
        let size = size_to_raw(request.quantity, grid)?;
        if is_ioc && self.config.ioc_mode == IocOrderMode::Market {
            return Ok((
                SessionOrder::Market(MarketOrder {
                    side: request.side,
                    size,
                    reduce_only: false,
                }),
                true,
                true,
            ));
        }
        let (order_type, may_take) = if is_ioc {
            let venue_type = match self.config.ioc_mode {
                IocOrderMode::ImmediateOrCancel => VenueOrderType::ImmediateOrCancel,
                IocOrderMode::FillOrKill => VenueOrderType::FillOrKill,
                IocOrderMode::Market => unreachable!(),
            };
            (venue_type, true)
        } else if request.post_only {
            (VenueOrderType::PostOnly, false)
        } else {
            (VenueOrderType::Standard, true)
        };
        Ok((
            SessionOrder::Limit(LimitOrder {
                side: request.side,
                size,
                price: price_to_raw(request.price, grid)?,
                order_type,
                // Assigned when the order is known to be going out.
                client_order_id: None,
                reduce_only: false,
                expiration_timestamp_ms: if is_ioc {
                    None
                } else {
                    self.config
                        .order_ttl_ms
                        .map(|ttl| now_ms.saturating_add(ttl))
                },
            }),
            may_take,
            is_ioc,
        ))
    }

    fn cancel_target(&self, request: &CancelOrderRequest) -> Result<u128, RejectReason> {
        if request.instrument != self.config.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "cancel is for {}, and this venue trades {}",
                request.instrument, self.config.instrument
            )));
        }
        let venue_order_id = request.venue_order_id.as_ref().ok_or_else(|| {
            RejectReason::InvalidOrder(
                "a cancel needs the venue order ID from the order's ack".to_owned(),
            )
        })?;
        parse_venue_order_id(venue_order_id).ok_or_else(|| {
            RejectReason::InvalidOrder(format!("{venue_order_id} is not a venue order ID"))
        })
    }

    /// One transaction for a strategy cycle's requests.
    ///
    /// `now_ms` is the wall clock in milliseconds, for order expirations;
    /// `timestamp` stamps the events of requests refused here.
    pub fn build(
        &mut self,
        requests: &[OrderRequest],
        now_ms: u64,
        timestamp: Timestamp,
    ) -> Result<Built, PtbError> {
        let mut refused = Vec::new();
        let mut lenient = Vec::new();
        let mut strict = Vec::new();
        let mut orders = Vec::new();
        // Each leg, with the index of its order among `orders`.
        let mut pending: Vec<(Leg, Option<usize>)> = Vec::new();
        let mut canceling = BTreeSet::new();
        let mut taking_orders_in_batch = 0usize;

        for request in requests {
            match request {
                OrderRequest::Submit(submit) => match self.order(submit, now_ms) {
                    Err(reason) => {
                        refused.push(rejected(timestamp, &submit.internal_order_id, reason, None));
                    }
                    Ok((_, true, _)) if taking_orders_in_batch >= 1 => {
                        refused.push(rejected(
                            timestamp,
                            &submit.internal_order_id,
                            RejectReason::InvalidOrder(
                                "at most one taking order is allowed per PTB batch so taker fills attribute unambiguously".to_owned(),
                            ),
                            None,
                        ));
                    }
                    Ok((mut order, may_take, is_ioc)) => {
                        if may_take {
                            taking_orders_in_batch += 1;
                        }
                        let client_order_id =
                            self.client_order_ids.assign(&submit.internal_order_id);
                        if let SessionOrder::Limit(ref mut limit) = order {
                            limit.client_order_id = Some(client_order_id);
                        }
                        pending.push((
                            Leg::Submit {
                                internal_order_id: submit.internal_order_id.clone(),
                                client_order_id,
                                side: submit.side,
                                may_take,
                                is_ioc,
                                command: 0,
                            },
                            Some(orders.len()),
                        ));
                        orders.push(order);
                    }
                },
                OrderRequest::Cancel(cancel) => match self.cancel_target(cancel) {
                    Err(reason) => refused.push(cancel_rejected(
                        timestamp,
                        &cancel.internal_order_id,
                        reason,
                        None,
                    )),
                    // The contract finds a repeated ID gone the second time.
                    Ok(order_id) if !canceling.insert(order_id) => refused.push(cancel_rejected(
                        timestamp,
                        &cancel.internal_order_id,
                        RejectReason::InvalidOrder(
                            "the order is already being canceled in this batch".to_owned(),
                        ),
                        None,
                    )),
                    Ok(order_id) => {
                        lenient.push(order_id);
                        pending.push((
                            Leg::Cancel {
                                internal_order_id: cancel.internal_order_id.clone(),
                                order_id,
                            },
                            None,
                        ));
                    }
                },
                OrderRequest::Replace(replace) => {
                    let replacement = replace.replacement();
                    let checked = self.cancel_target(&replace.cancel).and_then(|order_id| {
                        self.order(&replace.submit, now_ms)
                            .map(|(order, may_take, is_ioc)| (order_id, order, may_take, is_ioc))
                    });
                    match checked {
                        Err(reason) => {
                            refused.extend(replacement.rejected(timestamp, reason, None));
                        }
                        Ok((_, _, true, _)) if taking_orders_in_batch >= 1 => {
                            refused.extend(replacement.rejected(
                                timestamp,
                                RejectReason::InvalidOrder(
                                    "at most one taking order is allowed per PTB batch so taker fills attribute unambiguously".to_owned(),
                                ),
                                None,
                            ));
                        }
                        Ok((order_id, _, _, _)) if !canceling.insert(order_id) => {
                            refused.extend(replacement.rejected(
                                timestamp,
                                RejectReason::InvalidOrder(
                                    "the order is already being canceled in this batch".to_owned(),
                                ),
                                None,
                            ));
                        }
                        Ok((order_id, mut order, may_take, is_ioc)) => {
                            if may_take {
                                taking_orders_in_batch += 1;
                            }
                            let client_order_id = self.client_order_ids.assign(&replacement.child);
                            if let SessionOrder::Limit(ref mut limit) = order {
                                limit.client_order_id = Some(client_order_id);
                            }
                            strict.push(order_id);
                            pending.push((
                                Leg::Replace {
                                    replacement,
                                    parent_order_id: order_id,
                                    client_order_id,
                                    side: replace.submit.side,
                                    may_take,
                                    is_ioc,
                                    command: 0,
                                },
                                Some(orders.len()),
                            ));
                            orders.push(order);
                        }
                    }
                }
            }
        }

        if pending.is_empty() {
            return Ok(Built {
                batch: None,
                refused,
            });
        }
        lenient.extend(self.expired_order_ids.difference(&canceling));
        let config = &self.config;
        let mut ptb = Ptb::new();
        cancel_orders(
            &mut ptb,
            &config.deployment,
            &config.market,
            &config.account,
            &lenient,
            CancelMode::SkipMissing,
        )?;
        let strict_cancel_command = cancel_orders(
            &mut ptb,
            &config.deployment,
            &config.market,
            &config.account,
            &strict,
            CancelMode::AbortOnMissing,
        )?;
        let commands = place_session_orders(
            &mut ptb,
            &config.deployment,
            &config.market,
            &config.account,
            &orders,
            config.session_end,
            config.builder_code,
        )?;
        let legs = pending
            .into_iter()
            .map(|(mut leg, order)| {
                if let (Leg::Submit { command, .. } | Leg::Replace { command, .. }, Some(order)) =
                    (&mut leg, order)
                {
                    *command = commands[order];
                }
                leg
            })
            .collect();
        Ok(Built {
            batch: Some(Batch {
                programmable: ptb.finish(),
                legs,
                strict_cancel_command,
                // `place_orders` puts `start_session` immediately before
                // the first `place_limit_order`.
                session_command: commands.first().map(|first| first - 1),
            }),
            refused,
        })
    }

    /// The events of a transaction that executed successfully.
    ///
    /// # Errors
    ///
    /// If one of the venue's events does not decode: its layout changed, and
    /// order entry must stop rather than misread acks.
    pub fn executed(
        &mut self,
        batch: &Batch,
        execution: &Execution,
        timestamp: Timestamp,
    ) -> Result<Vec<OrderEvent>, String> {
        let deployment = &self.config.deployment;
        let account_id = self.config.account.account_id;
        let market = self.config.market.clearing_house.id.into_inner();
        let mut posted: HashMap<u64, u128> = HashMap::new();
        for event in execution.events_of(&deployment.event_type("PostedOrder")) {
            let event: PostedOrder = decode(&event.contents)?;
            if let (true, Some(client_order_id)) = (
                event.account_id == account_id && event.ch_id == market,
                event.client_order_id,
            ) {
                posted.insert(client_order_id, event.order_id);
                if let Some(expiration_ms) = event.expiration_timestamp_ms {
                    self.expirations.insert((expiration_ms, event.order_id));
                }
            }
        }
        let mut canceled = HashSet::new();
        for event in execution.events_of(&deployment.event_type("CanceledOrder")) {
            let event: CanceledOrder = decode(&event.contents)?;
            if event.account_id == account_id && event.ch_id == market {
                canceled.insert(event.order_id);
            }
        }
        let hash = Some(execution.digest.clone()).filter(|digest| !digest.is_empty());
        let unposted = || {
            RejectReason::VenueError(
                "the transaction succeeded without a PostedOrder event for the order".to_owned(),
            )
        };

        let taker_fills = self.taker_fills_in(execution)?;
        // Every batch cancels them.
        self.expired_order_ids.clear();
        let mut events = Vec::new();
        for leg in &batch.legs {
            match leg {
                Leg::Submit {
                    internal_order_id,
                    client_order_id,
                    side,
                    may_take,
                    is_ioc,
                    ..
                } => {
                    let posted_id = posted.get(client_order_id).copied();
                    if let Some(order_id) = posted_id {
                        self.resting_order_ids.insert(order_id, *client_order_id);
                        events.push(OrderEvent::Accepted {
                            timestamp,
                            internal_order_id: internal_order_id.clone(),
                            venue_order_id: venue_order_id(order_id),
                            transaction_hash: hash.clone(),
                        });
                    }
                    if *may_take && !taker_fills.is_empty() {
                        if posted_id.is_none() {
                            self.client_order_ids.forget(*client_order_id);
                        }
                        let left_after_last = posted_id.is_none();
                        let last_idx = taker_fills.len() - 1;
                        for (idx, fill) in taker_fills.iter().enumerate() {
                            events.push(OrderEvent::Filled {
                                timestamp,
                                internal_order_id: internal_order_id.clone(),
                                fill_id: fill.fill_id.clone(),
                                liquidity: FillLiquidity::Aggressive,
                                side: *side,
                                price: fill.price,
                                quantity: fill.quantity,
                                fee_quote: fill.fee_quote,
                                transaction_hash: hash.clone(),
                                left_book: left_after_last && idx == last_idx,
                            });
                        }
                    } else if posted_id.is_none() {
                        self.client_order_ids.forget(*client_order_id);
                        if *is_ioc {
                            events.push(OrderEvent::Expired {
                                timestamp,
                                internal_order_id: internal_order_id.clone(),
                                transaction_hash: hash.clone(),
                            });
                        } else {
                            events.push(rejected(
                                timestamp,
                                internal_order_id,
                                unposted(),
                                hash.clone(),
                            ));
                        }
                    }
                }
                Leg::Cancel {
                    internal_order_id,
                    order_id,
                } => {
                    let prev_cid = self.resting_order_ids.remove(order_id);
                    if canceled.contains(order_id) {
                        if let Some(cid) = prev_cid {
                            self.client_order_ids.forget(cid);
                        }
                        self.ended_orders
                            .insert(*order_id, internal_order_id.clone());
                        events.push(OrderEvent::CancelAccepted {
                            timestamp,
                            internal_order_id: internal_order_id.clone(),
                            transaction_hash: hash.clone(),
                        });
                    } else {
                        // Skipped by `try_cancel_orders`: filled, expired
                        // and swept, or canceled already. Which is not known
                        // here; a fill arrives on its own path.
                        events.push(cancel_rejected(
                            timestamp,
                            internal_order_id,
                            RejectReason::OrderNotLive(
                                "the order was no longer resting when the cancel executed"
                                    .to_owned(),
                            ),
                            hash.clone(),
                        ));
                    }
                }
                Leg::Replace {
                    replacement,
                    parent_order_id,
                    client_order_id,
                    side,
                    may_take,
                    is_ioc,
                    ..
                } => {
                    if let Some(parent_cid) = self.resting_order_ids.remove(parent_order_id) {
                        self.client_order_ids.forget(parent_cid);
                    }
                    self.ended_orders
                        .insert(*parent_order_id, replacement.parent.clone());
                    let posted_id = posted.get(client_order_id).copied();
                    match posted_id {
                        // `cancel_orders` aborts unless it cancels every order,
                        // so a transaction that succeeded canceled the parent.
                        Some(order_id) => {
                            self.resting_order_ids.insert(order_id, *client_order_id);
                            events.extend(replacement.accepted(
                                timestamp,
                                venue_order_id(order_id),
                                hash.clone(),
                            ));
                            if *may_take && !taker_fills.is_empty() {
                                for fill in &taker_fills {
                                    events.push(OrderEvent::Filled {
                                        timestamp,
                                        internal_order_id: replacement.child.clone(),
                                        fill_id: fill.fill_id.clone(),
                                        liquidity: FillLiquidity::Aggressive,
                                        side: *side,
                                        price: fill.price,
                                        quantity: fill.quantity,
                                        fee_quote: fill.fee_quote,
                                        transaction_hash: hash.clone(),
                                        left_book: false,
                                    });
                                }
                            }
                        }
                        None if *may_take && !taker_fills.is_empty() => {
                            self.client_order_ids.forget(*client_order_id);
                            events.push(OrderEvent::CancelAccepted {
                                timestamp,
                                internal_order_id: replacement.parent.clone(),
                                transaction_hash: hash.clone(),
                            });
                            let last_idx = taker_fills.len() - 1;
                            for (idx, fill) in taker_fills.iter().enumerate() {
                                events.push(OrderEvent::Filled {
                                    timestamp,
                                    internal_order_id: replacement.child.clone(),
                                    fill_id: fill.fill_id.clone(),
                                    liquidity: FillLiquidity::Aggressive,
                                    side: *side,
                                    price: fill.price,
                                    quantity: fill.quantity,
                                    fee_quote: fill.fee_quote,
                                    transaction_hash: hash.clone(),
                                    left_book: idx == last_idx,
                                });
                            }
                        }
                        None if *is_ioc => {
                            self.client_order_ids.forget(*client_order_id);
                            events.push(OrderEvent::CancelAccepted {
                                timestamp,
                                internal_order_id: replacement.parent.clone(),
                                transaction_hash: hash.clone(),
                            });
                            events.push(OrderEvent::Expired {
                                timestamp,
                                internal_order_id: replacement.child.clone(),
                                transaction_hash: hash.clone(),
                            });
                        }
                        None => {
                            self.client_order_ids.forget(*client_order_id);
                            events.extend(replacement.canceled_without_child(
                                timestamp,
                                unposted(),
                                hash.clone(),
                            ));
                        }
                    }
                }
            }
        }
        // After the acks: an order this batch posted can itself be removed
        // later in the same session by one of our own orders.
        for internal_order_id in self.removed_by_self_match(execution)? {
            events.push(OrderEvent::Expired {
                timestamp,
                internal_order_id,
                transaction_hash: hash.clone(),
            });
        }
        Ok(events)
    }

    /// The events of a transaction that executed and failed, or whose
    /// transaction simulation failed: nothing in it happened.
    pub fn failed(
        &mut self,
        batch: &Batch,
        failure: &ExecutionFailure,
        digest: Option<&str>,
        timestamp: Timestamp,
    ) -> Vec<OrderEvent> {
        let hash = digest.map(str::to_owned);
        let failed_command = failure
            .command
            .and_then(|command| u16::try_from(command).ok());
        let reason = if failed_command.is_some()
            && failed_command == batch.session_command
            && is_missing_position(failure)
        {
            RejectReason::VenueError(format!(
                "the account has no position in this market ({failure})"
            ))
        } else {
            reject_reason(&self.config.deployment, failure)
        };
        // An order refused only because another one in its batch was: the
        // cause is reported once, on the order that raised it, so a single
        // crossing post-only order does not count as one unexpected reject
        // per order sent beside it.
        let rolled_back = || RejectReason::BatchRolledBack;
        let own_command = |command: &u16| failed_command == Some(*command);
        // The abort names one order if it was raised placing it. Raised
        // anywhere else in the session (margin, a paused market), it is the
        // answer for every order in it.
        let names_an_order = batch.legs.iter().any(|leg| match leg {
            Leg::Submit { command, .. } | Leg::Replace { command, .. } => own_command(command),
            Leg::Cancel { .. } => false,
        });
        let parent_gone = failed_command.is_some()
            && failed_command == batch.strict_cancel_command
            && is_missing_order(failure);
        let replaces = batch
            .legs
            .iter()
            .filter(|leg| matches!(leg, Leg::Replace { .. }))
            .count();
        let reason_for = |command: &u16| {
            if parent_gone || (names_an_order && !own_command(command)) {
                rolled_back()
            } else {
                reason.clone()
            }
        };

        // An IOC that misses undoes its transaction. It expired, as on other
        // venues: a reject would count toward stopping the strategy.
        let missed_ioc = is_missed_ioc(&self.config.deployment, failure);

        let mut events = Vec::new();
        for leg in &batch.legs {
            match leg {
                Leg::Submit {
                    internal_order_id,
                    client_order_id,
                    command,
                    is_ioc,
                    ..
                } => {
                    self.client_order_ids.forget(*client_order_id);
                    events.push(if *is_ioc && missed_ioc {
                        OrderEvent::Expired {
                            timestamp,
                            internal_order_id: internal_order_id.clone(),
                            transaction_hash: hash.clone(),
                        }
                    } else {
                        rejected(
                            timestamp,
                            internal_order_id,
                            reason_for(command),
                            hash.clone(),
                        )
                    });
                }
                Leg::Cancel {
                    internal_order_id, ..
                } => events.push(cancel_rejected(
                    timestamp,
                    internal_order_id,
                    RejectReason::BatchRolledBack,
                    hash.clone(),
                )),
                Leg::Replace {
                    replacement,
                    client_order_id,
                    command,
                    ..
                } => {
                    self.client_order_ids.forget(*client_order_id);
                    if parent_gone && replaces == 1 {
                        // The one order `cancel_orders` could have missed.
                        events.push(replacement.parent_gone(timestamp, hash.clone()));
                    } else {
                        // With several replaces the abort does not say whose
                        // parent was gone, so none is reported gone: each
                        // parent is left to a cancel of its own.
                        events.extend(replacement.rejected(
                            timestamp,
                            reason_for(command),
                            hash.clone(),
                        ));
                    }
                }
            }
        }
        events
    }

    /// The events of a transaction known not to have been sent, or known
    /// never to execute: submitting is disabled, the node refused it, or it
    /// expired unexecuted.
    pub fn not_sent(&mut self, batch: &Batch, why: &str, timestamp: Timestamp) -> Vec<OrderEvent> {
        let reason = || RejectReason::NotSent(why.to_owned());
        let mut events = Vec::new();
        for leg in &batch.legs {
            match leg {
                Leg::Submit {
                    internal_order_id,
                    client_order_id,
                    ..
                } => {
                    self.client_order_ids.forget(*client_order_id);
                    events.push(rejected(timestamp, internal_order_id, reason(), None));
                }
                Leg::Cancel {
                    internal_order_id, ..
                } => events.push(cancel_rejected(
                    timestamp,
                    internal_order_id,
                    reason(),
                    None,
                )),
                Leg::Replace {
                    replacement,
                    client_order_id,
                    ..
                } => {
                    self.client_order_ids.forget(*client_order_id);
                    events.extend(replacement.rejected(timestamp, reason(), None));
                }
            }
        }
        events
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aftermath_perps::order_entry::aborts::testing::{
        abort, missing_order, missing_position,
    };
    use crate::aftermath_perps::order_entry::calls::testing as fixtures;
    use crate::aftermath_perps::order_entry::contracts::CapabilityRole;
    use crate::aftermath_perps::order_entry::events::testing::{
        MakerEntry, canceled_order, filled_maker_orders, posted_order,
    };
    use crate::sui::exec::Event;
    use crate::sui::exec::sui_sdk_types::{Command, Input};
    use monte_core::{ActorId, Side, VenueOrderId};
    use monte_execution::{RejectKind, ReplaceOrderRequest};

    const INSTRUMENT: &str = "AFTERMATH_PERPS:TEST-PERP";
    const NOW_MS: u64 = 1_796_792_537_381;
    const TS: Timestamp = 42;
    const FIRST_CLIENT_ID: u64 = 5_000;
    const ACCOUNT_ID: u64 = 7;

    fn adapter() -> AftermathPerpsOrderEntry {
        AftermathPerpsOrderEntry::new(
            OrderEntryConfig {
                deployment: Deployment::mainnet(),
                market: fixtures::market(),
                account: fixtures::account(CapabilityRole::Assistant),
                instrument: InstrumentId::from(INSTRUMENT),
                session_end: SessionEnd::default(),
                order_ttl_ms: Some(60_000),
                builder_code: None,
                ioc_mode: IocOrderMode::ImmediateOrCancel,
            },
            FIRST_CLIENT_ID,
        )
    }

    fn submit(id: &str, side: Side, price: f64, quantity: f64) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: TS,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price,
            quantity,
            post_only: true,
            reference_price: None,
        }
    }

    fn cancel(id: &str, venue_order_id: Option<u128>) -> CancelOrderRequest {
        CancelOrderRequest {
            timestamp: TS,
            internal_order_id: InternalOrderId::from(id),
            venue_order_id: venue_order_id.map(|id| VenueOrderId::new(id.to_string())),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Sell,
        }
    }

    fn replace(parent: &str, parent_order_id: u128, child: SubmitOrderRequest) -> OrderRequest {
        OrderRequest::Replace(ReplaceOrderRequest {
            cancel: cancel(parent, Some(parent_order_id)),
            submit: child,
        })
    }

    fn market_bytes() -> [u8; 32] {
        fixtures::market().clearing_house.id.into_inner()
    }

    fn event(deployment: &Deployment, name: &str, contents: Vec<u8>) -> Event {
        Event {
            event_type: deployment.event_type(name),
            sender: None,
            contents,
        }
    }

    fn execution(events: Vec<Event>) -> Execution {
        Execution {
            digest: "Digest1".to_owned(),
            events,
            ..Execution::default()
        }
    }

    fn pure<T: serde::Serialize>(value: &T) -> Input {
        Input::Pure(crate::sui::exec::bcs::to_bytes(value).unwrap())
    }

    fn calls(batch: &Batch) -> Vec<String> {
        batch
            .programmable
            .commands
            .iter()
            .map(|command| match command {
                Command::MoveCall(call) => call.function.to_string(),
                Command::MakeMoveVector(_) => "MakeMoveVec".to_owned(),
                other => format!("{other:?}"),
            })
            .collect()
    }

    fn built(adapter: &mut AftermathPerpsOrderEntry, requests: &[OrderRequest]) -> Batch {
        let built = adapter.build(requests, NOW_MS, TS).unwrap();
        assert_eq!(built.refused, vec![]);
        built.batch.unwrap()
    }

    #[test]
    fn a_submit_becomes_a_post_only_order_with_a_client_order_id_and_an_expiration() {
        let mut adapter = adapter();
        let batch = built(
            &mut adapter,
            &[OrderRequest::Submit(submit(
                "o1",
                Side::Sell,
                1.35562,
                36.8835,
            ))],
        );
        assert_eq!(
            calls(&batch),
            [
                "none",
                "start_session",
                "place_limit_order",
                "end_session",
                "share"
            ]
        );
        assert_eq!(
            batch.legs,
            vec![Leg::Submit {
                internal_order_id: InternalOrderId::from("o1"),
                client_order_id: FIRST_CLIENT_ID,
                side: Side::Sell,
                may_take: false,
                is_ioc: false,
                command: 2,
            }]
        );
        // side, size, price, order type, client order ID, reduce-only, expiration.
        assert_eq!(
            batch.programmable.inputs[6..13],
            [
                pure(&true),
                pure(&36_883_500_000u64),
                pure(&1_355_620_000u64),
                pure(&2u64),
                pure(&Some(FIRST_CLIENT_ID)),
                pure(&false),
                pure(&Some(NOW_MS + 60_000)),
            ]
        );
        assert_eq!(
            adapter.client_order_ids().internal(FIRST_CLIENT_ID),
            Some(&InternalOrderId::from("o1"))
        );
    }

    #[test]
    fn a_cycle_of_cancels_replaces_and_submits_is_one_transaction() {
        let mut adapter = adapter();
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Cancel(cancel("old1", Some(11))),
                replace("old2", 12, submit("new2", Side::Buy, 1.35, 10.0)),
                replace("old3", 13, submit("new3", Side::Sell, 1.36, 10.0)),
                OrderRequest::Submit(submit("new4", Side::Sell, 1.37, 10.0)),
            ],
        );
        assert_eq!(
            calls(&batch),
            [
                "MakeMoveVec",
                "try_cancel_orders",
                "MakeMoveVec",
                "cancel_orders",
                "none",
                "start_session",
                "place_limit_order",
                "place_limit_order",
                "place_limit_order",
                "end_session",
                "share",
            ]
        );
        assert_eq!(batch.strict_cancel_command, Some(3));
        let commands: Vec<u16> = batch
            .legs
            .iter()
            .filter_map(|leg| match leg {
                Leg::Submit { command, .. } | Leg::Replace { command, .. } => Some(*command),
                Leg::Cancel { .. } => None,
            })
            .collect();
        assert_eq!(commands, vec![6, 7, 8]);
    }

    #[test]
    fn requests_the_venue_would_refuse_are_refused_locally() {
        let mut adapter = adapter();
        let mut bad_ioc = submit("bad-ioc", Side::Buy, 1.35, 10.0);
        bad_ioc.order_type = OrderType::Ioc;
        bad_ioc.time_in_force = TimeInForce::Ioc;
        bad_ioc.post_only = true;
        let mut elsewhere = submit("elsewhere", Side::Buy, 1.35, 10.0);
        elsewhere.instrument = InstrumentId::from("AFTERMATH_PERPS:OTHER-PERP");
        let built = adapter
            .build(
                &[
                    OrderRequest::Submit(submit("off-tick", Side::Buy, 1.355625, 10.0)),
                    OrderRequest::Submit(submit("off-lot", Side::Buy, 1.35, 10.000005)),
                    OrderRequest::Submit(bad_ioc),
                    OrderRequest::Submit(elsewhere),
                    OrderRequest::Cancel(cancel("unacked", None)),
                ],
                NOW_MS,
                TS,
            )
            .unwrap();
        assert_eq!(built.batch, None);
        let reasons: Vec<(String, &'static str, RejectKind)> = built
            .refused
            .iter()
            .map(|event| match event {
                OrderEvent::Rejected {
                    internal_order_id,
                    reason,
                    transaction_hash: None,
                    timestamp: TS,
                }
                | OrderEvent::CancelRejected {
                    internal_order_id,
                    reason,
                    transaction_hash: None,
                    timestamp: TS,
                } => (internal_order_id.to_string(), reason.code(), reason.kind()),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        let local = RejectKind::LocalCheck;
        assert_eq!(
            reasons,
            vec![
                ("off-tick".to_owned(), "invalid_price", local),
                ("off-lot".to_owned(), "invalid_size", local),
                ("bad-ioc".to_owned(), "invalid_order", local),
                ("elsewhere".to_owned(), "invalid_order", local),
                ("unacked".to_owned(), "invalid_order", local),
            ]
        );
        // Nothing refused keeps a client order ID.
        assert!(adapter.client_order_ids().is_empty());
    }

    #[test]
    fn a_refused_replace_reports_both_its_orders_and_sends_neither() {
        let mut adapter = adapter();
        let built = adapter
            .build(
                &[
                    replace("old", 12, submit("new", Side::Buy, 1.355625, 10.0)),
                    OrderRequest::Submit(submit("fine", Side::Sell, 1.36, 10.0)),
                ],
                NOW_MS,
                TS,
            )
            .unwrap();
        assert!(matches!(
            built.refused.as_slice(),
            [
                OrderEvent::CancelRejected {
                    reason: RejectReason::BatchRolledBack,
                    ..
                },
                OrderEvent::Rejected {
                    reason: RejectReason::InvalidPrice(_),
                    ..
                }
            ]
        ));
        // The rest of the cycle still goes out, without the parent's cancel.
        assert_eq!(
            calls(&built.batch.unwrap()),
            [
                "none",
                "start_session",
                "place_limit_order",
                "end_session",
                "share"
            ]
        );
    }

    #[test]
    fn one_order_is_canceled_once_per_batch() {
        let mut adapter = adapter();
        let built = adapter
            .build(
                &[
                    OrderRequest::Cancel(cancel("a", Some(11))),
                    OrderRequest::Cancel(cancel("b", Some(11))),
                ],
                NOW_MS,
                TS,
            )
            .unwrap();
        assert_eq!(built.refused.len(), 1);
        assert_eq!(built.batch.unwrap().legs.len(), 1);
    }

    #[test]
    fn posted_and_canceled_events_ack_each_request() {
        let mut adapter = adapter();
        let deployment = Deployment::mainnet();
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Cancel(cancel("old1", Some(11))),
                OrderRequest::Cancel(cancel("gone", Some(14))),
                replace("old2", 12, submit("new2", Side::Buy, 1.35, 10.0)),
                OrderRequest::Submit(submit("new3", Side::Sell, 1.36, 10.0)),
            ],
        );
        let outcome = execution(vec![
            event(
                &deployment,
                "CanceledOrder",
                canceled_order(market_bytes(), ACCOUNT_ID, 11),
            ),
            event(
                &deployment,
                "CanceledOrder",
                canceled_order(market_bytes(), ACCOUNT_ID, 12),
            ),
            event(
                &deployment,
                "PostedOrder",
                posted_order(
                    market_bytes(),
                    ACCOUNT_ID,
                    900,
                    Some(FIRST_CLIENT_ID),
                    10_000_000_000,
                ),
            ),
            event(
                &deployment,
                "PostedOrder",
                posted_order(
                    market_bytes(),
                    ACCOUNT_ID,
                    901,
                    Some(FIRST_CLIENT_ID + 1),
                    10_000_000_000,
                ),
            ),
            // Another account's order in the same transaction's events, and
            // an unrelated event, change nothing.
            event(
                &deployment,
                "PostedOrder",
                posted_order(
                    market_bytes(),
                    ACCOUNT_ID + 1,
                    902,
                    Some(FIRST_CLIENT_ID),
                    1,
                ),
            ),
            event(&deployment, "AllocatedCollateral", vec![1, 2, 3]),
        ]);
        let hash = Some("Digest1".to_owned());
        let id = InternalOrderId::from;
        assert_eq!(
            adapter.executed(&batch, &outcome, TS).unwrap(),
            vec![
                OrderEvent::CancelAccepted {
                    timestamp: TS,
                    internal_order_id: id("old1"),
                    transaction_hash: hash.clone(),
                },
                OrderEvent::CancelRejected {
                    timestamp: TS,
                    internal_order_id: id("gone"),
                    reason: RejectReason::OrderNotLive(
                        "the order was no longer resting when the cancel executed".to_owned()
                    ),
                    transaction_hash: hash.clone(),
                },
                OrderEvent::CancelAccepted {
                    timestamp: TS,
                    internal_order_id: id("old2"),
                    transaction_hash: hash.clone(),
                },
                OrderEvent::Accepted {
                    timestamp: TS,
                    internal_order_id: id("new2"),
                    venue_order_id: VenueOrderId::new("900"),
                    transaction_hash: hash.clone(),
                },
                OrderEvent::Accepted {
                    timestamp: TS,
                    internal_order_id: id("new3"),
                    venue_order_id: VenueOrderId::new("901"),
                    transaction_hash: hash,
                },
            ]
        );
    }

    #[test]
    fn an_event_that_does_not_decode_stops_order_entry() {
        let mut adapter = adapter();
        let deployment = Deployment::mainnet();
        let batch = built(
            &mut adapter,
            &[OrderRequest::Submit(submit("o1", Side::Sell, 1.36, 10.0))],
        );
        let outcome = execution(vec![event(&deployment, "PostedOrder", vec![1, 2, 3])]);
        assert!(adapter.executed(&batch, &outcome, TS).is_err());
    }

    #[test]
    fn a_crossing_post_only_order_is_rejected_and_its_batch_rolled_back() {
        let mut adapter = adapter();
        let deployment = Deployment::mainnet();
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Cancel(cancel("old1", Some(11))),
                replace("old2", 12, submit("crosses", Side::Buy, 1.35, 10.0)),
                OrderRequest::Submit(submit("innocent", Side::Sell, 1.36, 10.0)),
            ],
        );
        // The replace's order is the first placed: command 6.
        let mut failure = abort(&deployment, "clearing_house", "execute_limit_order", 47);
        failure.command = Some(6);
        let events = adapter.failed(&batch, &failure, Some("Digest2"), TS);
        let summary: Vec<(String, &'static str)> = events
            .iter()
            .map(|event| match event {
                OrderEvent::Rejected {
                    internal_order_id,
                    reason,
                    ..
                }
                | OrderEvent::CancelRejected {
                    internal_order_id,
                    reason,
                    ..
                } => (internal_order_id.to_string(), reason.code()),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("old1".to_owned(), "batch_rolled_back"),
                ("old2".to_owned(), "batch_rolled_back"),
                ("crosses".to_owned(), "post_only_would_cross"),
                ("innocent".to_owned(), "batch_rolled_back"),
            ]
        );
        // Only the order that crossed says why; none counts as unexpected.
        assert!(events.iter().all(|event| match event {
            OrderEvent::Rejected { reason, .. } | OrderEvent::CancelRejected { reason, .. } => {
                reason.kind() != RejectKind::Unexpected
            }
            _ => true,
        }));
        assert!(events.iter().all(|event| matches!(
            event,
            OrderEvent::Rejected { transaction_hash: Some(hash), .. }
            | OrderEvent::CancelRejected { transaction_hash: Some(hash), .. } if hash == "Digest2"
        )));
        // The rejected orders' client order IDs are free of their mapping.
        assert!(adapter.client_order_ids().is_empty());
    }

    #[test]
    fn an_ioc_that_misses_expires_instead_of_being_rejected() {
        for (ioc_mode, call, function, code) in [
            (
                IocOrderMode::ImmediateOrCancel,
                "end_session",
                "end_session_",
                11,
            ),
            (
                IocOrderMode::FillOrKill,
                "place_limit_order",
                "execute_limit_order",
                46,
            ),
        ] {
            let mut adapter = adapter();
            adapter.config.ioc_mode = ioc_mode;
            let ioc = SubmitOrderRequest {
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                post_only: false,
                ..submit("ioc", Side::Buy, 1.35, 10.0)
            };
            let batch = built(
                &mut adapter,
                &[
                    OrderRequest::Cancel(cancel("old", Some(11))),
                    OrderRequest::Submit(ioc),
                ],
            );
            let command = calls(&batch).iter().position(|name| name == call).unwrap();
            let mut failure = abort(&Deployment::mainnet(), "clearing_house", function, code);
            failure.command = Some(command.try_into().unwrap());
            let events = adapter.failed(&batch, &failure, Some("Digest2"), TS);
            assert!(
                matches!(
                    events.as_slice(),
                    [
                        OrderEvent::CancelRejected { reason: RejectReason::BatchRolledBack, .. },
                        OrderEvent::Expired { internal_order_id, transaction_hash: Some(hash), .. },
                    ] if internal_order_id.as_str() == "ioc" && hash == "Digest2"
                ),
                "{events:?}"
            );
            assert!(adapter.client_order_ids().is_empty());
        }
    }

    #[test]
    fn a_replace_whose_parent_is_gone_rejects_only_the_new_order() {
        let mut adapter = adapter();
        let batch = built(
            &mut adapter,
            &[replace("old", 12, submit("new", Side::Buy, 1.35, 10.0))],
        );
        assert_eq!(batch.strict_cancel_command, Some(1));
        let mut failure = missing_order();
        failure.command = Some(1);
        assert_eq!(
            adapter.failed(&batch, &failure, None, TS),
            vec![OrderEvent::Rejected {
                timestamp: TS,
                internal_order_id: InternalOrderId::from("new"),
                reason: RejectReason::ReplacedOrderGone,
                transaction_hash: None,
            }]
        );
    }

    #[test]
    fn with_several_replaces_a_gone_parent_is_not_pinned_on_any_of_them() {
        let mut adapter = adapter();
        let batch = built(
            &mut adapter,
            &[
                replace("old1", 12, submit("new1", Side::Buy, 1.35, 10.0)),
                replace("old2", 13, submit("new2", Side::Sell, 1.36, 10.0)),
            ],
        );
        let mut failure = missing_order();
        failure.command = batch.strict_cancel_command.map(u64::from);
        let events = adapter.failed(&batch, &failure, None, TS);
        let codes: Vec<&str> = events
            .iter()
            .map(|event| match event {
                OrderEvent::Rejected { reason, .. } | OrderEvent::CancelRejected { reason, .. } => {
                    reason.code()
                }
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(
            codes,
            [
                "batch_rolled_back",
                "batch_rolled_back",
                "batch_rolled_back",
                "batch_rolled_back"
            ]
        );
    }

    #[test]
    fn an_abort_outside_any_order_is_every_orders_answer() {
        let mut adapter = adapter();
        let deployment = Deployment::mainnet();
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Submit(submit("a", Side::Buy, 1.35, 10.0)),
                OrderRequest::Submit(submit("b", Side::Sell, 1.36, 10.0)),
            ],
        );
        // Raised by start_session, command 1: the market is paused.
        let mut failure = abort(
            &deployment,
            "clearing_house",
            "assert_market_is_not_paused",
            32,
        );
        failure.command = Some(1);
        let events = adapter.failed(&batch, &failure, None, TS);
        assert_eq!(events.len(), 2);
        for event in events {
            assert!(
                matches!(&event, OrderEvent::Rejected { reason: RejectReason::VenueError(text), .. } if text.contains("market is paused")),
                "{event:?}"
            );
        }
    }

    #[test]
    fn a_session_that_finds_no_position_is_a_venue_error_for_every_order() {
        let mut adapter = adapter();
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Cancel(cancel("old1", Some(11))),
                OrderRequest::Submit(submit("a", Side::Buy, 1.35, 10.0)),
                OrderRequest::Submit(submit("b", Side::Sell, 1.36, 10.0)),
            ],
        );
        let session = batch.session_command.unwrap();
        assert_eq!(calls(&batch)[usize::from(session)], "start_session");
        let mut failure = missing_position();
        failure.command = Some(u64::from(session));
        let codes: Vec<(&str, String)> = adapter
            .failed(&batch, &failure, None, TS)
            .iter()
            .map(|event| match event {
                OrderEvent::Rejected { reason, .. } | OrderEvent::CancelRejected { reason, .. } => {
                    (reason.code(), reason.message().to_owned())
                }
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(codes.len(), 3);
        assert_eq!(codes[0].0, "batch_rolled_back");
        for (code, message) in &codes[1..] {
            assert_eq!(*code, "venue_error");
            assert!(message.contains("no position in this market"), "{message}");
        }

        // The same abort raised by any other command is not read as that.
        let mut elsewhere = missing_position();
        elsewhere.command = Some(u64::from(session) + 1);
        let events = adapter.failed(&batch, &elsewhere, None, TS);
        assert!(events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected {
                reason: RejectReason::Reverted(_),
                ..
            }
        )));
        assert!(!events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { reason: RejectReason::VenueError(text), .. } if text.contains("no position")
        )));
    }

    #[test]
    fn a_batch_that_was_never_sent_is_rejected_as_not_sent() {
        let mut adapter = adapter();
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Cancel(cancel("old1", Some(11))),
                replace("old2", 12, submit("new2", Side::Buy, 1.35, 10.0)),
                OrderRequest::Submit(submit("new3", Side::Sell, 1.36, 10.0)),
            ],
        );
        let events = adapter.not_sent(&batch, "submitting transactions is not enabled", TS);
        let summary: Vec<(String, &'static str, RejectKind)> = events
            .iter()
            .map(|event| match event {
                OrderEvent::Rejected {
                    internal_order_id,
                    reason,
                    transaction_hash: None,
                    ..
                }
                | OrderEvent::CancelRejected {
                    internal_order_id,
                    reason,
                    transaction_hash: None,
                    ..
                } => (internal_order_id.to_string(), reason.code(), reason.kind()),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("old1".to_owned(), "not_sent", RejectKind::UnknownOutcome),
                ("old2".to_owned(), "batch_rolled_back", RejectKind::Expected),
                ("new2".to_owned(), "not_sent", RejectKind::UnknownOutcome),
                ("new3".to_owned(), "not_sent", RejectKind::UnknownOutcome),
            ]
        );
    }

    fn self_match(order_id: u128, client_order_id: Option<u64>) -> MakerEntry {
        MakerEntry {
            maker_account_id: ACCOUNT_ID,
            taker_account_id: ACCOUNT_ID,
            order_id,
            client_order_id,
            filled_size: 0,
            remaining_size: 0,
            canceled_size: 10_000_000_000,
            cancelation_reason: Some(6),
        }
    }

    fn posted(order_id: u128, client_order_id: u64) -> Vec<u8> {
        posted_order(
            market_bytes(),
            ACCOUNT_ID,
            order_id,
            Some(client_order_id),
            10_000_000_000,
        )
    }

    /// Place `id` as a bid and ack it, as an earlier cycle would.
    fn resting_bid(adapter: &mut AftermathPerpsOrderEntry, id: &str, order_id: u128) -> u64 {
        let deployment = Deployment::mainnet();
        let batch = built(
            adapter,
            &[OrderRequest::Submit(submit(id, Side::Buy, 1.35, 10.0))],
        );
        let Leg::Submit {
            client_order_id, ..
        } = batch.legs[0]
        else {
            panic!("a submit leg");
        };
        let acked = adapter
            .executed(
                &batch,
                &execution(vec![event(
                    &deployment,
                    "PostedOrder",
                    posted(order_id, client_order_id),
                )]),
                TS,
            )
            .unwrap();
        assert!(matches!(acked.as_slice(), [OrderEvent::Accepted { .. }]));
        client_order_id
    }

    #[test]
    fn a_resting_order_our_own_new_order_removed_is_reported_expired() {
        let mut adapter = adapter();
        let deployment = Deployment::mainnet();
        let bid_client_id = resting_bid(&mut adapter, "bid", 800);
        // A post-only ask at our own bid: the venue removes the bid, posts
        // the ask, and emits no CanceledOrder for the bid.
        let batch = built(
            &mut adapter,
            &[OrderRequest::Submit(submit("ask", Side::Sell, 1.35, 10.0))],
        );
        let ask_client_id = bid_client_id + 1;
        let outcome = execution(vec![
            event(
                &deployment,
                "FilledMakerOrders",
                filled_maker_orders(market_bytes(), &[self_match(800, Some(bid_client_id))]),
            ),
            event(&deployment, "PostedOrder", posted(801, ask_client_id)),
        ]);
        let hash = Some("Digest1".to_owned());
        assert_eq!(
            adapter.executed(&batch, &outcome, TS).unwrap(),
            vec![
                OrderEvent::Accepted {
                    timestamp: TS,
                    internal_order_id: InternalOrderId::from("ask"),
                    venue_order_id: VenueOrderId::new("801"),
                    transaction_hash: hash.clone(),
                },
                OrderEvent::Expired {
                    timestamp: TS,
                    internal_order_id: InternalOrderId::from("bid"),
                    transaction_hash: hash,
                },
            ]
        );
        // The removed order's client order ID no longer names it.
        assert_eq!(adapter.client_order_ids().internal(bid_client_id), None);
        assert_eq!(
            adapter.client_order_ids().internal(ask_client_id),
            Some(&InternalOrderId::from("ask"))
        );
    }

    #[test]
    fn other_accounts_and_markets_entries_and_unknown_orders_change_nothing() {
        let mut adapter = adapter();
        let deployment = Deployment::mainnet();
        let bid_client_id = resting_bid(&mut adapter, "bid", 800);
        let batch = built(
            &mut adapter,
            &[OrderRequest::Submit(submit("ask", Side::Sell, 1.36, 10.0))],
        );
        let other_account = MakerEntry {
            maker_account_id: ACCOUNT_ID + 1,
            ..self_match(700, Some(bid_client_id))
        };
        let outcome = execution(vec![
            event(
                &deployment,
                "FilledMakerOrders",
                filled_maker_orders(
                    market_bytes(),
                    &[
                        other_account,
                        // Ours, but from an earlier run or with no client order ID.
                        self_match(701, Some(1)),
                        self_match(702, None),
                    ],
                ),
            ),
            // The same entry in another market.
            event(
                &deployment,
                "FilledMakerOrders",
                filled_maker_orders([0xee; 32], &[self_match(800, Some(bid_client_id))]),
            ),
            event(&deployment, "PostedOrder", posted(801, bid_client_id + 1)),
        ]);
        let events = adapter.executed(&batch, &outcome, TS).unwrap();
        assert!(
            matches!(events.as_slice(), [OrderEvent::Accepted { .. }]),
            "{events:?}"
        );
        assert_eq!(
            adapter.client_order_ids().internal(bid_client_id),
            Some(&InternalOrderId::from("bid"))
        );
    }

    #[test]
    fn our_resting_order_that_did_more_than_leave_the_book_stops_order_entry() {
        let deployment = Deployment::mainnet();
        for entry in [
            MakerEntry {
                filled_size: 1,
                ..self_match(800, Some(FIRST_CLIENT_ID))
            },
            MakerEntry {
                remaining_size: 1,
                ..self_match(800, Some(FIRST_CLIENT_ID))
            },
            MakerEntry {
                canceled_size: 0,
                ..self_match(800, Some(FIRST_CLIENT_ID))
            },
        ] {
            let mut adapter = adapter();
            resting_bid(&mut adapter, "bid", 800);
            let batch = built(
                &mut adapter,
                &[OrderRequest::Submit(submit("ask", Side::Sell, 1.35, 10.0))],
            );
            let outcome = execution(vec![event(
                &deployment,
                "FilledMakerOrders",
                filled_maker_orders(market_bytes(), &[entry]),
            )]);
            assert!(adapter.executed(&batch, &outcome, TS).is_err());
        }
    }

    #[test]
    fn a_self_match_beside_cancels_replaces_and_an_order_of_the_same_batch() {
        let mut adapter = adapter();
        let deployment = Deployment::mainnet();
        let resting_client_id = resting_bid(&mut adapter, "resting", 800);
        // One cycle: a cancel, a replace, a bid, and an ask that meets both
        // our resting bid and the bid this same batch posts.
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Cancel(cancel("old1", Some(11))),
                replace("old2", 12, submit("new2", Side::Sell, 1.40, 10.0)),
                OrderRequest::Submit(submit("bid", Side::Buy, 1.35, 10.0)),
                OrderRequest::Submit(submit("ask", Side::Sell, 1.35, 10.0)),
            ],
        );
        let client_ids: Vec<u64> = batch
            .legs
            .iter()
            .filter_map(|leg| match leg {
                Leg::Submit {
                    client_order_id, ..
                }
                | Leg::Replace {
                    client_order_id, ..
                } => Some(*client_order_id),
                Leg::Cancel { .. } => None,
            })
            .collect();
        let [new2, bid, ask] = client_ids[..] else {
            panic!("three orders: {client_ids:?}");
        };
        let outcome = execution(vec![
            event(
                &deployment,
                "CanceledOrder",
                canceled_order(market_bytes(), ACCOUNT_ID, 11),
            ),
            event(
                &deployment,
                "CanceledOrder",
                canceled_order(market_bytes(), ACCOUNT_ID, 12),
            ),
            event(&deployment, "PostedOrder", posted(900, new2)),
            event(&deployment, "PostedOrder", posted(901, bid)),
            event(
                &deployment,
                "FilledMakerOrders",
                filled_maker_orders(
                    market_bytes(),
                    &[
                        self_match(901, Some(bid)),
                        self_match(800, Some(resting_client_id)),
                    ],
                ),
            ),
            event(&deployment, "PostedOrder", posted(902, ask)),
        ]);
        let summary: Vec<(&'static str, String)> = adapter
            .executed(&batch, &outcome, TS)
            .unwrap()
            .iter()
            .map(|event| {
                let kind = match event {
                    OrderEvent::Accepted { .. } => "accepted",
                    OrderEvent::CancelAccepted { .. } => "cancel_accepted",
                    OrderEvent::Expired { .. } => "expired",
                    other => panic!("unexpected {other:?}"),
                };
                (kind, event.internal_order_id().to_string())
            })
            .collect();
        let row = |kind: &'static str, id: &str| (kind, id.to_owned());
        assert_eq!(
            summary,
            vec![
                row("cancel_accepted", "old1"),
                row("cancel_accepted", "old2"),
                row("accepted", "new2"),
                row("accepted", "bid"),
                row("accepted", "ask"),
                // The bid was acked, then removed in the same session.
                row("expired", "bid"),
                row("expired", "resting"),
            ]
        );
    }

    #[test]
    fn post_only_ioc_is_refused_and_taking_ioc_order_reports_taker_fill() {
        let mut adapter = adapter();
        let mut bad_ioc = submit("bad_ioc", Side::Buy, 1.35, 10.0);
        bad_ioc.order_type = OrderType::Ioc;
        bad_ioc.time_in_force = TimeInForce::Ioc;
        bad_ioc.post_only = true;
        let built_bad = adapter
            .build(&[OrderRequest::Submit(bad_ioc)], NOW_MS, TS)
            .unwrap();
        assert_eq!(built_bad.batch, None);
        assert!(matches!(
            built_bad.refused.as_slice(),
            [OrderEvent::Rejected { reason: RejectReason::InvalidOrder(text), .. }]
                if text == UNSUPPORTED_ORDER_TYPE
        ));

        let mut ioc = submit("ioc", Side::Buy, 1.35, 10.0);
        ioc.order_type = OrderType::Ioc;
        ioc.time_in_force = TimeInForce::Ioc;
        ioc.post_only = false;
        let batch = built(&mut adapter, &[OrderRequest::Submit(ioc)]);
        let fill_price_raw = 1_350_000_000u64;
        let ask_oid = super::super::ids::order_id(Side::Sell, fill_price_raw, 1);
        let execution = Execution {
            digest: "taker-tx".to_owned(),
            checkpoint: Some(500),
            timestamp_ms: Some(NOW_MS),
            failure: None,
            gas: crate::sui::exec::GasUsed {
                computation_cost: 100_000,
                storage_cost: 0,
                storage_rebate: 0,
                non_refundable_storage_fee: 0,
            },
            events: vec![Event {
                sender: None,
                event_type: Deployment::mainnet().event_type("FilledMakerOrders"),
                contents: filled_maker_orders(
                    fixtures::market().clearing_house.id.into_inner(),
                    &[MakerEntry {
                        maker_account_id: 99,
                        taker_account_id: ACCOUNT_ID,
                        order_id: ask_oid,
                        client_order_id: Some(777),
                        filled_size: 10_000_000_000,
                        remaining_size: 0,
                        canceled_size: 0,
                        cancelation_reason: None,
                    }],
                ),
            }],
            changed_objects: Vec::new(),
            balance_changes: Vec::new(),
        };
        let events = adapter.executed(&batch, &execution, TS).unwrap();
        assert!(matches!(
            events.as_slice(),
            [OrderEvent::Filled {
                internal_order_id,
                liquidity: FillLiquidity::Aggressive,
                side: Side::Buy,
                left_book: true,
                ..
            }] if internal_order_id.as_str() == "ioc"
        ));
    }

    #[test]
    fn an_order_without_a_ttl_never_expires() {
        let mut adapter = adapter();
        adapter.config.order_ttl_ms = None;
        let batch = built(
            &mut adapter,
            &[OrderRequest::Submit(submit("o1", Side::Sell, 1.36, 10.0))],
        );
        let none: Option<u64> = None;
        assert_eq!(batch.programmable.inputs[12], pure(&none));
    }

    #[test]
    fn an_expired_order_is_cleared_off_the_book_by_the_next_transaction() {
        let mut adapter = adapter();
        let client_id = resting_bid(&mut adapter, "bid", 800);
        let expiration = NOW_MS + 60_000;
        assert_eq!(adapter.expire_resting_orders(expiration, TS), vec![]);
        assert_eq!(
            adapter.expire_resting_orders(expiration + 1, TS),
            vec![OrderEvent::Expired {
                timestamp: TS,
                internal_order_id: InternalOrderId::from("bid"),
                transaction_hash: None,
            }]
        );
        assert_eq!(adapter.expire_resting_orders(expiration + 2, TS), vec![]);
        // It is still on the book, so a sweep has to cancel it.
        assert_eq!(adapter.resting_order_ids(), vec![800]);

        let quote = |id| [OrderRequest::Submit(submit(id, Side::Buy, 1.35, 10.0))];
        let sweeps = |batch: &Batch| calls(batch).contains(&"try_cancel_orders".to_owned());
        // A transaction that fails clears nothing.
        let batch = built(&mut adapter, &quote("o2"));
        assert!(sweeps(&batch));
        adapter.not_sent(&batch, "test", TS);
        let batch = built(&mut adapter, &quote("o3"));
        assert!(sweeps(&batch));
        assert_eq!(
            batch
                .programmable
                .inputs
                .iter()
                .filter(|i| **i == pure(&800u128))
                .count(),
            1
        );
        let outcome = execution(vec![event(
            &Deployment::mainnet(),
            "PostedOrder",
            posted(801, client_id + 2),
        )]);
        let events = adapter.executed(&batch, &outcome, TS).unwrap();
        assert!(
            matches!(events.as_slice(), [OrderEvent::Accepted { .. }]),
            "{events:?}"
        );
        assert_eq!(adapter.resting_order_ids(), vec![801]);
        assert!(!sweeps(&built(&mut adapter, &quote("o4"))));
    }

    /// `cancel_orders` aborts if the parent is gone, so the same transaction
    /// must not clear it first.
    #[test]
    fn a_replace_sent_before_its_parent_was_reported_expired_still_works() {
        let mut adapter = adapter();
        resting_bid(&mut adapter, "bid", 800);
        assert_eq!(adapter.expire_resting_orders(NOW_MS + 60_001, TS).len(), 1);
        let batch = built(
            &mut adapter,
            &[replace("bid", 800, submit("new", Side::Buy, 1.34, 10.0))],
        );
        let calls = calls(&batch);
        assert!(calls.contains(&"cancel_orders".to_owned()), "{calls:?}");
        assert!(
            !calls.contains(&"try_cancel_orders".to_owned()),
            "{calls:?}"
        );
    }

    #[test]
    fn decode_checkpoint_maker_events_emits_passive_fill_and_expired() {
        let mut adapter = adapter();
        let batch = built(
            &mut adapter,
            &[
                OrderRequest::Submit(submit("o1", Side::Sell, 1.36, 10.0)),
                OrderRequest::Submit(submit("o2", Side::Buy, 1.34, 5.0)),
            ],
        );
        let ask_oid = super::super::ids::order_id(Side::Sell, 1_360_000_000, 1);
        let bid_oid = super::super::ids::order_id(Side::Buy, 1_340_000_000, 2);
        let posted = Execution {
            digest: "post-tx".to_owned(),
            checkpoint: Some(100),
            timestamp_ms: Some(NOW_MS),
            failure: None,
            gas: crate::sui::exec::GasUsed {
                computation_cost: 100_000,
                storage_cost: 0,
                storage_rebate: 0,
                non_refundable_storage_fee: 0,
            },
            events: vec![
                Event {
                    sender: None,
                    event_type: Deployment::mainnet().event_type("PostedOrder"),
                    contents: posted_order(
                        market_bytes(),
                        ACCOUNT_ID,
                        ask_oid,
                        Some(FIRST_CLIENT_ID),
                        10_000_000_000,
                    ),
                },
                Event {
                    sender: None,
                    event_type: Deployment::mainnet().event_type("PostedOrder"),
                    contents: posted_order(
                        market_bytes(),
                        ACCOUNT_ID,
                        bid_oid,
                        Some(FIRST_CLIENT_ID + 1),
                        5_000_000_000,
                    ),
                },
            ],
            changed_objects: Vec::new(),
            balance_changes: Vec::new(),
        };
        let _ = adapter.executed(&batch, &posted, TS).unwrap();

        let contents = filled_maker_orders(
            market_bytes(),
            &[
                MakerEntry {
                    maker_account_id: ACCOUNT_ID,
                    taker_account_id: 99,
                    order_id: ask_oid,
                    client_order_id: Some(FIRST_CLIENT_ID),
                    filled_size: 10_000_000_000,
                    remaining_size: 0,
                    canceled_size: 0,
                    cancelation_reason: None,
                },
                MakerEntry {
                    maker_account_id: ACCOUNT_ID,
                    taker_account_id: 88,
                    order_id: bid_oid,
                    client_order_id: Some(FIRST_CLIENT_ID + 1),
                    filled_size: 0,
                    remaining_size: 0,
                    canceled_size: 5_000_000_000,
                    cancelation_reason: Some(5),
                },
            ],
        );
        let decoded = adapter
            .decode_checkpoint_maker_events("ckpt-tx", 3, &contents, TS + 10)
            .unwrap();
        assert_eq!(decoded.len(), 2);
        assert!(matches!(
            &decoded[0],
            OrderEvent::Filled {
                internal_order_id,
                liquidity: FillLiquidity::Passive,
                side: Side::Sell,
                left_book: true,
                ..
            } if internal_order_id.as_str() == "o1"
        ));
        assert!(matches!(
            &decoded[1],
            OrderEvent::Expired {
                internal_order_id,
                ..
            } if internal_order_id.as_str() == "o2"
        ));
        assert!(adapter.resting_order_ids().is_empty());

        // The same checkpoint again: the order it filled is forgotten, but
        // its fill is not a stranger's and is not reported twice.
        assert!(
            adapter
                .decode_checkpoint_maker_events("ckpt-tx", 3, &contents, TS + 10)
                .unwrap()
                .is_empty()
        );
    }

    /// Our transaction is answered before the checkpoint that carries the
    /// fills before it.
    #[test]
    fn a_partial_fill_read_after_its_order_left_the_book_still_counts() {
        let deployment = Deployment::mainnet();
        let oid = super::super::ids::order_id(Side::Buy, 1_350_000_000, 1);
        let entry = || self_match(oid, Some(FIRST_CLIENT_ID));
        let canceled = canceled_order(market_bytes(), ACCOUNT_ID, oid);
        let self_matched = filled_maker_orders(market_bytes(), &[entry()]);
        for (request, name, removal) in [
            (
                OrderRequest::Cancel(cancel("bid", Some(oid))),
                "CanceledOrder",
                &canceled,
            ),
            (
                replace("bid", oid, submit("new", Side::Buy, 1.34, 10.0)),
                "CanceledOrder",
                &canceled,
            ),
            (
                OrderRequest::Submit(submit("new", Side::Sell, 1.35, 10.0)),
                "FilledMakerOrders",
                &self_matched,
            ),
        ] {
            let mut adapter = adapter();
            resting_bid(&mut adapter, "bid", oid);
            let batch = built(&mut adapter, &[request]);
            let outcome = execution(vec![
                event(&deployment, name, removal.clone()),
                event(&deployment, "PostedOrder", posted(900, FIRST_CLIENT_ID + 1)),
            ]);
            adapter.executed(&batch, &outcome, TS).unwrap();

            let partial_fill = MakerEntry {
                taker_account_id: 99,
                filled_size: 4_000_000_000,
                remaining_size: 6_000_000_000,
                canceled_size: 0,
                cancelation_reason: None,
                ..entry()
            };
            let contents = filled_maker_orders(market_bytes(), &[partial_fill]);
            let events = adapter
                .decode_checkpoint_maker_events("taker-tx", 0, &contents, TS)
                .unwrap();
            assert!(
                matches!(
                    events.as_slice(),
                    [OrderEvent::Filled { internal_order_id, quantity: 4.0, left_book: false, .. }]
                        if internal_order_id.as_str() == "bid"
                ),
                "{:?}: {events:?}",
                batch.legs
            );
            // The checkpoint's copy of our own transaction, already answered.
            if name == "CanceledOrder" {
                let event = adapter.decode_checkpoint_cancel_event("own-tx", removal, TS);
                assert_eq!(event, Ok(None));
            } else {
                let events = adapter.decode_checkpoint_maker_events("own-tx", 0, removal, TS);
                assert_eq!(events, Ok(vec![]));
            }
            assert!(adapter.ended_orders.is_empty());
        }
    }

    #[test]
    fn a_fill_on_our_account_of_an_order_we_did_not_send_is_an_error() {
        let mut adapter = adapter();
        let stranger = |client_order_id: Option<u64>, filled_size: u64| {
            filled_maker_orders(
                market_bytes(),
                &[MakerEntry {
                    maker_account_id: ACCOUNT_ID,
                    taker_account_id: 99,
                    order_id: super::super::ids::order_id(Side::Sell, 1_360_000_000, 7),
                    client_order_id,
                    filled_size,
                    remaining_size: 0,
                    canceled_size: if filled_size == 0 { 1_000_000_000 } else { 0 },
                    cancelation_reason: None,
                }],
            )
        };
        // Traded from another client, with or without a client order ID.
        for client_order_id in [None, Some(FIRST_CLIENT_ID + 500)] {
            let err = adapter
                .decode_checkpoint_maker_events(
                    "other-tx",
                    0,
                    &stranger(client_order_id, 1_000_000_000),
                    TS,
                )
                .unwrap_err();
            assert!(err.contains("another client"), "{err}");
        }
        // Removed without trading, as our own transaction's self-match is:
        // nothing changes the position, so nothing to report.
        assert!(
            adapter
                .decode_checkpoint_maker_events("own-tx", 0, &stranger(None, 0), TS)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn all_five_aftermath_order_types_build_expected_move_calls() {
        // 1. Post-Only GTC (code 2)
        let mut a = adapter();
        let po = built(
            &mut a,
            &[OrderRequest::Submit(submit("po", Side::Buy, 1.35, 10.0))],
        );
        assert!(po.programmable.commands.iter().any(|c| matches!(
            c,
            Command::MoveCall(call) if call.function.as_str() == "place_limit_order"
        )));
        assert!(po.programmable.inputs.contains(&pure(&2u64)));

        // 2. Standard GTC (code 0)
        let mut std_req = submit("std", Side::Buy, 1.35, 10.0);
        std_req.post_only = false;
        let std_batch = built(&mut a, &[OrderRequest::Submit(std_req)]);
        assert!(std_batch.programmable.inputs.contains(&pure(&0u64)));

        // 3. Immediate-or-Cancel (code 3)
        let mut ioc_req = submit("ioc", Side::Buy, 1.35, 10.0);
        ioc_req.order_type = OrderType::Ioc;
        ioc_req.time_in_force = TimeInForce::Ioc;
        ioc_req.post_only = false;
        let ioc_batch = built(&mut a, &[OrderRequest::Submit(ioc_req.clone())]);
        assert!(ioc_batch.programmable.inputs.contains(&pure(&3u64)));

        // 4. Fill-or-Kill (code 1)
        a.config.ioc_mode = IocOrderMode::FillOrKill;
        let fok_batch = built(&mut a, &[OrderRequest::Submit(ioc_req.clone())]);
        assert!(fok_batch.programmable.inputs.contains(&pure(&1u64)));

        // 5. Market (`place_market_order`)
        a.config.ioc_mode = IocOrderMode::Market;
        let mkt_batch = built(&mut a, &[OrderRequest::Submit(ioc_req)]);
        assert!(mkt_batch.programmable.commands.iter().any(|c| matches!(
            c,
            Command::MoveCall(call) if call.function.as_str() == "place_market_order"
        )));
    }

    #[test]
    fn cancel_forgets_client_order_id_and_checkpoint_cancel_detects_external_cancel() {
        use crate::aftermath_perps::order_entry::ids::order_id;
        let dep = Deployment::mainnet();
        let mkt = market_bytes();
        let mut a = adapter();
        let batch = built(
            &mut a,
            &[OrderRequest::Submit(submit("o1", Side::Buy, 1.35, 10.0))],
        );
        let oid = order_id(Side::Buy, 1_350_000_000, 1);
        let posted = execution(vec![event(
            &dep,
            "PostedOrder",
            posted_order(mkt, ACCOUNT_ID, oid, Some(FIRST_CLIENT_ID), 10_000_000_000),
        )]);
        a.executed(&batch, &posted, TS).unwrap();
        assert_eq!(a.client_order_ids().len(), 1);
        assert_eq!(a.resting_order_ids(), vec![oid]);

        // Canceling via adapter forgets both resting_order_ids and client_order_ids.
        let cancel_batch = built(&mut a, &[OrderRequest::Cancel(cancel("o1", Some(oid)))]);
        let canceled = execution(vec![event(
            &dep,
            "CanceledOrder",
            canceled_order(mkt, ACCOUNT_ID, oid),
        )]);
        let evs = a.executed(&cancel_batch, &canceled, TS + 1).unwrap();
        assert!(matches!(
            evs.as_slice(),
            [OrderEvent::CancelAccepted { .. }]
        ));
        assert!(a.resting_order_ids().is_empty());
        assert!(a.client_order_ids().is_empty());

        // A second order canceled externally (not via adapter.executed) is detected on checkpoint stream.
        let batch2 = built(
            &mut a,
            &[OrderRequest::Submit(submit("o2", Side::Buy, 1.34, 10.0))],
        );
        let oid2 = order_id(Side::Buy, 1_340_000_000, 2);
        let posted2 = execution(vec![event(
            &dep,
            "PostedOrder",
            posted_order(
                mkt,
                ACCOUNT_ID,
                oid2,
                Some(FIRST_CLIENT_ID + 1),
                10_000_000_000,
            ),
        )]);
        a.executed(&batch2, &posted2, TS + 2).unwrap();
        assert_eq!(a.client_order_ids().len(), 1);

        let ext_cancel_bytes = canceled_order(mkt, ACCOUNT_ID, oid2);
        let detected = a
            .decode_checkpoint_cancel_event("ext-tx", &ext_cancel_bytes, TS + 3)
            .unwrap();
        assert!(matches!(
            detected,
            Some(OrderEvent::Expired { ref internal_order_id, .. })
                if internal_order_id.as_str() == "o2"
        ));
        assert!(a.resting_order_ids().is_empty());
        assert!(a.client_order_ids().is_empty());

        // Re-delivering the same cancel event is ignored.
        assert!(
            a.decode_checkpoint_cancel_event("ext-tx", &ext_cancel_bytes, TS + 4)
                .unwrap()
                .is_none()
        );
    }
}
