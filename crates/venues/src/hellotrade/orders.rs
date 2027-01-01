//! The order state behind HelloTrade order entry, with no I/O: requests in,
//! signed websocket messages out; venue messages in, order events out.
//!
//! Each order gets a trader order ID, our ID that the venue echoes on every
//! reply and execution report, and that cancels can name before the venue has
//! assigned its own order ID. It is the only key this state uses.
//!
//! Execution reports, not request replies, drive the order's state, because
//! they arrive in order on one stream: `Add` (or a first fill) accepts it,
//! `Executed` fills it, and `Cancelled` ends it. A post-only order that would
//! cross is cancelled before it is ever added; that is reported as a
//! rejection, as the exchange simulator and the other venues report it.
//!
//! At most one request per order is in flight, so an error reply, which names
//! only the trader order ID, is never ambiguous: a cancel requested before
//! the venue has processed the order's placement (its reply or any execution
//! report for it) waits until it has.
//!
//! Each order also counts what it has filled, and the state counts the
//! account's position, so that after a lost connection the venue's order
//! history and account can settle what the missed reports would have said.

mod cancel;
mod settle;

use super::instrument::OrderUnits;
use super::signing::{HelloTradeSigner, NonceClock, OrderFields};
use crate::recovery::live::{ClosedOrder, Completion, Execution, LiveLedger, LiveOrder, Recent};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    ExecutionError, FeeBps, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::HashMap;

/// Signed deadlines, in seconds from now. The venue's minimums are 7 days for
/// resting orders, and 1 hour for immediate orders, cancels, and leverage
/// updates.
const RESTING_DEADLINE_SECS: u64 = 30 * 86_400;
const IMMEDIATE_DEADLINE_SECS: u64 = 2 * 3_600;
const CANCEL_DEADLINE_SECS: u64 = 2 * 3_600;
const LEVERAGE_DEADLINE_SECS: u64 = 2 * 3_600;
/// Authentication and mass cancels only need to survive the round trip.
const SIMPLE_DEADLINE_SECS: u64 = 300;

/// Trader order IDs count centiseconds from 2026-01-01 UTC, so a restarted
/// strategy never reuses one: the venue refuses a reused ID, and fits them in
/// 36 bits (21 years). One order per centisecond is far above the venue's
/// request rate, so the counter cannot run ahead of the clock.
const TRADER_ORDER_ID_EPOCH_SECS: u64 = 1_767_225_600;
const MAX_TRADER_ORDER_ID: u64 = (1 << 36) - 1;

/// The venue's code for a cancel or replace whose order already left the book.
const ORDER_NOT_FOUND: i64 = 4041;

/// The venue's codes for a request over its per-second limit and over its
/// five-minute limit on signed requests.
const RATE_LIMITED: [i64; 2] = [4029, 4035];

#[derive(Debug)]
enum CancelState {
    None,
    /// Requested while the placement was in flight; sent once it is acknowledged.
    Deferred,
    Sent,
}

#[derive(Debug)]
struct Order {
    live: LiveOrder,
    post_only: bool,
    /// The placement has had no reply yet.
    placing: bool,
    /// The nonce the placement was signed with, until recovery learns whether
    /// the venue still accepts it.
    nonce: Option<u64>,
    cancel: CancelState,
    matches: HashMap<u64, u64>,
    filled_notional: f64,
}

/// A fill already reported to the strategy, kept so that the venue cancelling
/// its trade can be undone.
struct ReportedFill {
    internal_order_id: InternalOrderId,
    side: Side,
    lots: u64,
    price: f64,
    quantity: f64,
    fee_quote: f64,
    reversed: bool,
}

/// What a venue message implies: order events, and requests now due.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Reaction {
    /// Each with the venue's time, where its message gave one.
    pub events: Vec<VenueEvent>,
    /// Each with the order it is for.
    pub send: Vec<(InternalOrderId, String)>,
}

/// A signed `placeOrder` ready to send, paired with its trader order ID.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Placement {
    pub message: String,
    pub trader_order_id: u64,
}

/// A signed cancelAll and the cancels whose send it times.
pub(crate) struct CancelAll {
    pub message: String,
    pub covered: Vec<InternalOrderId>,
}

/// What to do with a cancel request.
#[derive(Debug, PartialEq)]
pub(crate) enum CancelAction {
    Send(String),
    /// Waits for the placement's acknowledgment; nothing to send yet.
    Deferred,
    /// Nothing will be sent: the reason for a cancel rejection.
    Refused(RejectReason),
}

struct FinalReport {
    closed: ClosedOrder,
    matches: HashMap<u64, u64>,
    identified: u64,
    side: Side,
    venue: Option<String>,
}

pub(crate) struct HelloTradeOrders {
    pub(super) ledger: LiveLedger,
    instrument: InstrumentId,
    units: OrderUnits,
    signer: HelloTradeSigner,
    fees: FeeBps,
    nonces: NonceClock,
    /// Orders still open, by trader order ID.
    orders: HashMap<u64, Order>,
    trader_order_ids: HashMap<InternalOrderId, u64>,
    closed: Recent<u64, FinalReport>,
    /// By match ID. Fills settled from the order history have none.
    fills: Recent<u64, ReportedFill>,
    next_trader_order_id: u64,
    /// The account's signed position, in quantity units: as read at startup,
    /// then moved by every fill reported.
    position: i128,
}

impl HelloTradeOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        units: OrderUnits,
        signer: HelloTradeSigner,
        fees: FeeBps,
        now: Timestamp,
    ) -> Self {
        let first = trader_order_id_floor(now);
        Self {
            instrument,
            units,
            signer,
            fees,
            ledger: LiveLedger::default(),
            nonces: NonceClock::default(),
            orders: HashMap::new(),
            trader_order_ids: HashMap::new(),
            closed: Recent::default(),
            fills: Recent::default(),
            next_trader_order_id: first,
            position: 0,
        }
    }

    /// Whether a cancel of `internal_order_id` waits for its placement's
    /// acknowledgment before it is sent.
    pub(crate) fn cancel_waits(&self, internal_order_id: &InternalOrderId) -> bool {
        self.trader_order_ids
            .get(internal_order_id)
            .and_then(|id| self.orders.get(id))
            .is_some_and(|order| matches!(order.cancel, CancelState::Deferred))
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty()
    }

    /// The trader order IDs of every open order.
    pub(crate) fn open_orders(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.orders.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub(crate) fn position(&self) -> i128 {
        self.position
    }

    /// This instrument's position in an `account_summary` reply, in quantity
    /// units. No entry means no position.
    pub(crate) fn summary_position(&self, summary: &Value) -> Result<i128, String> {
        let positions = summary["assetPositions"]
            .as_array()
            .ok_or_else(|| format!("account summary without assetPositions: {summary}"))?;
        let mut total = 0i128;
        for position in positions {
            if position["instrument"].as_str() != Some(self.units.native_id.as_str()) {
                continue;
            }
            let size = position["szi"]
                .as_str()
                .ok_or_else(|| format!("account position without szi: {position}"))?;
            let (negative, magnitude) = match size.strip_prefix('-') {
                Some(magnitude) => (true, magnitude),
                None => (false, size),
            };
            let lots = i128::from(self.units.reported_quantity(magnitude)?);
            total += if negative { -lots } else { lots };
        }
        Ok(total)
    }

    /// This instrument's cross-margin leverage in an `account_summary` reply,
    /// or `None` while the account holds no position in it: the summary lists
    /// leverage only beside a position.
    pub(crate) fn summary_leverage(&self, summary: &Value) -> Result<Option<f64>, String> {
        let positions = summary["assetPositions"]
            .as_array()
            .ok_or_else(|| format!("account summary without assetPositions: {summary}"))?;
        let Some(position) = positions.iter().find(|position| {
            position["instrument"].as_str() == Some(self.units.native_id.as_str())
                && position["marginMode"] == "Cross"
        }) else {
            return Ok(None);
        };
        position["leverage"]
            .as_f64()
            .map(Some)
            .ok_or_else(|| format!("account position without leverage: {position}"))
    }

    /// Start counting from the account's position as the venue reports it.
    pub(crate) fn set_position(&mut self, position: i128) {
        self.position = position;
    }

    pub(crate) fn position_text(&self, position: i128) -> String {
        let text = self.units.quantity_text(position.unsigned_abs() as u64);
        if position < 0 {
            format!("-{text}")
        } else {
            text
        }
    }

    /// The signed `placeOrder` for `request`, or why it cannot be sent.
    pub(crate) fn submit(
        &mut self,
        request: &SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<Placement, RejectReason> {
        use std::fmt::Write as _;

        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "HelloTrade venue trades {}, not {}",
                self.instrument, request.instrument
            )));
        }
        if self
            .trader_order_ids
            .contains_key(&request.internal_order_id)
        {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal order ID {}",
                request.internal_order_id
            )));
        }
        let (time_in_force, deadline_secs) = match (request.order_type, request.time_in_force) {
            (OrderType::Limit, TimeInForce::Gtc) => ("GTC", RESTING_DEADLINE_SECS),
            (_, TimeInForce::Ioc) | (OrderType::Ioc, _) => ("IOC", IMMEDIATE_DEADLINE_SECS),
        };
        if request.post_only && time_in_force != "GTC" {
            return Err(RejectReason::InvalidOrder(
                "HelloTrade post-only orders must rest (GTC)".to_owned(),
            ));
        }
        let price = self
            .units
            .price(request.price)
            .map_err(RejectReason::InvalidPrice)?;
        let quantity = self
            .units
            .quantity(request.quantity)
            .map_err(RejectReason::InvalidSize)?;
        let size = match request.side {
            Side::Buy => i128::from(quantity),
            Side::Sell => -i128::from(quantity),
        };
        let trader_order_id = self
            .allocate_trader_order_id(now)
            .map_err(RejectReason::InvalidOrder)?;
        let nonce = self.nonces.next(now / 1_000_000);
        let signature = self
            .signer
            .order(&OrderFields {
                market: self.units.market,
                size,
                limit_price: self.units.signed_price(price),
                nonce,
                deadline: now / 1_000_000_000 + deadline_secs,
            })
            .map_err(RejectReason::InvalidOrder)?;
        let mut message = String::with_capacity(896);
        let _ = write!(
            message,
            r#"{{"type":"placeOrder","traderOrderId":{trader_order_id},"orderType":"Limit","side":"{}","instrument":"{}","quantity":"{}","timeInForce":"{time_in_force}","limitPrice":"{}","marginMode":"Cross","signature":"#,
            side_text(request.side),
            self.units.native_id,
            self.units.quantity_text(quantity),
            self.units.price_text(price),
        );
        signature.write_json(&mut message);
        if request.post_only {
            message.push_str(r#","instructions":["PostOnly"]}"#);
        } else {
            message.push('}');
        }
        self.next_trader_order_id = trader_order_id + 1;
        self.trader_order_ids
            .insert(request.internal_order_id.clone(), trader_order_id);
        // Register before handing the signed placement to the outbox.
        // Only an entry still in that queue can be rejected as unsent.
        let mut live = LiveOrder::new(
            request.internal_order_id.clone(),
            request.side,
            quantity,
            time_in_force == "IOC",
            Completion::FullExecution,
        );
        self.ledger.sent(&mut live);
        self.orders.insert(
            trader_order_id,
            Order {
                live,
                post_only: request.post_only,
                placing: true,
                nonce: Some(nonce),
                cancel: CancelState::None,
                matches: HashMap::new(),
                filled_notional: 0.,
            },
        );
        Ok(Placement {
            message,
            trader_order_id,
        })
    }

    /// The body of a signed REST `update_leverage` setting this instrument's
    /// cross-margin leverage. The body takes whole leverage (5 for 5x), not
    /// the hundredths HelloTrade's docs give: a body of 500 is refused as
    /// above the instrument's maximum. The signature takes hundredths (500),
    /// as the signature docs say; mainnet accepts that pair.
    pub(crate) fn leverage_update(
        &mut self,
        leverage: u32,
        now: Timestamp,
    ) -> Result<Value, String> {
        let hundredths = leverage
            .checked_mul(100)
            .ok_or_else(|| format!("leverage {leverage} is out of range"))?;
        let signature = self.signer.leverage_update(
            self.units.market,
            hundredths,
            self.nonces.next(now / 1_000_000),
            now / 1_000_000_000 + LEVERAGE_DEADLINE_SECS,
        )?;
        Ok(json!({
            "leverage": leverage,
            "instrument": self.units.native_id,
            "marginMode": "Cross",
            "signature": signature.to_json(),
        }))
    }

    /// A signed `authenticate`. It draws on the same nonces as orders, which
    /// the venue requires to be unique per wallet.
    pub(crate) fn authenticate(&mut self, now: Timestamp) -> Result<Value, String> {
        let signature = self.signer.simple(
            self.nonces.next(now / 1_000_000),
            now / 1_000_000_000 + SIMPLE_DEADLINE_SECS,
        )?;
        Ok(json!({"type": "authenticate", "signature": signature.to_json()}))
    }

    /// Apply one raw JSON text frame from the trading websocket without
    /// building an intermediate `serde_json::Value` tree.
    pub(crate) fn on_text(
        &mut self,
        text: &str,
        now: Timestamp,
    ) -> Result<Reaction, ExecutionError> {
        let incoming: WsIncoming<'_> = match serde_json::from_str(text) {
            Ok(incoming) => incoming,
            Err(error) => {
                if let Ok(kind) = serde_json::from_str::<WsType<'_>>(text)
                    && !matches!(
                        kind.kind.as_deref(),
                        Some("orderPlaced" | "error" | "executionReport" | "massCanceled")
                    )
                {
                    return Ok(Reaction::default());
                }
                return Err(fatal(format!(
                    "HelloTrade sent invalid JSON ({error}): {text}"
                )));
            }
        };
        let mut reaction = Reaction::default();
        match incoming.kind.as_deref() {
            Some("orderPlaced") => {
                let Some(trader_order_id) = incoming.trader_order_id else {
                    return Err(fatal(format!("orderPlaced without traderOrderId: {text}")));
                };
                if self.orders.contains_key(&trader_order_id) {
                    self.placement_done(trader_order_id, now, &mut reaction);
                }
            }
            Some("error") => self.on_error_fields(
                incoming.code.unwrap_or_default(),
                &incoming.message.map(error_text).unwrap_or_default(),
                incoming.trader_order_id,
                now,
                &mut reaction,
            )?,
            Some("executionReport") => {
                let view = ReportView {
                    message_type: incoming.message_type.as_deref().unwrap_or_default(),
                    instrument: incoming.instrument.as_deref(),
                    trader_order_id: incoming.trader_order_id,
                    event_timestamp: incoming.event_timestamp,
                    order_id: incoming.order_id,
                    cancel_reason: incoming.cancel_reason.as_deref(),
                    match_id: incoming.match_id,
                    message: incoming.message,
                    side: incoming.side.as_deref(),
                    last_filled_price: incoming.last_filled_price.as_deref(),
                    last_filled_quantity: incoming.last_filled_quantity.as_deref(),
                    remaining_open_quantity: incoming.remaining_open_quantity.as_deref(),
                    maker_taker: incoming.maker_taker.as_deref(),
                    raw: &text,
                };
                self.on_report_view(&view, now, &mut reaction)?;
            }
            Some("massCanceled") => eprintln!(
                "HelloTrade cancelled {} resting orders",
                incoming
                    .number_of_orders
                    .map_or_else(|| "null".to_owned(), |n| n.to_string())
            ),
            _ => {}
        }
        Ok(reaction)
    }

    /// Apply one message from the trading websocket. An error is fatal: the
    /// venue did something this state cannot account for, such as filling an
    /// order this strategy did not place. Tests build messages as `Value`s;
    /// this sends them through the live parser.
    #[cfg(test)]
    pub(crate) fn on_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Reaction, ExecutionError> {
        self.on_text(&message.to_string(), now)
    }

    /// The venue has processed the order's placement, so a cancel waiting on
    /// it can go: no error reply for the placement can follow.
    fn placement_done(&mut self, trader_order_id: u64, now: Timestamp, reaction: &mut Reaction) {
        let order = self
            .orders
            .get_mut(&trader_order_id)
            .expect("order is open");
        if !order.placing {
            return;
        }
        order.placing = false;
        if !matches!(order.cancel, CancelState::Deferred) {
            return;
        }
        match self.cancel_message(trader_order_id, now) {
            Ok(cancel) => {
                let order = self
                    .orders
                    .get_mut(&trader_order_id)
                    .expect("order is open");
                order.cancel = CancelState::Sent;
                reaction.send.push((order.live.id().clone(), cancel));
            }
            Err(reason) => {
                let order = self
                    .orders
                    .get_mut(&trader_order_id)
                    .expect("order is open");
                order.cancel = CancelState::None;
                order.live.cancel_refused();
                reaction
                    .events
                    .push(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: now,
                        internal_order_id: order.live.id().clone(),
                        reason: RejectReason::InvalidOrder(reason),
                        transaction_hash: None,
                    }));
            }
        }
    }

    fn on_error_fields(
        &mut self,
        code: i64,
        message: &str,
        trader_order_id: Option<u64>,
        now: Timestamp,
        reaction: &mut Reaction,
    ) -> Result<(), ExecutionError> {
        let reason = format!("HelloTrade error {code}: {message}");
        let Some(trader_order_id) = trader_order_id else {
            // Only a request this state did not send, or could not be parsed,
            // fails without naming its order.
            return Err(fatal(reason));
        };
        let reason = if RATE_LIMITED.contains(&code) {
            RejectReason::RateLimited(reason)
        } else {
            // Insufficient margin, or any other refusal the venue reports by
            // code.
            RejectReason::VenueError(reason)
        };
        let Some(order) = self.orders.get_mut(&trader_order_id) else {
            // A reply about an order that has ended, such as a cancel that
            // raced its fill.
            return Ok(());
        };
        if order.placing {
            order
                .live
                .reject(reason, Stamp::Local(now), &mut reaction.events)?;
            self.remove(trader_order_id);
        } else if matches!(order.cancel, CancelState::Sent) {
            order.cancel = CancelState::None;
            // A cancel that raced a fill finds nothing; the fill's report
            // ends the order.
            if code != ORDER_NOT_FOUND {
                order.live.cancel_refused();
                reaction
                    .events
                    .push(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: now,
                        internal_order_id: order.live.id().clone(),
                        reason,
                        transaction_hash: None,
                    }));
            }
        }
        Ok(())
    }

    fn on_report_view(
        &mut self,
        report: &ReportView<'_>,
        now: Timestamp,
        reaction: &mut Reaction,
    ) -> Result<(), ExecutionError> {
        let kind = report.message_type;
        let ours = report.instrument == Some(self.units.native_id.as_str());
        match kind {
            "Add" | "Modified" | "Suspended" | "OrderStatus" | "Executed" | "Cancelled" => {}
            "TradeCancel" if ours => {
                return self.reverse_fill(report, now, reaction);
            }
            "Liquidation" | "ManualLiquidation" => {
                return Err(fatal(format!(
                    "HelloTrade liquidated the account: {}",
                    report.message.map_or("null", RawValue::get)
                )));
            }
            _ => return Ok(()),
        }
        if !ours {
            return Ok(());
        }
        let at = report
            .event_timestamp
            .filter(|&ts| ts > 0)
            .map_or(Stamp::Local(now), Stamp::Venue);
        let Some(trader_order_id) = report
            .trader_order_id
            .filter(|id| self.orders.contains_key(id))
        else {
            let Some(final_report) = report
                .trader_order_id
                .and_then(|id| self.closed.get_mut(&id))
            else {
                if kind == "Executed" {
                    return Err(fatal(format!(
                        "HelloTrade filled an order this strategy did not place or no longer tracks: {}",
                        report.raw
                    )));
                }
                return Ok(());
            };
            if let (Some(id), Some(venue)) = (report.order_id, &final_report.venue)
                && id.to_string() != *venue
            {
                return Err(fatal("HelloTrade closed order ID changed".into()));
            }
            if kind == "Executed" {
                let (id, lots) = match_steps(&self.units, report)?;
                let fill = execution(self.fees, report, id, lots, at)?;
                if fill.side != final_report.side {
                    return Err(fatal("HelloTrade late execution changed side".into()));
                }
                if !duplicate(&final_report.matches, id, lots)? {
                    let total = final_report
                        .identified
                        .checked_add(lots)
                        .ok_or_else(|| fatal("HelloTrade fill overflow".into()))?;
                    final_report.closed.check_executed(total)?;
                    final_report.matches.insert(id, lots);
                    final_report.identified = total;
                }
            } else if kind != "Cancelled" {
                final_report.closed.check(true, 0, at)?;
            }
            return Ok(());
        };
        let order = self
            .orders
            .get_mut(&trader_order_id)
            .expect("order is open");
        if kind == "Cancelled" && !order.live.accepted() && report.cancel_reason == Some("PostOnly")
        {
            order.live.reject(
                RejectReason::PostOnlyWouldCross("post-only order would have crossed".to_owned()),
                at,
                &mut reaction.events,
            )?;
        } else {
            if let Some(id) = report.order_id {
                order.live.bind(&id.to_string())?;
            }
            let client = order
                .live
                .venue()
                .ok_or_else(|| fatal(format!("HelloTrade report without orderId: {}", report.raw)))?
                .to_owned();
            match kind {
                "Executed" => {
                    let (match_id, lots) = match_steps(&self.units, report)?;
                    if duplicate(&order.matches, match_id, lots)? {
                        return Ok(());
                    }
                    let fill = execution(self.fees, report, match_id, lots, at)?;
                    let notional = fill.price * fill.quantity;
                    let remaining = self
                        .units
                        .reported_quantity(report.remaining_open_quantity.ok_or_else(|| {
                            fatal("HelloTrade fill missing remainingOpenQuantity".into())
                        })?)
                        .map_err(fatal)?;
                    // Remaining size describes the venue's progress, including
                    // earlier matches that may still be in flight.
                    let total = order
                        .live
                        .quantity()
                        .checked_sub(remaining)
                        .filter(|&n| n >= lots)
                        .ok_or_else(|| {
                            fatal("HelloTrade inconsistent remaining quantity".into())
                        })?;
                    order.live.report(
                        &client,
                        total,
                        (remaining == 0).then_some(at),
                        None,
                        &mut reaction.events,
                    )?;
                    let reported = ReportedFill {
                        internal_order_id: order.live.id().clone(),
                        side: fill.side,
                        lots,
                        price: fill.price,
                        quantity: fill.quantity,
                        fee_quote: fill.fee_quote,
                        reversed: false,
                    };
                    order.live.execute(&client, fill, &mut reaction.events)?;
                    self.fills.remember(match_id, reported);
                    order.matches.insert(match_id, lots);
                    order.filled_notional += notional;
                    self.position += signed(order.live.side(), lots);
                }
                "Cancelled" => order.live.report(
                    &client,
                    order.live.executed().max(order.live.reported()),
                    Some(at),
                    Some(at),
                    &mut reaction.events,
                )?,
                _ => order.live.accept(&client, at, &mut reaction.events),
            }
        }
        if order.live.complete() {
            self.remove(trader_order_id);
        }
        if self.orders.contains_key(&trader_order_id) {
            self.placement_done(trader_order_id, now, reaction);
        }
        Ok(())
    }

    /// The venue cancelled a trade it had reported, because the trade failed
    /// to settle on chain: take the fill back, as an opposite fill would. The
    /// order book does not change, so the order rests on with the quantity it
    /// had left, and still counts the trade as filled.
    ///
    /// A trade this state has no fill for, or a report that does not fit the
    /// fill, is fatal: the position can no longer be known.
    fn reverse_fill(
        &mut self,
        report: &ReportView<'_>,
        now: Timestamp,
        reaction: &mut Reaction,
    ) -> Result<(), ExecutionError> {
        let Some((match_id, fill)) = report
            .match_id
            .and_then(|id| Some((id, self.fills.get_mut(&id)?)))
        else {
            return Err(fatal(format!(
                "HelloTrade cancelled a trade this strategy has no fill for: {}",
                report.raw
            )));
        };
        if fill.reversed {
            return Ok(());
        }
        let text = report.raw.to_string();
        let cancelled: CancelledTrade<'_> = serde_json::from_str(&text)
            .map_err(|error| fatal(format!("HelloTrade trade cancel ({error}): {text}")))?;
        let side = match fill.side {
            Side::Buy => "Buy",
            Side::Sell => "Sell",
        };
        let lots = cancelled
            .quantity
            .map(|quantity| self.units.reported_quantity(&quantity))
            .transpose()
            .map_err(fatal)?;
        // The venue's docs do not say whether `quantity` is the trade's or,
        // as on a fill's report, the whole order's. Either covers the fill.
        if report.side.is_some_and(|reported| reported != side)
            || lots.is_some_and(|lots| lots < fill.lots)
        {
            return Err(fatal(format!(
                "HelloTrade cancelled a trade that does not match its fill ({side} {} at {}): {text}",
                fill.quantity, fill.price
            )));
        }
        eprintln!("HelloTrade cancelled a trade; taking its fill back: {text}");
        fill.reversed = true;
        let at = report
            .event_timestamp
            .filter(|&ts| ts > 0)
            .map_or(Stamp::Local(now), Stamp::Venue);
        reaction.events.push(at.event(OrderEvent::FillReversed {
            timestamp: at.timestamp(),
            internal_order_id: fill.internal_order_id.clone(),
            fill_id: match_id.to_string(),
            side: fill.side,
            price: fill.price,
            quantity: fill.quantity,
            fee_quote: fill.fee_quote,
        }));
        self.position -= signed(fill.side, fill.lots);
        Ok(())
    }

    fn cancel_message(&mut self, trader_order_id: u64, now: Timestamp) -> Result<String, String> {
        use std::fmt::Write as _;

        let signature = self.signer.cancel(
            self.units.market,
            trader_order_id,
            self.nonces.next(now / 1_000_000),
            now / 1_000_000_000 + CANCEL_DEADLINE_SECS,
        )?;
        let mut out = String::with_capacity(640);
        let _ = write!(
            out,
            r#"{{"type":"cancelOrder","traderOrderId":{trader_order_id},"instrument":"{}","signature":"#,
            self.units.native_id
        );
        signature.write_json(&mut out);
        out.push('}');
        Ok(out)
    }

    fn allocate_trader_order_id(&self, now: Timestamp) -> Result<u64, String> {
        let id = self.next_trader_order_id.max(trader_order_id_floor(now));
        if id > MAX_TRADER_ORDER_ID {
            return Err("HelloTrade trader order IDs are exhausted".to_owned());
        }
        Ok(id)
    }

    fn remove(&mut self, trader_order_id: u64) {
        let order = self
            .orders
            .remove(&trader_order_id)
            .expect("removed orders are open");
        self.ledger.retire(&order.live);
        self.trader_order_ids.remove(order.live.id());
        self.closed.remember(
            trader_order_id,
            FinalReport {
                closed: order.live.closure(),
                side: order.live.side(),
                venue: order.live.venue().map(str::to_owned),
                identified: order.matches.values().sum(),
                matches: order.matches,
            },
        );
    }
}

fn match_steps(units: &OrderUnits, report: &ReportView<'_>) -> Result<(u64, u64), ExecutionError> {
    let id = report
        .match_id
        .ok_or_else(|| fatal(format!("HelloTrade fill without matchId: {}", report.raw)))?;
    let lots =
        units
            .reported_quantity(report.last_filled_quantity.ok_or_else(|| {
                fatal(format!("HelloTrade fill without quantity: {}", report.raw))
            })?)
            .map_err(fatal)?;
    if lots == 0 {
        return Err(fatal("HelloTrade zero quantity execution".into()));
    }
    Ok((id, lots))
}

fn duplicate(matches: &HashMap<u64, u64>, id: u64, lots: u64) -> Result<bool, ExecutionError> {
    match matches.get(&id) {
        Some(&old) if old != lots => Err(fatal("HelloTrade match changed quantity".into())),
        Some(_) => Ok(true),
        None => Ok(false),
    }
}

#[derive(serde::Deserialize)]
struct WsType<'a> {
    #[serde(rename = "type", default, borrow)]
    kind: Option<std::borrow::Cow<'a, str>>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct WsIncoming<'a> {
    #[serde(rename = "type", default, borrow)]
    kind: Option<std::borrow::Cow<'a, str>>,
    #[serde(default)]
    trader_order_id: Option<u64>,
    #[serde(default)]
    code: Option<i64>,
    /// Text on an `error`, but an object on some reports, such as
    /// `UpdateLeverage`, `FundingRates`, and `Liquidation`.
    #[serde(default, borrow)]
    message: Option<&'a RawValue>,
    #[serde(default)]
    number_of_orders: Option<u64>,
    #[serde(default, borrow)]
    message_type: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, borrow)]
    instrument: Option<std::borrow::Cow<'a, str>>,
    #[serde(default)]
    event_timestamp: Option<u64>,
    #[serde(default)]
    order_id: Option<u64>,
    #[serde(default, borrow)]
    cancel_reason: Option<std::borrow::Cow<'a, str>>,
    #[serde(default)]
    match_id: Option<u64>,
    #[serde(default, borrow)]
    side: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, borrow)]
    last_filled_price: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, borrow)]
    last_filled_quantity: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, borrow)]
    remaining_open_quantity: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, borrow)]
    maker_taker: Option<std::borrow::Cow<'a, str>>,
}

/// What a `TradeCancel` says of the trade, read apart from [`WsIncoming`] as
/// it is rare.
#[derive(serde::Deserialize)]
struct CancelledTrade<'a> {
    #[serde(default, borrow)]
    quantity: Option<std::borrow::Cow<'a, str>>,
}

struct ReportView<'a> {
    message_type: &'a str,
    instrument: Option<&'a str>,
    trader_order_id: Option<u64>,
    event_timestamp: Option<u64>,
    order_id: Option<u64>,
    cancel_reason: Option<&'a str>,
    match_id: Option<u64>,
    message: Option<&'a RawValue>,
    side: Option<&'a str>,
    last_filled_price: Option<&'a str>,
    last_filled_quantity: Option<&'a str>,
    remaining_open_quantity: Option<&'a str>,
    maker_taker: Option<&'a str>,
    raw: &'a dyn std::fmt::Display,
}

fn execution(
    fees: FeeBps,
    report: &ReportView<'_>,
    match_id: u64,
    steps: u64,
    at: Stamp,
) -> Result<Execution, ExecutionError> {
    let side = match report.side {
        Some("Buy") => Side::Buy,
        Some("Sell") => Side::Sell,
        _ => {
            return Err(fatal(format!(
                "HelloTrade fill without a side: {}",
                report.raw
            )));
        }
    };
    let price = decimal_opt(report.last_filled_price, "lastFilledPrice", report.raw)?;
    let quantity = decimal_opt(
        report.last_filled_quantity,
        "lastFilledQuantity",
        report.raw,
    )?;
    let liquidity = match report.maker_taker {
        Some("Maker") => FillLiquidity::Passive,
        Some("Taker") => FillLiquidity::Aggressive,
        _ => FillLiquidity::Unknown,
    };
    Ok(Execution {
        id: match_id.to_string(),
        steps,
        side,
        price,
        quantity,
        liquidity,
        fee_quote: fees.fee_quote(liquidity, price * quantity),
        at,
    })
}

/// `quantity` as a change in position.
fn signed(side: Side, quantity: u64) -> i128 {
    match side {
        Side::Buy => i128::from(quantity),
        Side::Sell => -i128::from(quantity),
    }
}

fn trader_order_id_floor(now: Timestamp) -> u64 {
    (now / 10_000_000).saturating_sub(TRADER_ORDER_ID_EPOCH_SECS * 100)
}

fn side_text(side: Side) -> &'static str {
    match side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    }
}

fn decimal(value: &Value, field: &str) -> Result<f64, ExecutionError> {
    decimal_opt(value[field].as_str(), field, value)
}

fn decimal_opt(
    text: Option<&str>,
    field: &str,
    raw: &dyn std::fmt::Display,
) -> Result<f64, ExecutionError> {
    text.and_then(|text| text.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .ok_or_else(|| fatal(format!("HelloTrade report has no valid {field}: {raw}")))
}

/// An `error`'s `message`, which is text; anything else is shown as JSON.
fn error_text(message: &RawValue) -> String {
    serde_json::from_str(message.get()).unwrap_or_else(|_| message.get().to_owned())
}

fn fatal(message: String) -> ExecutionError {
    ExecutionError::new(message)
}
