//! What Bitget says about the orders: answers to requests, the `order` and
//! `fill` pushes, and the same rows read back over REST.
//!
//! A taken request is answered `{"event":"trade","code":"0","id":...,"args":[...]}`
//! with a line an order, a refused one `{"event":"error","code":...,"id":...}`.
//!
//! Fills are counted once by `execId`, whichever connection or read brought
//! them. One without its `feeDetail` is never booked at a fee of zero: it waits,
//! holding its order open, until a push or a read carries it.

use super::{
    BACKOFF_MS, BitgetOrders, CancelState, Checked, ESCALATE_MS, InFlight, MAX_READ_FAILURES,
    NOT_FOUND_GRACE_MS, Now, PUSH_TIMEOUT_MS, SENT_TIMEOUT_MS, Tif, WS_CATEGORY, Watch,
    cancel_rejected,
};
use crate::recovery::live::Execution;
use crate::worker::Stamp;
use monte_core::Side;
use monte_execution::{ExecutionError, FillLiquidity, RejectReason};
use serde::{Deserialize, Deserializer, de::Visitor};
use serde_json::{Value, json, value::RawValue};
use std::{borrow::Cow, fmt};

/// A scalar's text, `"0"` and `0` alike: empty for `null` and a missing field.
#[derive(Default)]
struct Text<'a>(Cow<'a, str>);

impl Text<'_> {
    fn text(&self) -> &str {
        &self.0
    }

    fn ms(&self) -> Option<u64> {
        self.0.trim().parse().ok().filter(|&ms| ms > 0)
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for Text<'a> {
    fn deserialize<D: Deserializer<'de>>(scalar: D) -> Result<Self, D::Error> {
        scalar.deserialize_any(Text::default())
    }
}

macro_rules! owned {
    ($($visit:ident $kind:ty),*) => {$(
        fn $visit<E>(self, value: $kind) -> Result<Self, E> {
            Ok(Text(Cow::Owned(value.to_string())))
        }
    )*};
}

impl<'de: 'a, 'a> Visitor<'de> for Text<'a> {
    type Value = Self;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a string, number, boolean, or null")
    }

    fn visit_borrowed_str<E>(self, text: &'de str) -> Result<Self, E> {
        Ok(Text(Cow::Borrowed(text)))
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }

    owned!(visit_str &str, visit_bool bool, visit_u64 u64, visit_i64 i64, visit_f64 f64);
}

/// Structs of [`Text`] fields, and of others typed after them.
macro_rules! rows {
    ($($(#[$doc:meta])* $name:ident { $($field:ident)* } $({ $($typed:ident: $ty:ty),* })?)*) => {$(
        $(#[$doc])*
        #[derive(Default, Deserialize)]
        #[serde(default, rename_all = "camelCase", bound(deserialize = "'de: 'a"))]
        struct $name<'a> { $($field: Text<'a>,)* $($($typed: $ty,)*)? }
    )*};
}

rows! {
    WsFrame { event code msg id ts } {
        arg: Option<PushArg<'a>>, args: Vec<ReplyArg<'a>>, data: Option<&'a RawValue>
    }
    PushArg { topic }
    ReplyArg { client_oid order_id code msg c_time }
    /// Pushed on `order`, or returned by `order-info`.
    OrderRow {
        category symbol order_id client_oid order_status cum_exec_qty cancel_reason
        delegate_type created_time updated_time
    }
    /// Pushed on `fill`, or returned by `fills`.
    FillRow {
        category symbol exec_id order_id client_oid side exec_price exec_qty trade_scope
        trade_side exec_time created_time updated_time
    } { fee_detail: Option<Vec<FeeDetail<'a>>> }
    FeeDetail { fee_coin fee }
}

fn parse<'a, T: Deserialize<'a>>(text: &'a str) -> Checked<T> {
    serde_json::from_str(text)
        .map_err(|error| ExecutionError::new(format!("Bitget sent unreadable {text} ({error})")))
}

/// `row`'s string or number `key` as text, unless empty.
pub(crate) fn scalar(row: &Value, key: &str) -> Option<String> {
    match row.get(key)? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

impl FillRow<'_> {
    fn time_ms(&self) -> Option<u64> {
        let times = [&self.exec_time, &self.updated_time, &self.created_time];
        times.into_iter().find_map(Text::ms)
    }

    /// The fee in `quote`, negative for a rebate as Bitget signs it; `None`
    /// while Bitget has not reported it.
    fn fee(&self, quote: &str) -> Checked<Option<f64>> {
        let mut total = None;
        for row in self.fee_detail.iter().flatten() {
            let (coin, fee) = (row.fee_coin.text(), row.fee.text());
            if coin.is_empty() || fee.is_empty() {
                return Ok(None);
            }
            let fee = fee.parse().ok().filter(|fee: &f64| fee.is_finite());
            let Some(fee) = fee.filter(|_| coin.eq_ignore_ascii_case(quote)) else {
                bail!("Bitget fee {fee:?} in {coin} is not in {quote}");
            };
            total = Some(total.unwrap_or(0.0) + fee);
        }
        Ok(total)
    }
}

/// Where a row came from: a REST read is the check of a doubtful push.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Origin {
    Push,
    Rest,
}

/// How a Bitget error code is handled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodeKind {
    NotFound,
    /// The request may or may not have run: read the order back.
    Unknown,
    RateLimited,
    Refused,
}

pub(crate) fn code_kind(code: &str) -> CodeKind {
    match code {
        "25204" | "22001" | "43001" | "24056" => CodeKind::NotFound,
        // Also a duplicate `clientOid`: an order with it exists.
        "40010" | "40725" | "45001" | "25000" | "25001" | "40910" | "40015" | "25212" | "50060" => {
            CodeKind::Unknown
        }
        "429" | "25004" | "40500" | "30006" | "30007" => CodeKind::RateLimited,
        _ => CodeKind::Refused,
    }
}

/// The reject reason for a refusal's code and message.
fn classify((code, msg): (&str, &str)) -> RejectReason {
    let text = format!("Bitget {code}: {msg}");
    match (code_kind(code), code) {
        (CodeKind::NotFound, _) => RejectReason::OrderNotLive(text),
        (CodeKind::RateLimited, _) => RejectReason::RateLimited(text),
        (_, "25211") => RejectReason::NoFreeSlot(text),
        (_, "25207" | "25208" | "25610" | "25611") => RejectReason::InvalidSize(text),
        (_, "25244") => RejectReason::InvalidPrice(text),
        (_, "43027" | "45110") => RejectReason::BelowMinimumValue(text),
        (_, "40017" | "40034" | "25200" | "41101") => RejectReason::InvalidOrder(text),
        // Margin, price bands, position limits, account state, and the rest.
        _ => RejectReason::VenueError(text),
    }
}

/// An order read back over REST: its `order-info`, `None` when Bitget knows no
/// such order, and its `fills`; `Err` when that failed.
pub(crate) type OrderRead = Result<(Option<Value>, Vec<Value>), String>;

impl Watch {
    fn is_idle(&self) -> bool {
        self.due_ms.is_none() && !self.in_flight
    }

    fn look_up(&mut self, now: Now, doubtful: bool) {
        self.doubtful |= doubtful;
        self.due_ms = Some(now.mono_ms);
        self.since_ms.get_or_insert(now.mono_ms);
    }

    fn back_off(&mut self, now: Now) {
        let delay = BACKOFF_MS[self.attempt.min(BACKOFF_MS.len() - 1)];
        self.attempt += 1;
        self.due_ms = Some(now.mono_ms + delay);
    }
}

impl BitgetOrders {
    pub(crate) fn on_text(&mut self, text: &str, now: Now) -> Checked {
        self.now = now;
        let frame: WsFrame<'_> = parse(text)?;
        let data = frame.data.map_or("null", RawValue::get);
        let topic = frame.arg.as_ref().map_or("", |arg| arg.topic.text());
        match (frame.event.text(), topic) {
            ("trade" | "error", _) => self.on_answer(&frame)?,
            ("", "order") => {
                for row in parse::<Option<Vec<OrderRow<'_>>>>(data)?.unwrap_or_default() {
                    self.apply_order(&row, Origin::Push)?;
                }
            }
            ("", "fill") => {
                for row in parse::<Option<Vec<FillRow<'_>>>>(data)?.unwrap_or_default() {
                    self.on_fill(&row, Origin::Push)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn on_answer(&mut self, frame: &WsFrame<'_>) -> Checked {
        let error = frame.event.text() == "error";
        let (id, code, msg) = (frame.id.text(), frame.code.text(), frame.msg.text());
        if error && id.is_empty() {
            // An error of the connection itself: reconnect and reconcile.
            self.recover(format!("Bitget websocket error {code}: {msg}"));
        }
        let at = Stamp::from_ms(frame.ts.ms(), self.now.wall);
        let lines = &frame.args;
        let line = |cloid: &str| lines.iter().find(|line| line.client_oid.text() == cloid);
        let refused = |code| !matches!(code, "" | "0" | "00000");
        let refusal = (error || refused(code)).then_some((code, msg));
        match (self.in_flight.remove(id), refusal) {
            (None, _) => {}
            (Some(InFlight::Place(cloid)), refusal) => {
                let line = line(&cloid).or(lines.first());
                self.on_place_answer(&cloid, line, refusal, at)?;
            }
            (Some(InFlight::Cancel(cloid)), refusal) => {
                self.on_cancel_answer(&cloid, refusal, at);
            }
            // Refused as a whole: cancel each order on its own.
            (Some(InFlight::BatchCancel(cloids)), Some(_)) if lines.is_empty() => {
                for cloid in cloids {
                    self.requeue_cancel(&cloid, true);
                }
            }
            (Some(InFlight::BatchCancel(cloids)), _) => {
                for cloid in &cloids {
                    // One without a line stays `Sent` for the watchdog.
                    let Some(line) = line(cloid) else { continue };
                    let refusal = (line.code.text(), line.msg.text());
                    let refusal = refused(refusal.0).then_some(refusal);
                    self.on_cancel_answer(cloid, refusal, at);
                }
            }
        }
        Ok(())
    }

    fn on_place_answer(
        &mut self,
        cloid: &str,
        line: Option<&ReplyArg<'_>>,
        refusal: Option<(&str, &str)>,
        at: Stamp,
    ) -> Checked {
        let order = self.orders.get_mut(cloid);
        let Some(order) = order.filter(|order| !order.live.complete()) else {
            return Ok(());
        };
        if let Some(refusal) = refusal {
            let placed = order.live.accepted() || order.counted_steps() > 0 || order.live.ending();
            if placed || code_kind(refusal.0) == CodeKind::Unknown {
                order.placing = false;
                order.watch.look_up(self.now, true);
            } else {
                self.reject(cloid, classify(refusal), at)?;
            }
            return Ok(());
        }
        order.placing = false;
        order.acked_at_ms = Some(self.now.mono_ms);
        order
            .live
            .bind(line.map_or("", |line| line.order_id.text()))?;
        if order.tif == Tif::Gtc {
            let created = line.and_then(|line| line.c_time.ms());
            let at = created.map_or(at, |ms| Stamp::from_ms(Some(ms), self.now.wall));
            self.accept(cloid, at);
        } else {
            // A `post_only` or `ioc` acknowledgment precedes matching: the
            // push accepts or refuses the order.
            self.retry_deferred_cancel(cloid);
        }
        Ok(())
    }

    /// The order is on Bitget's books, or was.
    fn accept(&mut self, cloid: &str, at: Stamp) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let pending_answer = std::mem::take(&mut order.placing);
        if order.live.ioc() || order.live.executed() == order.live.quantity() {
            order.awaiting_end_ms.get_or_insert(self.now.mono_ms);
        }
        order.live.accept(cloid, at, &mut self.events);
        if pending_answer {
            self.forget_requests(cloid, true, false);
        }
        self.retry_deferred_cancel(cloid);
    }

    fn retry_deferred_cancel(&mut self, cloid: &str) {
        if let Some(order) = self.orders.get_mut(cloid)
            && order.cancel.state == CancelState::Deferred
        {
            order.cancel.early = false;
            self.requeue_cancel(cloid, false);
        }
    }

    /// A cancel taken, or refused with a code and message.
    fn on_cancel_answer(&mut self, cloid: &str, refusal: Option<(&str, &str)>, at: Stamp) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let id = order.live.id().clone();
        let cancel = &mut order.cancel;
        let early = std::mem::take(&mut cancel.early);
        cancel.state = CancelState::None;
        if order.live.complete() || order.live.ending() {
            // Its ending answers the manager.
            return;
        }
        let Some(refusal) = refusal else {
            cancel.state = CancelState::Acked(self.now.mono_ms);
            cancel.retries = 0;
            return;
        };
        match code_kind(refusal.0) {
            // It overtook its placement: send it again after that.
            CodeKind::NotFound if early && order.placing => cancel.state = CancelState::Deferred,
            CodeKind::NotFound if early && !cancel.early_retried => {
                cancel.early_retried = true;
                self.requeue_cancel(cloid, false);
            }
            CodeKind::NotFound if order.live.accepted() => {
                if order.om_pending_fill_ms.is_none() {
                    order.om_pending_fill_ms = Some(self.now.mono_ms);
                    let event = cancel_rejected(at, &id, RejectReason::OrderAlreadyFilled);
                    self.events.push(event);
                }
                order.watch.look_up(self.now, true);
            }
            // Not accepted yet, or an unknown outcome: the order's state
            // decides. `CancelRejected` would return the manager's
            // `PendingSubmitAndCancel` to `PendingSubmit`, so it is not sent.
            CodeKind::NotFound | CodeKind::Unknown => {
                order.watch.look_up(self.now, true);
            }
            // In `PendingFill` the manager cannot cancel again: retry it here.
            _ if order.om_pending_fill_ms.is_some() => {
                let delay = BACKOFF_MS[cancel.retries.min(BACKOFF_MS.len() - 1)];
                cancel.retry_due_ms = Some(self.now.mono_ms + delay);
                cancel.retries += 1;
            }
            _ => {
                order.live.cancel_refused();
                self.events
                    .push(cancel_rejected(at, &id, classify(refusal)));
            }
        }
    }

    /// One account trades one contract: a row of any other is fatal.
    fn check_market(&self, category: &Text<'_>, symbol: &Text<'_>) -> Checked {
        let (category, symbol, own) = (category.text(), symbol.text(), &self.units.symbol);
        if !category.eq_ignore_ascii_case(WS_CATEGORY) || symbol != own {
            bail!("Bitget reported an order or fill on another market, {category} {symbol}");
        }
        Ok(())
    }

    /// Apply one order state row; `true` if Bitget has the order on its book.
    fn apply_order(&mut self, row: &OrderRow<'_>, origin: Origin) -> Checked<bool> {
        self.check_market(&row.category, &row.symbol)?;
        let (cloid, text) = (row.client_oid.text(), row.order_status.text());
        let kind = row.delegate_type.text();
        if !kind.is_empty() && !kind.eq_ignore_ascii_case("normal") {
            bail!("Bitget reported a {kind} order on the account (liquidation or ADL)");
        }
        let Some(order) = self.orders.get_mut(cloid) else {
            bail!("Bitget reported a {text:?} order this strategy did not place: {cloid:?}");
        };
        let active = matches!(text, "new" | "live" | "partially_filled");
        if !active && !matches!(text, "filled" | "cancelled" | "canceled") {
            self.recover(format!("Bitget order {cloid} has unknown status {text:?}"));
            return Ok(false);
        }
        let updated = row.updated_time.ms();
        order.live.bind(row.order_id.text())?;
        let filled = match self.units.parse_steps(row.cum_exec_qty.text()) {
            Ok(filled) => filled,
            Err(error) => bail!("Bitget order {cloid} cumExecQty: {error}"),
        };
        let at = Stamp::from_ms(updated, self.now.wall);
        if order.live.complete() || order.live.ending() {
            let late = order.live.closure().classify(active, filled, at)?;
            if late != crate::recovery::live::Late::Verify {
                return Ok(false);
            }
            if origin == Origin::Rest {
                let id = order.live.id();
                bail!("Bitget order {id} ({cloid}) is {text:?} after it ended");
            }
            order.watch.look_up(self.now, true);
            if !self.active.iter().any(|active| active == cloid) {
                self.active.push(cloid.to_owned());
            }
            return Ok(false);
        }
        let created = Stamp::from_ms(row.created_time.ms().or(updated), self.now.wall);
        if filled > order.live.reported() {
            order.reported_ms = self.now.mono_ms;
        }
        if active {
            order
                .live
                .report(cloid, filled, None, None, &mut self.events)?;
            let recancel = origin == Origin::Rest
                && std::mem::take(&mut order.watch.doubtful)
                && !order.cancelling();
            self.accept(cloid, created);
            if recancel {
                self.requeue_cancel(cloid, false);
            }
            return Ok(true);
        }
        let reason = row.cancel_reason.text().to_ascii_lowercase();
        let unseen = filled == 0 && !order.live.accepted() && order.tif == Tif::PostOnly;
        if unseen && reason.contains("post_only") {
            let reason = format!("Bitget cancelled post-only order: {reason}");
            let reason = RejectReason::PostOnlyWouldCross(reason);
            self.reject(cloid, reason, at)?;
            return Ok(false);
        }
        order
            .live
            .report(cloid, filled, Some(at), Some(created), &mut self.events)?;
        if order.live.complete() {
            self.end_order(cloid);
        } else {
            self.accept(cloid, created);
        }
        Ok(false)
    }

    /// Count one fill, once.
    fn on_fill(&mut self, row: &FillRow<'_>, origin: Origin) -> Checked {
        self.check_market(&row.category, &row.symbol)?;
        let (exec_id, cloid) = (row.exec_id.text(), row.client_oid.text());
        let trade_side = row.trade_side.text().to_ascii_lowercase();
        let forced = ["liquid", "burst", "adl", "delivery", "force"];
        if forced.iter().any(|marker| trade_side.contains(marker)) {
            bail!("Bitget reported a {trade_side} fill on the account (liquidation or ADL)");
        }
        if exec_id.is_empty() {
            bail!("Bitget reported a fill of {cloid:?} with no execId");
        }
        if self.seen_exec_ids.contains(exec_id) {
            return Ok(());
        }
        let Some(order) = self.orders.get_mut(cloid) else {
            bail!("Bitget fill {exec_id} is of an order this strategy did not place: {cloid:?}");
        };
        let id = order.live.id().clone();
        if order.live.complete() {
            bail!("Bitget fill {exec_id} of order {id} ({cloid}) came after it ended");
        }
        let quantity = row.exec_qty.text();
        let steps = match self.units.parse_steps(quantity) {
            Ok(steps) if steps > 0 => steps,
            _ => bail!("Bitget fill {exec_id} has an invalid execQty {quantity:?}"),
        };
        let at = Stamp::from_ms(row.time_ms(), self.now.wall);
        order.live.bind(row.order_id.text())?;
        if let Some((_, previous, _)) = order.unpriced.iter().find(|fill| fill.0 == exec_id)
            && *previous != steps
        {
            bail!("Bitget fill {exec_id} changed quantity");
        }
        let Some(fee) = row.fee(&self.units.quote)? else {
            if origin == Origin::Rest {
                bail!("Bitget fill {exec_id} came over REST without its feeDetail");
            }
            if !order.unpriced.iter().any(|fill| fill.0 == exec_id) {
                let counted = order
                    .counted_steps()
                    .checked_add(steps)
                    .ok_or_else(|| ExecutionError::new("Bitget fill overflow"))?;
                order
                    .live
                    .report(cloid, counted, None, None, &mut self.events)?;
                order
                    .unpriced
                    .push((exec_id.to_owned(), steps, self.now.mono_ms));
                order.watch.look_up(self.now, false);
                self.accept(cloid, at);
            }
            return Ok(());
        };
        let price = row.exec_price.text().parse().unwrap_or(f64::NAN);
        if !price.is_finite() || price <= 0.0 {
            bail!("Bitget fill {exec_id} has an invalid execPrice {price}");
        }
        let signed = match (row.side.text(), order.live.side()) {
            ("buy", Side::Buy) => i128::from(steps),
            ("sell", Side::Sell) => -i128::from(steps),
            (side, own) => bail!("Bitget fill {exec_id} has side {side:?}; order {id} is {own:?}"),
        };
        let other = order
            .unpriced
            .iter()
            .filter(|f| f.0 != exec_id)
            .map(|f| f.1)
            .sum::<u64>();
        if other > 0 {
            let counted = order
                .live
                .executed()
                .saturating_add(steps)
                .saturating_add(other);
            order
                .live
                .report(cloid, counted, None, None, &mut self.events)?;
        }
        order.live.execute(
            cloid,
            Execution {
                id: exec_id.to_owned(),
                steps,
                side: order.live.side(),
                price,
                quantity: self.units.steps_to_base(i128::from(steps)),
                fee_quote: fee,
                at,
                liquidity: match &*row.trade_scope.text().to_ascii_lowercase() {
                    "maker" => FillLiquidity::Passive,
                    "taker" => FillLiquidity::Aggressive,
                    _ => FillLiquidity::Unknown,
                },
            },
            &mut self.events,
        )?;
        order.unpriced.retain(|fill| fill.0 != exec_id);
        order.exec_ids.push(exec_id.to_owned());
        self.seen_exec_ids.insert(exec_id.to_owned());
        self.position_steps += signed;
        if order.live.complete() {
            self.end_order(cloid);
        } else {
            self.accept(cloid, at);
        }
        Ok(())
    }

    /// The watchdog, once a second: look up what has gone unanswered, retry
    /// cancels, and send to recovery what stays unresolved, counted from the
    /// first read wanted until no placement, cancel, or ending is pending.
    pub(crate) fn tick(&mut self, now: Now) {
        self.now = now;
        let t = now.mono_ms;
        let past = |since: Option<u64>, limit| since.is_some_and(|since| since + limit <= t);
        let orders = &self.orders;
        self.active.retain(|cloid| {
            let order = orders.get(cloid);
            order.is_some_and(|order| !order.live.complete() || !order.watch.is_idle())
        });
        // Taken while scanned: nothing below adds to it.
        let active = std::mem::take(&mut self.active);
        for cloid in &active {
            let order = self.orders.get_mut(cloid);
            let Some(order) = order.filter(|order| !order.live.complete()) else {
                continue;
            };
            let placement_lost = order.placing && past(order.sent_at_ms, SENT_TIMEOUT_MS);
            let (cancel_lost, cancel_silent) = match order.cancel.state {
                CancelState::Sent(at_ms) => (past(Some(at_ms), SENT_TIMEOUT_MS), false),
                CancelState::Acked(at_ms) => (false, past(Some(at_ms), PUSH_TIMEOUT_MS)),
                _ => (false, false),
            };
            let recancel = past(order.cancel.retry_due_ms, 0);
            let unpriced_ms = order.unpriced.first().map(|fill| fill.2);
            let unpushed = (!order.live.accepted() && past(order.acked_at_ms, PUSH_TIMEOUT_MS))
                || (!order.live.ending() && past(order.awaiting_end_ms, PUSH_TIMEOUT_MS));
            let doubtful = placement_lost || cancel_lost || cancel_silent || unpushed;
            let missing = order.live.reported() > order.counted_steps();
            let wanted = doubtful
                || unpriced_ms.is_some()
                || (missing && past(Some(order.reported_ms), PUSH_TIMEOUT_MS));
            let unresolved = order.placing
                || (!order.live.accepted() && order.acked_at_ms.is_some())
                || order.live.cancel_pending()
                || order.live.ending();
            let watch = &mut order.watch;
            if wanted {
                watch.since_ms.get_or_insert(t);
                watch.doubtful |= doubtful;
                if !watch.in_flight {
                    watch.due_ms.get_or_insert(t);
                }
            } else if watch.is_idle() && !unresolved {
                *watch = Watch::default();
            }
            let clocks = [watch.since_ms, order.om_pending_fill_ms, unpriced_ms];
            let stuck = clocks.into_iter().any(|since| past(since, ESCALATE_MS));
            if cancel_lost || cancel_silent {
                // Only an outstanding request blocks a retry on REST confirmation.
                order.cancel.state = CancelState::None;
            }
            if placement_lost || cancel_lost {
                self.forget_requests(cloid, placement_lost, cancel_lost);
            }
            if recancel {
                self.requeue_cancel(cloid, true);
            }
            if stuck {
                self.recover(format!("Bitget order {cloid} stays unresolved"));
            }
        }
        self.active = active;
        self.prune();
    }

    /// The `clientOid` of up to `max` orders due to be read back, marked so.
    pub(crate) fn take_due_reads(&mut self, now: Now, max: usize) -> Vec<String> {
        let mut due = Vec::new();
        for cloid in &self.active {
            if let Some(order) = self.orders.get_mut(cloid)
                && order.watch.due_ms.is_some_and(|at| at <= now.mono_ms)
                && !order.watch.in_flight
                && due.len() < max
            {
                order.watch.due_ms = None;
                order.watch.in_flight = true;
                due.push(cloid.clone());
            }
        }
        due
    }

    /// Apply what REST read of `cloid`, for the watchdog or in `recovery`, once
    /// every resting order was cancelled; `true` if Bitget still has it open.
    pub(crate) fn on_read(
        &mut self,
        cloid: &str,
        read: &OrderRead,
        recovery: bool,
        now: Now,
    ) -> Checked<bool> {
        self.now = now;
        let Some(order) = self.orders.get_mut(cloid) else {
            return Ok(false);
        };
        let believed = now.mono_ms >= order.sent_at_ms.unwrap_or(0) + NOT_FOUND_GRACE_MS;
        let was_placed = order.live.accepted() || order.counted_steps() > 0;
        let watch = &mut order.watch;
        watch.in_flight = false;
        let failures = std::mem::take(&mut watch.failures) + 1;
        match read {
            Ok((Some(info), fills)) => {
                let open = self.apply_info(cloid, info)?;
                self.apply_fills(cloid, fills)?;
                return Ok(open);
            }
            Ok(_) if order.live.complete() => *watch = Watch::default(),
            Ok(_) if !believed => watch.back_off(now),
            Ok(_) if !recovery => self.recover(format!("Bitget has no order {cloid}")),
            Ok(_) if was_placed => bail!("Bitget's acknowledged order {cloid} vanished"),
            // A missing row cannot settle a placement with an unknown outcome.
            Ok(_) => {}
            // Read again next round.
            Err(_) if recovery => {}
            Err(error) if failures >= MAX_READ_FAILURES => {
                self.recover(format!("Bitget reads of {cloid} keep failing: {error}"));
            }
            Err(_) => {
                watch.failures = failures;
                watch.since_ms.get_or_insert(now.mono_ms);
                watch.back_off(now);
            }
        }
        Ok(false)
    }

    /// Apply an `order-info` answer; `true` if the order is still on the book.
    fn apply_info(&mut self, cloid: &str, row: &Value) -> Checked<bool> {
        let text = row.to_string();
        let row: OrderRow<'_> = parse(&text)?;
        if row.client_oid.text() != cloid {
            bail!("Bitget order-info for {cloid} answered another order: {text}");
        }
        self.apply_order(&row, Origin::Rest)
    }

    /// Count the fills read for `cloid`, oldest first, and read again later
    /// if they are still short of its ending.
    fn apply_fills(&mut self, cloid: &str, rows: &[Value]) -> Checked {
        let text = json!(rows).to_string();
        let mut rows: Vec<FillRow<'_>> = parse(&text)?;
        rows.sort_by_key(|row| row.time_ms().unwrap_or(0));
        for row in &rows {
            self.on_fill(row, Origin::Rest)?;
        }
        if let Some(order) = self.orders.get_mut(cloid) {
            let short = order.live.ending() && order.counted_steps() < order.live.reported();
            if short || !order.unpriced.is_empty() {
                order.watch.back_off(self.now);
            }
        }
        Ok(())
    }
}
