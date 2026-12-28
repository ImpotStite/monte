//! The order state behind Bitget order entry, driven into a real
//! `monte_execution::OrderManager`: every event must be a valid transition.

use super::MarketDefinition;
use super::orders::{BitgetOrders, MAX_IN_FLIGHT, Now, OrderRead};
use super::units::OrderUnits;
use monte_actors::OrderIntent;
use monte_core::{ActorId, InstrumentId, InternalOrderId, Side};
use monte_execution::{OrderEvent, OrderManager, OrderRequest, RejectReason};
use proptest::prelude::*;
use serde_json::{Value, json};

pub(super) const INSTRUMENT: &str = "BITGET.ETHUSDTP";
pub(super) const SYMBOL: &str = "ETHUSDT";
/// Bitget's time of the first push, in milliseconds.
pub(super) const T: u64 = 1_797_000_000_100;

pub(super) fn definition() -> MarketDefinition {
    let definition = json!({
        "schema_version": super::DEFINITION_SCHEMA_VERSION, "instrument": INSTRUMENT,
        "category": "perp", "symbol": SYMBOL, "base": "ETH", "quote": "USDT",
        "tick_size": "0.01", "qty_step": "0.01", "min_size": "0.01", "min_notional": "5"
    });
    serde_json::from_value(definition).unwrap()
}

/// An event in brief: what it is, and what matters of it.
pub(super) fn brief(event: &OrderEvent) -> String {
    let why = |reason: &RejectReason| format!("{reason:?}").split('(').next().unwrap().to_owned();
    match event {
        OrderEvent::Accepted { .. } => "accepted".to_owned(),
        OrderEvent::Rejected { reason, .. } => format!("rejected {}", why(reason)),
        OrderEvent::CancelAccepted { .. } => "cancelled".to_owned(),
        OrderEvent::CancelRejected { reason, .. } => format!("uncancelled {}", why(reason)),
        OrderEvent::Expired { .. } => "expired".to_owned(),
        OrderEvent::FillReversed { .. } => "fill reversed".to_owned(),
        OrderEvent::GroupFill { .. } => "group fill".to_owned(),
        OrderEvent::Filled {
            side,
            price,
            quantity,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            let left = if *left_book { "whole" } else { "part" };
            format!("{side:?} {quantity} at {price} fee {fee_quote} {liquidity:?} {left}")
        }
    }
}

fn merge(mut row: Value, changes: &Value) -> Value {
    for (key, value) in changes.as_object().unwrap() {
        row[key] = value.clone();
    }
    row
}

/// Bitget's answer to `request`: taken with code `0`, a line for each order it
/// names, or refused.
pub(super) fn answer(request: &Value, code: &str) -> Value {
    if code != "0" {
        return json!({"event": "error", "code": code, "msg": "refused", "id": request["id"]});
    }
    let line = |arg: &Value| {
        let cloid = arg["clientOid"].as_str().unwrap();
        json!({"clientOid": cloid, "orderId": format!("oid-{cloid}"), "code": "0",
               "cTime": (T - 1).to_string()})
    };
    let args = request["args"].as_array().unwrap().iter().map(line);
    json!({"event": "trade", "code": "0", "msg": "Success", "id": request["id"],
           "ts": T.to_string(), "args": args.collect::<Vec<_>>()})
}

pub(super) fn push(topic: &str, row: Value) -> Value {
    json!({"action": "snapshot", "arg": {"instType": "UTA", "topic": topic}, "data": [row], "ts": T})
}

/// An order's state `at` ms after [`T`], as pushed and as `order-info` has it.
pub(super) fn order(cloid: &str, status: &str, filled: &str, at: u64) -> Value {
    json!({
        "category": "usdt-futures", "symbol": SYMBOL, "orderId": format!("oid-{cloid}"),
        "clientOid": cloid, "orderStatus": status, "qty": "0.02", "cumExecQty": filled,
        "cancelReason": if status == "cancelled" { "normal_cancel" } else { "" },
        "delegateType": "normal", "feeDetail": [],
        "createdTime": T.to_string(), "updatedTime": (T + at).to_string()
    })
}

/// A maker's buy charged `fee` in USDT, or `none` reported yet.
pub(super) fn fill(cloid: &str, exec_id: &str, qty: &str, fee: &str) -> Value {
    let charged = json!([{"feeCoin": "USDT", "fee": fee}]);
    json!({
        "category": "usdt-futures", "symbol": SYMBOL, "orderId": format!("oid-{cloid}"),
        "clientOid": cloid, "execId": exec_id, "side": "buy", "execPrice": "1000",
        "execQty": qty, "tradeScope": "maker", "tradeSide": "open",
        "feeDetail": if fee == "none" { json!([]) } else { charged },
        "execTime": (T + 100).to_string(), "updatedTime": (T + 100).to_string()
    })
}

/// The order state and a real order manager.
struct Harness {
    orders: BitgetOrders,
    manager: OrderManager,
    mono_ms: u64,
    /// Every event so far, by order.
    events: Vec<(InternalOrderId, String)>,
    /// The last order submitted, and its `clientOid`.
    id: InternalOrderId,
    cloid: String,
    /// Frames written and not answered yet.
    sent: Vec<Value>,
    /// The fills REST lists of the last order.
    booked: Vec<Value>,
}

impl Harness {
    fn new() -> Self {
        let units = OrderUnits::from_definition(&definition()).unwrap();
        Self {
            orders: BitgetOrders::new(InstrumentId::from(INSTRUMENT), units, 0xabc),
            manager: OrderManager::new("Strategy:test"),
            mono_ms: 1_000,
            events: Vec::new(),
            id: InternalOrderId::from(""),
            cloid: String::new(),
            sent: Vec::new(),
            booked: Vec::new(),
        }
    }

    fn now(&self) -> Now {
        let mono_ms = self.mono_ms;
        let wall = 1_797_000_000_000_000_000 + mono_ms * 1_000_000;
        Now { wall, mono_ms }
    }

    /// Hand the order manager what the last input led to.
    fn settle<T, E: ToString>(&mut self, result: Result<T, E>) -> Result<T, String> {
        for event in self.orders.take_events() {
            let event = event.event;
            let entry = (event.internal_order_id().clone(), brief(&event));
            if let Err(error) = self.manager.apply_order_event(event) {
                panic!("order manager refused {entry:?}: {error:?}");
            }
            self.events.push(entry);
        }
        result.map_err(|error| error.to_string())
    }

    fn request(&mut self, intent: OrderIntent) {
        let now = self.now();
        let requests = self.manager.apply_intents([intent], now.wall);
        for request in requests.unwrap_or_default() {
            match request {
                OrderRequest::Submit(request) => {
                    self.booked.clear();
                    self.id = request.internal_order_id.clone();
                    self.orders.submit(request, now);
                    self.cloid = self.orders.by_internal[&self.id].clone();
                }
                request => self.orders.cancel(request.internal_order_id(), now),
            }
        }
    }

    fn submit(&mut self, tif: &str, side: Side) {
        let (actor_id, quantity) = (ActorId::from("Quoter:q"), 0.02);
        let instrument = InstrumentId::from(INSTRUMENT);
        self.request(match tif {
            "ioc" => OrderIntent::SubmitIoc {
                actor_id,
                instrument,
                side,
                limit_price: 1000.0,
                quantity,
            },
            _ => OrderIntent::SubmitLimit {
                actor_id,
                instrument,
                side,
                price: 1000.0,
                quantity,
                post_only: tif == "post_only",
            },
        });
    }

    fn cancel(&mut self, id: &InternalOrderId) {
        self.request(OrderIntent::CancelOrder {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            internal_order_id: id.clone(),
        });
    }

    fn flush(&mut self) -> Vec<Value> {
        let now = self.now();
        let next = || {
            let frame = match self.orders.ready_cancels() {
                0 => self.orders.build_submit(true, now)?,
                n @ 2.. => self.orders.build_cancel(n, now)?,
                _ => self.orders.build_cancel(1, now)?,
            };
            Some(serde_json::from_str(&frame.text).unwrap())
        };
        std::iter::from_fn(next).collect()
    }

    /// Answer the newest frame not answered yet, writing one if there is none.
    fn answer(&mut self, code: &str) -> Result<(), String> {
        if self.sent.is_empty() {
            self.sent = self.flush();
        }
        let request = self.sent.pop().expect("a request to answer");
        self.recv(&answer(&request, code))
    }

    fn tick(&mut self, ms: u64) {
        self.mono_ms += ms;
        self.orders.tick(self.now());
    }

    fn recv(&mut self, frame: &Value) -> Result<(), String> {
        let result = self.orders.on_text(&frame.to_string(), self.now());
        self.settle(result)
    }

    /// REST reads the last order back, for the watchdog or in recovery.
    fn read(&mut self, info: Option<Value>, recovery: bool) -> Result<(), String> {
        let live = info
            .as_ref()
            .is_some_and(|row| row["orderStatus"] == "live");
        let read: OrderRead = Ok((info, self.booked.clone()));
        let now = self.now();
        let open = self.orders.on_read(&self.cloid, &read, recovery, now);
        assert!(self.settle(open)? == live || !recovery);
        Ok(())
    }

    /// Run a scenario on the last order, a step a line or between `;`. A step
    /// must lead to just the events after its `=` (`*` takes any), or the error
    /// after its `!`; a JSON object on it changes the row Bitget sends.
    fn run(&mut self, script: &str) -> &mut Self {
        let steps = script.split(['\n', ';']).map(str::trim);
        for line in steps.filter(|line| !line.is_empty()) {
            let recovers = self.orders.needs_recovery.take().is_some();
            assert_eq!(recovers, line == "recovers", "{line}");
            let (step, want) = line.split_once(" = ").unwrap_or((line, ""));
            let (step, error) = step.split_once(" ! ").unwrap_or((step, ""));
            let (step, changes) = step.split_at(step.find('{').unwrap_or(step.len()));
            let changes: Value = serde_json::from_str(changes).unwrap_or(json!({}));
            let words: Vec<_> = step.split_whitespace().collect();
            let (verb, args) = words.split_first().unwrap();
            let row = match args {
                [id, qty, fee] if ["fill", "books"].contains(verb) => {
                    Some(fill(&self.cloid, id, qty, fee))
                }
                [status, filled, at] => {
                    let at = at.parse().unwrap();
                    Some(order(&self.cloid, status, filled, at))
                }
                _ => None,
            };
            let row = row.map(|row| merge(row, &changes));
            let mut result = Ok(());
            let before = self.events.len();
            match (*verb, args) {
                ("gtc" | "post_only" | "ioc", _) => self.submit(verb, Side::Buy),
                ("cancel", _) => self.cancel(&self.id.clone()),
                ("send", _) => {
                    let frames = self.flush();
                    assert_eq!(frames.len(), 1, "{line}");
                    self.sent.extend(frames);
                }
                ("idle", _) => assert_eq!(self.flush(), [Value::Null; 0], "{line}"),
                ("ack", _) => result = self.answer("0"),
                ("refuse", [code]) => result = self.answer(code),
                ("order" | "fill", _) => result = self.recv(&push(verb, row.unwrap())),
                ("books", _) => self.booked.extend(row),
                ("read", _) => result = self.read(row, false),
                ("recovery", _) => result = self.read(row, true),
                ("shutdown", [count]) => {
                    let frames = self.orders.cancel_all_frames(self.now());
                    assert_eq!(frames.len().to_string(), *count, "{line}");
                }
                ("lost", _) => self.orders.clear_on_disconnect(self.now()).unwrap(),
                ("recovers", _) => {}
                ("tick", [ms]) => self.tick(ms.parse().unwrap()),
                ("due", _) => assert_eq!(
                    self.orders.take_due_reads(self.now(), 4),
                    [&self.cloid[..]],
                    "{line}"
                ),
                ("quiet", _) => {
                    assert_eq!(self.orders.take_due_reads(self.now(), 4), [""; 0], "{line}")
                }
                ("is", [want]) => {
                    let order = self.manager.live_order(&self.id).unwrap();
                    assert_eq!(format!("{:?}", order.status), *want, "{line}");
                }
                ("position", [want]) => {
                    assert_eq!(self.orders.position_steps.to_string(), *want, "{line}");
                }
                ("ended", _) => assert!(!self.orders.has_open_orders(), "{line}"),
                _ => panic!("no such step: {line}"),
            }
            match self.settle(result) {
                Ok(()) => assert_eq!(error, "", "{line}"),
                Err(got) => assert!(!error.is_empty() && got.contains(error), "{line}: {got}"),
            }
            let events = self.events[before..].iter().map(|event| event.1.as_str());
            let events = events.collect::<Vec<_>>().join(", ");
            assert!(want == "*" || events == want, "{line}: {events}");
        }
        self
    }
}

macro_rules! scenarios {
    ($($(#[$doc:meta])* $name:ident: $script:expr;)*) => {
        $($(#[$doc])* #[test] fn $name() { Harness::new().run($script); })*
    };
}

scenarios! {
    quantity_and_order_count_limits_have_specific_rejections: "
        gtc; refuse 25208 = rejected InvalidSize
        gtc; refuse 25211 = rejected NoFreeSlot";

    missing_terminal_push_is_read_after_acceptance: "
        ioc; send; fill e1 0.01 0.01 = *
        tick 2000; due; read cancelled 0.01 3 = expired; ack
        gtc; ack = accepted; tick 8000; quiet
        fill e2 0.02 0.01 = *
        tick 1000; quiet; tick 1000; due; read filled 0.02 4; ended";

    /// A maker rebate is negative in `feeDetail` and stays negative.
    a_gtc_order_fills_at_a_rebate_and_cancels: "
        gtc; send; ack = accepted
        fill e1 0.01 -0.002 = Buy 0.01 at 1000 fee -0.002 Passive part
        cancel; ack; order cancelled 0.01 9 = cancelled
        ended; position 1";

    /// Mainnet acknowledges a `post_only` order that would cross and then
    /// reports it `cancelled`; a second connection may push that first.
    a_post_only_cross_is_rejected_once_before_or_after_its_ack: r#"
        post_only; ack
        order cancelled 0 0 {"cancelReason": "post_only_fill_cancel"} = rejected PostOnlyWouldCross
        post_only; send
        order cancelled 0 0 {"cancelReason": "post_only_fill_cancel"} = rejected PostOnlyWouldCross
        ack; is Rejected; ended"#;

    an_ioc_expires_unfilled_or_once_its_fill_arrives: "
        ioc; ack; order cancelled 0 0 = accepted, expired
        ioc; ack; order cancelled 0.01 0 = accepted
        fill e1 0.01 0.006 = Buy 0.01 at 1000 fee 0.006 Passive part, expired";

    /// A taker order as mainnet reports it: the `filled` snapshot first, and a
    /// `feeDetail.fee` that is positive for a fee paid, pushed or read.
    a_taker_fill_books_its_fee_as_paid: r#"
        ioc; ack; order filled 0.02 0 = accepted
        fill x1 0.02 0.003392707 {"tradeScope": "taker"} = Buy 0.02 at 1000 fee 0.003392707 Aggressive whole
        ioc; ack; order filled 0.02 0 = accepted
        books x2 0.02 0.0034 {"tradeScope": "taker", "category": "USDT-FUTURES"}
        read filled 0.02 0 = Buy 0.02 at 1000 fee 0.0034 Aggressive whole
        is Filled; ended; position 4"#;

    /// A cancel that overtook its placement is held until that is answered, and
    /// sent again; refused once more, the order's state decides.
    an_early_cancel_is_sent_again_after_its_placement: "
        gtc; send; cancel; send; refuse 25204; idle; ack = accepted
        ack; order cancelled 0 1 = cancelled
        post_only; send; cancel; send; refuse 25204; idle; ack; refuse 25204; due
        read live 0 1 = accepted
        refuse 40017 = uncancelled InvalidOrder
        cancel; ack; order cancelled 0 2 = cancelled";

    a_cancel_behind_an_unwritten_or_refused_placement_goes_with_it: "
        gtc; cancel = cancelled
        idle; gtc; send; cancel; refuse 43027 = rejected BelowMinimumValue
        idle; ended";

    /// Also where a cancel waits to be retried.
    a_shutdown_cancels_every_open_order: "
        gtc; ack = accepted; shutdown 1; shutdown 0
        gtc; ack = accepted; cancel; refuse 25204 = uncancelled OrderAlreadyFilled
        due; read live 0 1; refuse 429; idle; shutdown 1; shutdown 0";

    /// An accepted order's cancel is refused as gone, but `order-info` has it
    /// resting, partly filled: the missing fill is read, the cancel goes again,
    /// and its rate limit is retried here, the manager waiting in `PendingFill`.
    a_cancel_refused_as_gone_is_sent_again_while_the_order_rests: "
        gtc; ack = accepted
        cancel; refuse 25204 = uncancelled OrderAlreadyFilled
        is PendingFill; due; books e1 0.01 0.004
        read partially_filled 0.01 1 = Buy 0.01 at 1000 fee 0.004 Passive part
        refuse 429; idle; tick 300; ack; order cancelled 0.01 2 = cancelled";

    /// An acknowledged post-only order without a push is looked up after 2 s;
    /// \"does not exist\" is not believed within 5 s of sending it.
    an_unknown_order_is_not_believed_before_the_grace: "
        post_only; ack; tick 1500; quiet; tick 600; due; read none
        tick 1000; due; read none; tick 2500; due; read none; recovers
        is PendingSubmit";

    /// A fill pushed without its fee is never booked at zero: it holds its
    /// order open until a REST read carries the fee, and then counts once.
    a_fill_without_its_fee_waits_for_rest_to_carry_it: "
        gtc; ack = accepted
        fill e1 0.02 none; order filled 0.02 50; fill e1 0.02 none; due
        read filled 0.02 50; tick 300; due; books e1 0.02 0.0123
        read filled 0.02 50 = Buy 0.02 at 1000 fee 0.0123 Passive whole
        fill e1 0.02 0.0123; ended; position 2
        gtc; ack = accepted
        fill e2 0.01 none; books e2 0.01 none; read live 0 1 ! without its feeDetail";

    a_placement_lookup_does_not_duplicate_a_newer_cancel: "
        gtc; send; refuse 40010; cancel; send; due; read live 0 1 = accepted; idle
        tick 5000; due; read live 0 1; send; ack; order cancelled 0 2 = cancelled";

    a_placement_lookup_waits_for_an_acknowledged_cancels_push: "
        gtc; send; refuse 40010; cancel; send; ack; due; read live 0 1 = accepted; idle
        tick 2000; due; read live 0 1; send; ack; order cancelled 0 2 = cancelled";

    /// Nor does that read repeat a cancel whose answer is still awaited.
    a_fee_read_back_repeats_no_cancel: "
        gtc; ack = accepted; cancel; send; fill e1 0.01 none; due; books e1 0.01 0.01
        read live 0.01 1 = Buy 0.01 at 1000 fee 0.01 Passive part; idle";

    /// A fill Bitget reported but did not push is read back 2 s later.
    a_fill_never_pushed_is_read_back: "
        gtc; ack = accepted
        order partially_filled 0.01 1; quiet; tick 1900; quiet; tick 100; due
        books e1 0.01 0.01
        read partially_filled 0.01 1 = Buy 0.01 at 1000 fee 0.01 Passive part
        tick 2000; quiet; position 1";

    /// Copies from another connection change nothing, nor do states older than
    /// the ending; a newer active one is checked over REST, which may have the
    /// order ended too, or, gone as expected, not at all.
    an_ended_order_takes_duplicates_and_checks_newer_states: "
        gtc; ack = accepted
        fill e1 0.02 0.01 = Buy 0.02 at 1000 fee 0.01 Passive whole
        order filled 0.02 50; order new 0 0; fill e1 0.02 0.01; order filled 0.02 50
        tick 1000; quiet; order live 0 60; order live 0 61; due; read filled 0.02 50
        order live 0 60; due; read none; tick 1000; quiet; position 2
        fill e2 0.01 0.01 ! after it ended
        order live 0 60; due; read live 0 60 ! after it ended";

    an_ending_order_ignores_older_states: "
        gtc; ack = accepted
        cancel; ack; order cancelled 0.01 50; order live 0 40; idle; quiet
        fill e1 0.01 0.01 = Buy 0.01 at 1000 fee 0.01 Passive part, cancelled";

    an_unknown_status_is_no_ending: "
        gtc; ack = accepted
        order triggered 0 2; recovers; is Resting";

    /// An unanswered placement can still surface after the indexing grace.
    recovery_keeps_an_unanswered_placement_past_the_grace: "
        gtc; send; lost; tick 100; recovery none
        tick 4800; recovery none; tick 200; recovery none
        recovery live 0 1 = accepted
        recovery cancelled 0 2 = expired";

    /// One accepted may show up within it, and is fatal past it.
    recovery_settles_an_accepted_order_or_calls_it_vanished: "
        gtc; ack = accepted
        lost; tick 4900; recovery none; recovery live 0 1
        recovery cancelled 0 2 = expired
        gtc; ack = accepted
        lost; tick 5000; recovery none ! vanished";
}

#[test]
fn pushes_this_strategy_cannot_explain_are_fatal() {
    for step in [
        r#"order live 0.01 1 {"clientOid": "another"} ! did not place"#,
        r#"fill e2 0.01 0.01 {"clientOid": "another"} ! did not place"#,
        r#"order live 0.01 1 {"symbol": "BTCUSDT"} ! another market"#,
        r#"fill e2 0.01 0.01 {"category": "spot"} ! another market"#,
        r#"order filled 0.02 1 {"delegateType": "liquidation"} ! liquidation"#,
        r#"fill e2 0.01 0.01 {"tradeSide": "adl_close"} ! ADL"#,
        r#"fill e2 0.01 0.01 {"execId": null} ! no execId"#,
        r#"fill e2 0.01 0.01 {"side": "sell"} ! side"#,
        r#"fill e2 0.01 0.01 {"feeDetail": [{"feeCoin": "BGB", "fee": "1"}]} ! BGB"#,
        "fill e2 0.03 0.01 ! past its size",
        "order cancelled 0 1 ! inconsistent terminal quantity",
    ] {
        let resting = "gtc; ack = accepted; fill e1 0.01 0.01 = *";
        Harness::new().run(resting).run(step);
    }
}

#[test]
fn an_order_left_unresolved_escalates() {
    for (trouble, code) in [
        ("cancel; refuse 25204 = *", "429"),
        ("cancel; ack", "0"),
        ("fill e1 0.01 none", "0"),
    ] {
        let mut h = Harness::new();
        h.run("gtc; ack = accepted").run(trouble);
        let seconds = (1..=17).find(|_| {
            h.tick(1_000);
            if !h.orders.take_due_reads(h.now(), 4).is_empty() {
                h.run("read live 0 1");
            }
            for frame in h.flush() {
                h.recv(&answer(&frame, code)).unwrap();
            }
            h.orders.needs_recovery.take().is_some()
        });
        assert!(seconds.is_some_and(|at| at >= 15), "{trouble}: {seconds:?}");
    }
}

/// A `batch-cancel` is answered order by order; one left out stays with the
/// watchdog. Mainnet answers a batch whose orders are all gone, like one
/// refused whole, with an error naming the request: each goes on its own.
#[test]
fn a_batch_cancel_is_read_order_by_order() {
    let mixed = ["PendingCancel", "PendingFill", "Resting", "PendingCancel"];
    for (code, want) in [
        ("0", mixed),
        ("25204", ["PendingFill"; 4]),
        ("40017", ["Resting"; 4]),
    ] {
        let mut h = Harness::new();
        let orders = [(); 4].map(|()| {
            h.run("gtc; ack = accepted");
            (h.id.clone(), h.cloid.clone())
        });
        orders.iter().for_each(|(id, _)| h.cancel(id));
        let batch = h.flush().remove(0);
        assert_eq!(batch["topic"], "batch-cancel");
        let mut whole = answer(&batch, code);
        if code == "0" {
            let lines = whole["args"].as_array_mut().unwrap();
            lines[1] = json!({"clientOid": orders[1].1, "code": "25204", "msg": "gone"});
            lines[2]["code"] = json!("429");
            lines.pop();
        }
        h.recv(&whole).unwrap();
        for single in h.flush() {
            assert_eq!(single["topic"], "cancel-order");
            h.recv(&answer(&single, code)).unwrap();
        }
        let status = |(id, _): &_| format!("{:?}", h.manager.live_order(id).unwrap().status);
        assert_eq!(orders.each_ref().map(status), want);
        assert!(h.orders.needs_recovery.is_none());
        if code == "0" {
            let left_out = orders[3].1.clone();
            h.tick(4_000);
            assert!(!h.orders.take_due_reads(h.now(), 4).contains(&left_out));
            h.tick(1_100);
            assert!(h.orders.take_due_reads(h.now(), 4).contains(&left_out));
        }
    }
}

#[test]
fn push_before_lost_ack_frees_capacity_and_mixed_retries_stay_single() {
    let mut h = Harness::new();
    let ids = [(); 3].map(|()| {
        h.run("gtc; send; order live 0 1 = accepted");
        assert!(h.orders.in_flight.is_empty());
        h.id.clone()
    });
    h.cancel(&ids[0]);
    h.cancel(&ids[1]);
    let batch = h.flush().remove(0);
    h.cancel(&ids[2]);
    h.recv(&answer(&batch, "40017")).unwrap();
    let frames = h.flush();
    assert_eq!(frames.len(), 3);
    assert!(frames.iter().all(|frame| frame["topic"] == "cancel-order"));
}

#[test]
fn position_reducing_placements_leave_before_opening_ones() {
    let mut h = Harness::new();
    h.orders.position_steps = -3;
    h.submit("gtc", Side::Sell);
    let open = h.id.clone();
    h.submit("gtc", Side::Buy);
    let now = h.now();
    let mut next = |opening| Some(h.orders.build_submit(opening, now)?.ids);
    assert_eq!(next(false), Some(vec![h.id.clone()]));
    assert_eq!(next(false), None, "an opening is held by the reserve");
    assert_eq!(next(true), Some(vec![open]));
}

/// Lost answers neither hold off the rotation nor fill the in-flight cap. Ended
/// orders leave the scans, and are forgotten after ten minutes.
#[test]
fn lost_answers_and_ended_orders_leave_nothing_behind() {
    let mut h = Harness::new();
    (0..MAX_IN_FLIGHT).for_each(|_| h.submit("gtc", Side::Buy));
    assert_eq!(h.flush().len(), MAX_IN_FLIGHT);
    assert_eq!(h.orders.in_flight.len(), MAX_IN_FLIGHT);
    h.run("tick 5000");
    assert_eq!(h.orders.in_flight.len(), 0);
    for cloid in h.orders.active.clone() {
        h.cloid = cloid;
        h.run("read live 0 0 = accepted");
    }
    assert!(h.orders.is_quiescent());
    h.run("cancel; send; order cancelled 0.02 1; fill e1 0.02 0.01 = *; tick 1000");
    assert_eq!(h.orders.in_flight.len(), 0);
    assert_eq!(h.orders.active.len(), MAX_IN_FLIGHT - 1);
    h.tick(598_000);
    assert!(h.orders.seen_exec_ids.contains("e1"));
    h.tick(2_000);
    assert_eq!(h.orders.orders.len(), MAX_IN_FLIGHT - 1);
    assert!(h.orders.seen_exec_ids.is_empty());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]
    /// Random interleavings of acknowledgments, pushes, fills, duplicates, a
    /// strategy cancel that may overtake its placement or be refused, and REST
    /// reads: every event is a valid transition, the order ends exactly once,
    /// and the position adds up.
    #[test]
    fn random_interleavings_never_make_an_invalid_transition(
        tif in prop_oneof![Just("gtc"), Just("post_only"), Just("ioc")],
        fills in 0_usize..=2,
        cancel_at in proptest::option::of(0_usize..8),
        refusal in prop_oneof![Just("0"), Just("25204"), Just("40010"), Just("40017"), Just("429")],
        first in proptest::collection::vec(0_usize..16, 0..8),
        duplicates in proptest::collection::vec(0_usize..16, 0..3),
    ) {
        let mut h = Harness::new();
        h.run(tif);
        let rows: Vec<Value> =
            (0..fills).map(|n| fill(&h.cloid, &format!("x{n}"), "0.01", "0.001")).collect();
        let status = if fills < 2 { "cancelled" } else { "filled" };
        let ended = order(&h.cloid, status, &format!("0.0{fills}"), 800);
        let place = h.flush().remove(0);
        let mut messages = vec![answer(&place, "0"), push("order", order(&h.cloid, "live", "0", 0))];
        messages.extend(rows.iter().map(|row| push("fill", row.clone())));
        messages.push(push("order", ended.clone()));
        let count = messages.len();
        let mut queue: Vec<usize> = first.iter().map(|at| at % count).chain(0..count).collect();
        let mut seen = std::collections::HashSet::new();
        queue.retain(|at| seen.insert(*at));
        queue.extend(duplicates.iter().map(|at| at % count));
        let (mut acked, mut gone) = (false, false);
        for (step, at) in queue.into_iter().enumerate() {
            if Some(step) == cancel_at {
                h.run("cancel = *");
                for early in h.flush() {
                    let code = if acked && !gone { refusal } else { "25204" };
                    h.recv(&answer(&early, code)).unwrap();
                }
            }
            h.recv(&messages[at]).unwrap();
            acked |= at == 0;
            gone |= at == count - 1;
            for frame in h.flush() {
                h.recv(&answer(&frame, if gone { "25204" } else { refusal })).unwrap();
            }
        }
        for _ in 0..40 {
            h.tick(1_000);
            if !h.orders.take_due_reads(h.now(), 4).is_empty() {
                h.booked = rows.clone();
                h.read(Some(ended.clone()), false).unwrap();
            }
            for frame in h.flush() {
                h.recv(&answer(&frame, "25204")).unwrap();
            }
        }
        h.run("ended");
        let is_ending = |(_, text): &&(_, String)| {
            let word = text.split(' ').next().unwrap();
            ["cancelled", "expired", "rejected"].contains(&word) || text.ends_with("whole")
        };
        prop_assert_eq!(h.events.iter().filter(is_ending).count(), 1, "{:?}", h.events);
        prop_assert_eq!(h.orders.position_steps, fills as i128);
    }
}

#[test]
fn generated_native_recovery_history() {
    use crate::recovery::{generated, native::Recovery};
    for schedule in generated::schedules() {
        let mut h = Harness::new();
        h.request(OrderIntent::SubmitLimit {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
            price: 1000.,
            quantity: 0.03,
            post_only: false,
        });
        h.answer("0").unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut recovery = Recovery::new("Bitget", deadline, false).unwrap();

        let order_id = h.id.clone();
        schedule.replay(order_id.as_str(), 0.01, true, |page| {
            if page.reconnect {
                recovery.interrupt(page);
                assert!(!recovery.live_orders_ready(&h.orders.ledger).unwrap());
            }
            for _ in page.cancellations() {
                let mut row = order(&h.cloid, "cancelled", "0.02", 200);
                row["qty"] = json!("0.03");
                h.orders
                    .on_text(&push("order", row).to_string(), h.now())
                    .unwrap();
            }
            for id in page.trades() {
                let row = fill(&h.cloid, &id.to_string(), "0.01", "0.01");
                h.orders
                    .on_text(&push("fill", row).to_string(), h.now())
                    .unwrap();
            }
            let events = h.orders.take_events();
            let ready = recovery.live_orders_ready(&h.orders.ledger).unwrap();
            (events.into_iter().map(|e| e.event).collect(), ready)
        });
        let projected = h.orders.position_steps;
        assert!(
            recovery
                .position(Default::default(), Ok(2), projected, false, |n| n
                    .to_string())
                .unwrap()
        );
        recovery.drained().unwrap();
    }
}

#[test]
fn terminal_total_bounds_later_reports_and_unpriced_fills() {
    for step in [
        "order cancelled 0 2 ! inconsistent terminal quantity",
        "fill e1 0.02 none ! inconsistent terminal quantity",
        "fill e1 0.02 0.01 ! past its size",
    ] {
        let mut h = Harness::new();
        h.run("gtc; ack = accepted; order cancelled 0.01 1")
            .run(step);
        assert!(!h.orders.ledger.settled());
        assert_eq!(h.orders.position_steps, 0);
    }
}

#[test]
fn stale_timestamp_cannot_hide_a_conflicting_quantity() {
    Harness::new().run("gtc; ack = accepted; order cancelled 0 20 = expired; order live 0.01 10 ! inconsistent terminal quantity");
}
