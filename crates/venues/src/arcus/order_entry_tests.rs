//! The Arcus worker against a fake account. See `fake_venue`.
use super::fake_venue::{ADDRESS, Fault, SEED, Server, Venue, gateway_error, now_us};
use super::live::{ArcusLiveConfig, ArcusStartup, connect_with_recovery_limit};
use super::signing::{ArcusAccount, ArcusKey};
use crate::WorkerVenue;
use crate::worker::{assert_timings, wait_for_events};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::json;
use std::time::{Duration, Instant};

const BTC: &str = "ARCUS.BTCUSDGP";

fn config(server: &Server) -> ArcusLiveConfig {
    ArcusLiveConfig {
        instrument: InstrumentId::from(BTC),
        market: "BTC-USD".into(),
        tick_size: 0.1,
        rest_url: format!("http://{}", server.address),
        websocket_url: format!("ws://{}/v1/ws", server.address),
        account: ArcusAccount::new(ADDRESS, 0).unwrap(),
        key: ArcusKey::from_hex(&hex::encode(SEED)).unwrap(),
    }
}

fn connect_to(venue: Venue, limit: Duration) -> (Server, WorkerVenue, ArcusStartup) {
    let server = Server::start(venue);
    let (worker, startup) = connect_with_recovery_limit(config(&server), limit).unwrap();
    (server, worker, startup)
}

fn connected() -> (Server, WorkerVenue) {
    let (server, worker, _) = connect_to(Venue::default(), Duration::from_secs(20));
    (server, worker)
}

fn refusal(venue: Venue) -> String {
    let server = Server::start(venue);
    match connect_with_recovery_limit(config(&server), Duration::from_secs(5)) {
        Ok(_) => panic!("started"),
        Err(error) => error.to_string(),
    }
}

fn order(id: &str) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("test"),
        instrument: InstrumentId::from(BTC),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 50_000.0,
        quantity: 0.002,
        post_only: true,
        reference_price: None,
    }
}

fn ioc(id: &str) -> SubmitOrderRequest {
    SubmitOrderRequest {
        time_in_force: TimeInForce::Ioc,
        post_only: false,
        ..order(id)
    }
}

fn cancel(id: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("test"),
        instrument: InstrumentId::from(BTC),
        venue_order_id: None,
        side: Side::Buy,
    }
}

/// An event as `<what> <order>`, with a fill's size.
fn brief(event: &OrderEvent) -> String {
    let id = event.internal_order_id().as_str();
    match event {
        OrderEvent::Accepted { .. } => format!("accepted {id}"),
        OrderEvent::Rejected { .. } => format!("rejected {id}"),
        OrderEvent::Expired { .. } => format!("expired {id}"),
        OrderEvent::CancelAccepted { .. } => format!("canceled {id}"),
        OrderEvent::CancelRejected { .. } => format!("cancel-rejected {id}"),
        OrderEvent::Filled {
            quantity,
            left_book,
            ..
        } => {
            format!(
                "filled {id} {quantity}{}",
                if *left_book { " done" } else { "" }
            )
        }
        other => format!("{other:?}"),
    }
}

#[track_caller]
fn next(worker: &mut WorkerVenue, expected: &[&str]) -> Vec<OrderEvent> {
    let events = wait_for_events(worker, |events| events.len() >= expected.len());
    assert_eq!(
        events.iter().map(brief).collect::<Vec<_>>(),
        expected,
        "{events:?}"
    );
    events
}

#[track_caller]
fn rest(worker: &mut WorkerVenue, id: &str) {
    worker.submit(order(id)).unwrap();
    next(worker, &[&format!("accepted {id}")]);
}

/// Send until the worker has finished recovering, which it refuses during.
#[track_caller]
fn resumed(worker: &mut WorkerVenue) {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        worker.check_health().unwrap();
        worker.cancel(cancel("probe")).unwrap();
        let events = wait_for_events(worker, |events| !events.is_empty());
        let OrderEvent::CancelRejected { reason, .. } = &events[0] else {
            panic!("{events:?}");
        };
        if matches!(reason, RejectReason::OrderNotLive(_)) {
            return;
        }
        assert!(Instant::now() < deadline, "still recovering");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Drop the connection and wait until trading resumes on a new one.
#[track_caller]
fn reconnect(server: &Server, worker: &mut WorkerVenue) {
    let before = server.venue().connections;
    server.venue().drop_connection();
    server.wait("a reconnect", |venue| venue.connections > before);
    resumed(worker);
}

#[track_caller]
fn fatal(worker: &mut WorkerVenue) -> String {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Err(error) = worker.check_health() {
            return error.to_string();
        }
        assert!(Instant::now() < deadline, "no fatal error");
        std::thread::sleep(Duration::from_millis(3));
    }
}

fn reason(event: &OrderEvent) -> &RejectReason {
    match event {
        OrderEvent::Rejected { reason, .. } | OrderEvent::CancelRejected { reason, .. } => reason,
        other => panic!("{other:?}"),
    }
}

#[test]
fn startup_cancels_resting_orders_and_reads_the_position() {
    let mut venue = Venue::default();
    let old = venue.open_order("old", 1);
    venue.fill(old, 0.001, "MAKER");
    venue
        .funding
        .push(json!({"marketId": 1, "payment": "1", "time": 5}));
    let id = venue.orders[old].id.clone();
    let (server, worker, startup) = connect_to(venue, Duration::from_secs(5));
    assert_eq!(startup.starting_position, 0.001);
    assert_eq!(startup.definition.quantity_step, "0.00000001");
    {
        let venue = server.venue();
        assert_eq!(venue.requests, [format!("REST cancel {id}")]);
        let switch = venue.switch.unwrap() - now_us();
        assert!((55_000_000..=60_000_000).contains(&switch), "{switch}");
    }
    drop(worker);
    assert_eq!(server.venue().switch, None, "disarmed on a clean stop");
}

#[test]
fn startup_refuses_what_it_cannot_trade() {
    let mut other_market = Venue::default();
    other_market.open_order("other", 2);
    assert!(refusal(other_market).contains("other markets"));
    let revoked = Venue {
        key_status: "REVOKED",
        ..Venue::default()
    };
    assert!(refusal(revoked).contains("REVOKED"));
    let another = Venue {
        key_index: 3,
        ..Venue::default()
    };
    assert!(refusal(another).contains("account index"));
    let expiring = Venue {
        key_expires_ms: now_us() / 1_000 + 60_000,
        ..Venue::default()
    };
    assert!(refusal(expiring).contains("expires"));
    let skewed = Venue {
        clock_offset_ns: -7_000_000_000,
        ..Venue::default()
    };
    assert!(refusal(skewed).contains("clock"));
    let unarmed = Venue {
        refuse_switch: true,
        ..Venue::default()
    };
    assert!(refusal(unarmed).contains("scheduleCancel"));
    let mut offline = Venue::default();
    offline.market["status"] = json!("OFFLINE");
    assert!(refusal(offline).contains("OFFLINE"));
    let mut coarse = Venue::default();
    coarse.market["tickSize"] = json!("1");
    coarse.market["tickTiers"] = json!([]);
    assert!(refusal(coarse).contains("tick_size"));
}

#[test]
fn an_order_rests_fills_in_parts_and_cancels() {
    let (server, mut worker) = connected();
    worker.submit(order("a")).unwrap();
    let events = next(&mut worker, &["accepted a"]);
    let OrderEvent::Accepted { venue_order_id, .. } = &events[0] else {
        panic!()
    };
    assert_eq!(venue_order_id.as_str(), server.venue().orders[0].id);
    {
        let mut venue = server.venue();
        assert!(venue.requests[0].starts_with("place ALO monte-"));
        let fill = venue.fill(0, 0.0005, "MAKER");
        venue.report(0);
        venue.report_fill(fill);
        // Delivered twice, counted once.
        venue.report_fill(fill);
    }
    let events = next(&mut worker, &["filled a 0.0005"]);
    assert!(matches!(
        &events[0],
        OrderEvent::Filled {
            price: 50_000.0,
            fee_quote: 0.015,
            liquidity: FillLiquidity::Passive,
            ..
        }
    ));
    worker.cancel(cancel("a")).unwrap();
    next(&mut worker, &["canceled a"]);
    assert_timings(&mut worker, [("a", true), ("a", true)]);
}

#[test]
fn a_closing_report_waits_for_the_fills_it_counts() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    rest(&mut worker, "b");
    let mut venue = server.venue();
    let partial = venue.fill(0, 0.0005, "MAKER");
    venue.end(0, "CANCELED", None);
    venue.report(0);
    let whole = venue.fill(1, 0.002, "MAKER");
    venue.report(1);
    drop(venue);
    std::thread::sleep(Duration::from_millis(50));
    assert!(worker.poll().is_empty(), "closed before its fills arrived");
    server.venue().report_fill(partial);
    next(&mut worker, &["filled a 0.0005", "expired a"]);
    server.venue().report_fill(whole);
    next(&mut worker, &["filled b 0.002 done"]);
}

/// A filled order whose fill is still on its way must not look open again.
#[test]
fn a_cancel_between_the_filled_report_and_its_fill_says_so() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    let fill = {
        let mut venue = server.venue();
        let fill = venue.fill(0, 0.002, "MAKER");
        venue.report(0);
        // Sent after the report, so its event shows the report was read.
        venue.pay_funding("0.01", now_us());
        fill
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while worker.poll_funding().is_empty() {
        assert!(Instant::now() < deadline, "no funding");
        std::thread::sleep(Duration::from_millis(3));
    }
    worker.cancel(cancel("a")).unwrap();
    let events = next(&mut worker, &["cancel-rejected a"]);
    assert_eq!(reason(&events[0]), &RejectReason::OrderAlreadyFilled);
    server.venue().report_fill(fill);
    next(&mut worker, &["filled a 0.002 done"]);
}

#[test]
fn time_in_force_follows_the_request() {
    let (server, mut worker) = connected();
    server
        .venue()
        .on_place
        .extend([Fault::Fill(0.0005), Fault::Fill(0.002)]);
    // An IOC that partly fills, one that fills, one that misses, and a limit
    // order free to take.
    worker.submit(ioc("part")).unwrap();
    next(
        &mut worker,
        &["accepted part", "filled part 0.0005", "expired part"],
    );
    worker.submit(ioc("full")).unwrap();
    let events = next(&mut worker, &["accepted full", "filled full 0.002 done"]);
    assert!(matches!(
        &events[1],
        OrderEvent::Filled {
            liquidity: FillLiquidity::Aggressive,
            ..
        }
    ));
    worker.submit(ioc("miss")).unwrap();
    next(&mut worker, &["accepted miss", "expired miss"]);
    worker
        .submit(SubmitOrderRequest {
            post_only: false,
            ..order("take")
        })
        .unwrap();
    next(&mut worker, &["accepted take"]);
    worker
        .submit(SubmitOrderRequest {
            order_type: OrderType::Ioc,
            post_only: false,
            ..order("typed")
        })
        .unwrap();
    next(&mut worker, &["accepted typed", "expired typed"]);
    let tifs: Vec<_> = server
        .venue()
        .requests
        .iter()
        .map(|request| request.split(' ').nth(1).unwrap().to_owned())
        .collect();
    assert_eq!(tifs, ["IOC", "IOC", "IOC", "GTT", "IOC"]);
}

#[test]
fn refusals_keep_their_reasons() {
    let (server, mut worker) = connected();
    // Checked here, and never sent.
    for (id, price, quantity) in [("tick", 50_000.05, 0.002), ("size", 50_000.0, 0.00001)] {
        worker
            .submit(SubmitOrderRequest {
                price,
                quantity,
                ..order(id)
            })
            .unwrap();
        next(&mut worker, &[&format!("rejected {id}")]);
    }
    worker.cancel(cancel("unknown")).unwrap();
    let events = next(&mut worker, &["cancel-rejected unknown"]);
    assert!(matches!(reason(&events[0]), RejectReason::OrderNotLive(_)));
    assert_timings(
        &mut worker,
        [("tick", false), ("size", false), ("unknown", false)],
    );
    assert!(server.venue().requests.is_empty());

    server.venue().on_place.extend([
        Fault::Reject("POST_ONLY_WOULD_CROSS"),
        Fault::Reject("UNDERCOLLATERALIZED"),
        Fault::Refuse(502, gateway_error("Transmission")),
        Fault::Refuse(400, json!({
            "type": "APIError", "message": "Order price is too far from the oracle price for BTC-USD.",
            "errorSource": "Order", "errorType": "OracleDeviation",
        })),
    ]);
    for id in ["cross", "margin", "gateway", "far"] {
        worker.submit(order(id)).unwrap();
        let events = next(&mut worker, &[&format!("rejected {id}")]);
        let expected = match (id, reason(&events[0])) {
            ("cross", RejectReason::PostOnlyWouldCross(_)) => true,
            ("margin", RejectReason::VenueError(text)) => text.contains("UNDERCOLLATERALIZED"),
            ("gateway", RejectReason::NotSent(_)) | ("far", RejectReason::InvalidPrice(_)) => true,
            _ => false,
        };
        assert!(expected, "{events:?}");
    }
    assert_timings(
        &mut worker,
        [
            ("cross", true),
            ("margin", true),
            ("gateway", true),
            ("far", true),
        ],
    );
    assert_eq!(
        server.venue().connections,
        1,
        "no refusal needs a reconnect"
    );
}

/// A refused cancel leaves the order working and free to cancel again.
#[test]
fn a_refused_cancel_can_be_sent_again() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    server
        .venue()
        .on_cancel
        .push_back(Fault::Refuse(502, gateway_error("Transmission")));
    worker.cancel(cancel("a")).unwrap();
    next(&mut worker, &["cancel-rejected a"]);
    worker.cancel(cancel("a")).unwrap();
    next(&mut worker, &["canceled a"]);
}

fn throttle(reason: &str, wait: u64) -> Fault {
    Fault::Refuse(
        429,
        json!({
            "type": "APIError", "message": "rate limited", "errorSource": "Order",
            "errorType": "RateLimited", "reason": reason, "retryAfterMs": wait,
        }),
    )
}

#[test]
fn a_throttle_holds_back_only_what_shares_its_allowance() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    server
        .venue()
        .on_place
        .extend([throttle("account_empty", 700)]);
    let started = Instant::now();
    worker.submit(order("b")).unwrap();
    let events = next(&mut worker, &["rejected b"]);
    assert!(matches!(reason(&events[0]), RejectReason::RateLimited(_)));
    worker.submit(order("c")).unwrap();
    let events = next(&mut worker, &["rejected c"]);
    assert!(matches!(reason(&events[0]), RejectReason::RateLimited(_)));
    // Cancels have their own pool, and reports still arrive.
    worker.cancel(cancel("a")).unwrap();
    next(&mut worker, &["canceled a"]);
    assert!(started.elapsed() < Duration::from_millis(700));
    // The wait outlives the connection it was given on.
    reconnect(&server, &mut worker);
    if started.elapsed() < Duration::from_millis(600) {
        worker.submit(order("d")).unwrap();
        let events = next(&mut worker, &["rejected d"]);
        assert!(matches!(reason(&events[0]), RejectReason::RateLimited(_)));
    }
    std::thread::sleep(Duration::from_millis(900).saturating_sub(started.elapsed()));
    rest(&mut worker, "e");
    let sent = server
        .venue()
        .requests
        .iter()
        .filter(|r| r.starts_with("place"))
        .count();
    assert_eq!(sent, 3, "a, b and e");
}

#[test]
fn an_ip_throttle_holds_back_everything_and_the_later_end_wins() {
    let (server, mut worker) = connected();
    for id in ["a", "b"] {
        rest(&mut worker, id);
    }
    server
        .venue()
        .on_cancel
        .extend([throttle("ip", 900), throttle("ip", 50)]);
    let started = Instant::now();
    worker.cancel(cancel("a")).unwrap();
    worker.cancel(cancel("b")).unwrap();
    let events = wait_for_events(&mut worker, |events| events.len() == 2);
    assert!(
        events
            .iter()
            .all(|e| matches!(reason(e), RejectReason::RateLimited(_))),
        "{events:?}"
    );
    std::thread::sleep(Duration::from_millis(120));
    worker.submit(order("c")).unwrap();
    let events = next(&mut worker, &["rejected c"]);
    assert!(
        matches!(reason(&events[0]), RejectReason::RateLimited(_)),
        "{events:?}"
    );
    std::thread::sleep(Duration::from_millis(1_100).saturating_sub(started.elapsed()));
    worker.cancel(cancel("a")).unwrap();
    next(&mut worker, &["canceled a"]);
}

#[test]
fn a_lost_placement_is_found_and_never_resent() {
    for fault in [Fault::LoseReply, Fault::Unknown, Fault::Unreported] {
        let (server, mut worker) = connected();
        server.venue().on_place.push_back(fault.clone());
        worker.submit(order("a")).unwrap();
        next(&mut worker, &["accepted a"]);
        resumed(&mut worker);
        worker.cancel(cancel("a")).unwrap();
        next(&mut worker, &["canceled a"]);
        let venue = server.venue();
        assert_eq!(venue.orders.len(), 1, "{fault:?}");
        assert_eq!(venue.connections, 2, "{fault:?}");
        assert!(venue.switch_calls.len() >= 2, "re-armed: {fault:?}");
    }
}

/// A gateway refusal already on the lost connection settles its placement.
/// Nothing in the account's history would.
#[test]
fn a_refusal_behind_a_disconnect_still_counts() {
    let (server, mut worker) = connected();
    {
        let mut venue = server.venue();
        venue.on_place.push_back(Fault::Unknown);
        venue
            .on_place
            .push_back(Fault::Refuse(400, gateway_error("InvalidField")));
    }
    worker.submit(order("unknown")).unwrap();
    worker.submit(order("refused")).unwrap();
    let events = wait_for_events(&mut worker, |events| events.len() == 2);
    let mut seen: Vec<_> = events.iter().map(brief).collect();
    seen.sort();
    assert_eq!(seen, ["accepted unknown", "rejected refused"]);
}

/// An empty history does not prove an order was never placed, so the worker
/// stops rather than guess.
#[test]
fn a_placement_that_never_appears_stops_the_strategy() {
    let (server, mut worker, _) = connect_to(Venue::default(), Duration::from_millis(900));
    server.venue().on_place.push_back(Fault::LoseRequest);
    worker.submit(order("a")).unwrap();
    let error = fatal(&mut worker);
    assert!(error.contains("recover"), "{error}");
    assert!(worker.poll().is_empty(), "no outcome was invented");
    drop(worker);
    // It could still land, so the switch stays armed to cancel it.
    assert!(server.venue().switch.is_some());
}

#[test]
fn a_lost_cancel_is_settled_from_history() {
    for (fault, outcome) in [
        (Fault::LoseReply, "canceled a"),
        (Fault::Unknown, "canceled a"),
        (Fault::Unreported, "canceled a"),
        (Fault::LoseRequest, "cancel-rejected a"),
    ] {
        let (server, mut worker) = connected();
        rest(&mut worker, "a");
        server.venue().on_cancel.push_back(fault.clone());
        worker.cancel(cancel("a")).unwrap();
        next(&mut worker, &[outcome]);
        resumed(&mut worker);
        let open = server.venue().open().len();
        assert_eq!(
            open,
            usize::from(matches!(fault, Fault::LoseRequest)),
            "{fault:?}"
        );
    }
}

/// The venue answers a cancel of a filled order with a report naming no
/// market. The fill has already explained it.
#[test]
fn a_cancel_that_loses_to_a_fill_is_settled_by_the_fill() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    let fill = server.venue().fill(0, 0.002, "MAKER");
    worker.cancel(cancel("a")).unwrap();
    // With no report of the fill, history has to supply it.
    let events = wait_for_events(&mut worker, |events| {
        events
            .iter()
            .any(|event| matches!(event, OrderEvent::Filled { .. }))
    });
    assert!(
        brief(events.last().unwrap()) == "filled a 0.002 done",
        "{events:?}"
    );
    resumed(&mut worker);
    // The same fill again, late, changes nothing.
    server.venue().report_fill(fill);
    server.venue().report(0);
    rest(&mut worker, "b");
    assert_eq!(server.venue().connections, 2);

    // Reported first, the fill settles it without a reconnect.
    {
        let mut venue = server.venue();
        let fill = venue.fill(1, 0.002, "MAKER");
        venue.report(1);
        venue.report_fill(fill);
    }
    next(&mut worker, &["filled b 0.002 done"]);
    worker.cancel(cancel("b")).unwrap();
    next(&mut worker, &["cancel-rejected b"]);
    assert_eq!(server.venue().connections, 2);
}

#[test]
fn what_happened_while_disconnected_is_reported_once() {
    let (server, mut worker) = connected();
    for id in ["filled", "part", "gone", "rests"] {
        rest(&mut worker, id);
    }
    {
        let mut venue = server.venue();
        venue.pay_funding("-1.5", now_us());
        venue.drop_connection();
        venue.refuse_connections = 1;
        venue.failing = [("fills", 1), ("positions", 1), ("orders", 1)].into();
        venue.fill(0, 0.0005, "MAKER");
        venue.fill(0, 0.0015, "MAKER");
        venue.fill(1, 0.001, "MAKER");
        venue.end(1, "CANCELED", None);
        venue.end(2, "MARGIN_CANCELED", None);
        venue.pay_funding("0.25", now_us() + 1);
    }
    let events = wait_for_events(&mut worker, |events| events.len() >= 5);
    let mut seen: Vec<_> = events.iter().map(brief).collect();
    seen.sort();
    assert_eq!(
        seen,
        [
            "expired gone",
            "expired part",
            "filled filled 0.0005",
            "filled filled 0.0015 done",
            "filled part 0.001"
        ]
    );
    resumed(&mut worker);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut funding = vec![];
    while funding.len() < 2 && Instant::now() < deadline {
        funding.extend(
            worker
                .poll_funding()
                .into_iter()
                .map(|payment| payment.quote),
        );
    }
    funding.sort_by(f64::total_cmp);
    assert_eq!(funding, [-1.5, 0.25], "each payment once");
    // Again: the payments are in the next snapshot too.
    reconnect(&server, &mut worker);
    assert!(worker.poll_funding().is_empty());
    worker.cancel(cancel("rests")).unwrap();
    next(&mut worker, &["canceled rests"]);
}

/// Orders that ended are past the first page of history by the time the
/// worker reads it.
#[test]
fn recovery_reads_every_page() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    {
        let mut venue = server.venue();
        venue.drop_connection();
        venue.fill(0, 0.002, "MAKER");
        for _ in 0..1_500 {
            let other = venue.open_order("someone-else", 1);
            // Many share a microsecond, as a batch of orders does.
            venue.end(other, "CANCELED", None);
        }
    }
    next(&mut worker, &["filled a 0.002 done"]);
    resumed(&mut worker);
    let pages = server
        .venue()
        .reads
        .iter()
        .filter(|(path, _)| path == "/v1/orders")
        .count();
    assert!(pages >= 2, "{pages}");
}

/// Recovery holds until the position agrees with the fills it has seen.
#[test]
fn a_fill_missing_from_history_blocks_resuming() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    {
        let mut venue = server.venue();
        venue.hide_fills = true;
        venue.fill(0, 0.001, "MAKER");
        venue.drop_connection();
    }
    server.wait("two reads", |venue| {
        venue
            .reads
            .iter()
            .filter(|(path, _)| path == "/v1/fills")
            .count()
            >= 3
    });
    worker.submit(order("b")).unwrap();
    let events = next(&mut worker, &["rejected b"]);
    assert!(matches!(reason(&events[0]), RejectReason::Reconnecting(_)));
    assert_eq!(server.venue().orders.len(), 1);
    server.venue().hide_fills = false;
    next(&mut worker, &["filled a 0.001"]);
    resumed(&mut worker);
}

#[test]
fn an_unexplained_position_never_resumes() {
    let (server, mut worker, _) = connect_to(Venue::default(), Duration::from_millis(900));
    server.venue().position = 5;
    server.venue().drop_connection();
    let error = fatal(&mut worker);
    assert!(error.contains("ARCUS"), "{error}");
}

#[test]
fn activity_by_anyone_else_is_fatal() {
    type Act = fn(&mut Venue);
    let cases: [(&str, Act); 6] = [
        ("did not place", |venue| {
            let other = venue.open_order("other", 1);
            let fill = venue.fill(other, 0.001, "MAKER");
            venue.report_fill(fill);
        }),
        ("does not trade", |venue| {
            let other = venue.open_order("other", 2);
            let fill = venue.fill(other, 0.001, "MAKER");
            venue.report_fill(fill);
        }),
        ("force-closed", |venue| {
            let fill = venue.fill(0, 0.001, "TAKER");
            venue.fills[fill]["liquidation"] = json!({"method": "ADL", "liquidatedUser": ADDRESS});
            venue.report_fill(fill);
        }),
        ("LIQUIDATED", |venue| {
            let other = venue.open_order("", 2);
            venue.end(other, "LIQUIDATED", None);
            venue.report(other);
        }),
        ("modified", |venue| {
            venue.end(0, "CANCELED", Some("MODIFY_CANCELED"));
            venue.report(0);
        }),
        ("is open", |venue| {
            venue.open_order("other", 1);
            venue.drop_connection();
        }),
    ];
    for (expected, act) in cases {
        let (server, mut worker) = connected();
        rest(&mut worker, "a");
        act(&mut server.venue());
        let error = fatal(&mut worker);
        assert!(error.contains(expected), "{expected}: {error}");
        drop(worker);
        let venue = server.venue();
        assert!(
            venue.open().iter().all(|order| order.market != 1),
            "{expected}: left orders"
        );
    }
}

#[test]
fn silence_and_missing_reports_reconnect() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    server.venue().mute = true;
    std::thread::sleep(Duration::from_millis(3_200));
    server.venue().mute = false;
    server.wait("a reconnect", |venue| venue.connections == 2);
    resumed(&mut worker);
    // A frame that says a message was refused names no request.
    server
        .venue()
        .raw(r#"{"type": "error", "message": "bad"}"#.into());
    server.wait("a reconnect", |venue| venue.connections == 3);
    resumed(&mut worker);
}

/// The connection can drop again before recovery is done with the first loss.
#[test]
fn a_second_disconnect_during_recovery_still_settles_once() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    {
        let mut venue = server.venue();
        venue.failing = [("openOrders", usize::MAX)].into();
        venue.on_place.push_back(Fault::LoseReply);
    }
    worker.submit(order("b")).unwrap();
    server.wait("recovery", |venue| venue.connections == 2);
    server.venue().fill(0, 0.002, "MAKER");
    server.venue().drop_connection();
    server.wait("a third connection", |venue| venue.connections == 3);
    server.venue().failing.clear();
    let events = wait_for_events(&mut worker, |events| events.len() == 2);
    let mut seen: Vec<_> = events.iter().map(brief).collect();
    seen.sort();
    assert_eq!(seen, ["accepted b", "filled a 0.002 done"]);
    resumed(&mut worker);
    assert_eq!(server.venue().orders.len(), 2, "nothing was resent");
}

#[test]
fn an_expiring_key_stops_the_strategy_while_it_can_still_cancel() {
    let venue = Venue {
        key_expires_ms: now_us() / 1_000 + 602_000,
        ..Venue::default()
    };
    let (server, mut worker, _) = connect_to(venue, Duration::from_secs(20));
    rest(&mut worker, "a");
    assert!(fatal(&mut worker).contains("about to expire"));
    drop(worker);
    assert!(server.venue().open().is_empty());
}

#[test]
fn the_switch_is_postponed_or_the_worker_stops() {
    use super::{rest::Rest, switch::Switch};
    use tokio::time::{Instant, timeout};
    let server = Server::start(Venue::default());
    let ArcusLiveConfig {
        rest_url,
        account,
        key,
        ..
    } = config(&server);
    let rest = Rest::new(&rest_url, account, key).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        // 17 s before it fires, so a refresh is overdue.
        let nearly = || Switch::armed(rest.clone(), 1, Instant::now() + Duration::from_secs(17));
        let mut switch = nearly();
        assert!(
            timeout(Duration::from_millis(500), switch.keep())
                .await
                .is_err(),
            "kept"
        );
        assert_eq!(server.venue().switch_calls.len(), 1);

        // No time for another try before it would cancel orders.
        server.venue().refuse_switch = true;
        let error = timeout(Duration::from_secs(3), nearly().keep())
            .await
            .unwrap();
        assert!(error.to_string().contains("refresh failed"), "{error}");
    });
}

#[test]
fn stopping_cancels_everything_then_disarms() {
    let (server, mut worker) = connected();
    for id in ["a", "b", "c"] {
        rest(&mut worker, id);
    }
    server.venue().failing = [("openOrders", 2)].into();
    worker.verify_shutdown().unwrap();
    let venue = server.venue();
    assert!(venue.open().is_empty());
    assert_eq!(venue.switch, None);
}

/// The last cancels go over REST with nobody reading the reports, so what an
/// order traded before its cancel arrived comes from the account's records.
#[test]
fn a_fill_that_beats_the_last_cancel_is_reported() {
    for (size, expected) in [
        (0.0005, vec!["filled a 0.0005", "expired a"]),
        (0.002, vec!["filled a 0.002 done"]),
    ] {
        let (server, mut worker) = connected();
        rest(&mut worker, "a");
        {
            let mut venue = server.venue();
            venue.fill_before_rest_cancel = Some(size);
            // Settling retries a failed read.
            venue.failing = [("fills", 1), ("positions", 1)].into();
        }
        worker.verify_shutdown().unwrap();
        let events = worker.poll();
        assert_eq!(
            events.iter().map(brief).collect::<Vec<_>>(),
            expected,
            "{events:?}"
        );
        assert_eq!(server.venue().switch, None);
    }
}

/// The same, when a fatal error is what stops the worker.
#[test]
fn a_fatal_stop_reports_the_last_fills() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    {
        let mut venue = server.venue();
        venue.fill_before_rest_cancel = Some(0.0005);
        venue.raw("{\"type\":\"channel_data\",\"channel\":\"orders\"}".into());
    }
    fatal(&mut worker);
    worker.verify_shutdown().unwrap_err();
    let events = worker.poll();
    let seen: Vec<_> = events.iter().map(brief).collect();
    assert_eq!(seen, ["filled a 0.0005", "expired a"], "{events:?}");
}

/// Shutdown can cut a recovery short, after the new connection has opened but
/// before anything from the gap is settled.
#[test]
fn stopping_during_recovery_still_reports_the_gap() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    {
        let mut venue = server.venue();
        venue.failing = [("openOrders", 2)].into();
        venue.fill(0, 0.0005, "MAKER");
        venue.drop_connection();
    }
    server.wait("a reconnect", |venue| venue.connections == 2);
    worker.verify_shutdown().unwrap();
    let events = worker.poll();
    let seen: Vec<_> = events.iter().map(brief).collect();
    assert_eq!(seen, ["filled a 0.0005", "expired a"], "{events:?}");
}

/// A lost placement can reach the book after the last cancels found it empty.
/// Settling cancels it too, or leaves it to the switch.
#[test]
fn an_order_that_arrives_after_the_last_cancels_is_not_left_open() {
    for refused in [false, true] {
        let recording = crate::events::recording::Recording::start();
        let (server, mut worker) = connected();
        server.venue().on_place.push_back(Fault::LoseRequest);
        worker.submit(order("a")).unwrap();
        server.wait("the lost placement", |venue| !venue.requests.is_empty());
        let reads = |venue: &Venue| {
            venue
                .reads
                .iter()
                .filter(|(path, _)| path == "/v1/openOrders")
                .count()
        };
        worker.request_verified_shutdown();
        // Settling has begun: only it reads history without a new connection.
        let before = reads(&server.venue());
        server.wait("settling", |venue| reads(venue) >= before + 3);
        {
            let mut venue = server.venue();
            let client = venue.requests[0].rsplit(' ').next().unwrap().to_owned();
            venue.open_order(&client, 1);
            if refused {
                venue.failing = [("cancelOrder", usize::MAX)].into();
            }
        }
        assert_eq!(worker.verify_shutdown().is_err(), refused);
        let mut events = recording.take();
        events.retain(|event| event["level"] == "ERROR");
        let logged: Vec<_> = events.iter().map(|event| event["event"].as_str()).collect();
        let left = usize::from(refused);
        assert_eq!(logged, vec!["strategy.order.left_resting"; left]);
        assert_eq!(server.venue().switch.is_some(), refused);
        assert_eq!(server.venue().open().len(), usize::from(refused));
        let seen: Vec<_> = worker.poll().iter().map(brief).collect();
        let expected = if refused {
            vec!["accepted a"]
        } else {
            vec!["accepted a", "expired a"]
        };
        assert_eq!(seen, expected);
    }
}

/// Funding paid while recovering counts even if recovery never finishes.
#[test]
fn funding_during_a_recovery_cut_short_is_reported() {
    for shutdown in [true, false] {
        let limit = if shutdown { 20_000 } else { 1_500 };
        let (server, mut worker, _) = connect_to(Venue::default(), Duration::from_millis(limit));
        let reads = |venue: &Venue| {
            venue
                .reads
                .iter()
                .filter(|(path, _)| path == "/v1/positions")
                .count()
        };
        {
            let mut venue = server.venue();
            // Never agrees with the fills, so recovery keeps reading.
            venue.position = 5;
            venue.drop_connection();
        }
        let before = reads(&server.venue());
        server.wait("a recovery read", |venue| reads(venue) > before);
        server.venue().pay_funding("0.01", now_us());
        let after = reads(&server.venue());
        server.wait("another", |venue| reads(venue) > after + 1);
        if !shutdown {
            fatal(&mut worker);
        }
        assert_eq!(worker.verify_shutdown().is_ok(), shutdown);
        assert_eq!(worker.poll_funding().len(), 1, "shutdown: {shutdown}");
    }
}

/// An order whose end or fills cannot be confirmed is a failed shutdown.
#[test]
fn an_unconfirmed_ending_is_a_failed_shutdown_and_keeps_the_switch() {
    let missing_fill = |venue: &mut Venue| {
        venue.fill_before_rest_cancel = Some(0.0005);
        venue.hide_fills = true;
    };
    let missing_order = |venue: &mut Venue| venue.hide_orders = true;
    let wrong_position = |venue: &mut Venue| venue.position = 5;
    for fault in [
        missing_fill as fn(&mut Venue),
        missing_order,
        wrong_position,
    ] {
        let recording = crate::events::recording::Recording::start();
        let (server, mut worker) = connected();
        rest(&mut worker, "a");
        fault(&mut server.venue());
        let error = worker.verify_shutdown().unwrap_err().to_string();
        assert!(error.contains("fills may be unreported"), "{error}");
        let events = recording.take();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["event"], "strategy.position.unconfirmed");
        assert!(
            server.venue().switch.is_some(),
            "only a confirmed ending disarms it"
        );
    }
}

/// A listing can lag, so an empty one does not prove an order whose cancel
/// failed is gone.
#[test]
fn an_empty_listing_does_not_excuse_a_failed_cancel() {
    for failures in [1, usize::MAX] {
        let (server, mut worker) = connected();
        rest(&mut worker, "a");
        {
            let mut venue = server.venue();
            venue.hide_open = true;
            venue.failing = [("cancelOrder", failures)].into();
        }
        let stopped = worker.verify_shutdown();
        let venue = server.venue();
        if failures == 1 {
            stopped.unwrap();
            assert!(venue.open().is_empty());
            assert_eq!(venue.switch, None);
        } else {
            let error = stopped.unwrap_err().to_string();
            assert!(error.contains("may still be open"), "{error}");
            assert!(venue.switch.is_some());
        }
    }
}

#[test]
fn a_failed_cleanup_is_reported_and_leaves_the_switch_armed() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    server.venue().failing = [("openOrders", usize::MAX), ("cancelOrder", usize::MAX)].into();
    let error = worker.verify_shutdown().unwrap_err().to_string();
    assert!(error.contains("may still be open"), "{error}");
    assert!(server.venue().switch.is_some());
}

/// The venue sizes its own pages, so a faulty one must not read forever.
#[test]
fn a_listing_that_never_ends_is_an_error() {
    let error = refusal(Venue {
        endless_fills: true,
        ..Venue::default()
    });
    assert!(error.contains("too long"), "{error}");
}

#[test]
fn a_rate_limited_read_is_not_repeated_early() {
    let (server, mut worker) = connected();
    rest(&mut worker, "a");
    let started = Instant::now();
    server.venue().throttle_read = Some(("openOrders", 800));
    server.venue().drop_connection();
    server.wait("the reads", |venue| {
        venue
            .reads
            .iter()
            .filter(|(path, _)| path == "/v1/orders")
            .count()
            == 1
    });
    assert!(started.elapsed() >= Duration::from_millis(800));
    resumed(&mut worker);
}

/// Extreme sizes: see "Venue rules" in the new-venue checklist.
#[test]
fn exact_minimums_are_sent_as_written() {
    let (server, mut worker) = connected();
    worker
        .submit(SubmitOrderRequest {
            quantity: 0.0001,
            ..order("min")
        })
        .unwrap();
    worker
        .submit(SubmitOrderRequest {
            quantity: 10_000.0,
            side: Side::Sell,
            ..order("max")
        })
        .unwrap();
    next(&mut worker, &["accepted min", "accepted max"]);
    let venue = server.venue();
    assert_eq!(
        (venue.orders[0].size, venue.orders[1].size),
        (10_000, 1_000_000_000_000)
    );
    assert_eq!(venue.orders[1].side, "SELL");
}

#[test]
fn balances_are_equity_and_the_position() {
    let server = Server::start(Venue {
        position: -50_000_000,
        ..Venue::default()
    });
    let url = format!("http://{}", server.address);
    let account = ArcusAccount::new(ADDRESS, 0).unwrap();
    let balances = super::read_balances(&url, &account, "BTC-USD", BTC).unwrap();
    let rows: Vec<_> = balances
        .iter()
        .map(|row| (row.asset.as_str(), row.amount.as_str(), row.kind.as_str()))
        .collect();
    assert_eq!(
        rows,
        [
            ("USDG", "101.5", "deposited collateral"),
            (BTC, "-0.5", "position")
        ]
    );
}

impl crate::recovery_conformance::Fixture for Server {
    const REARM: bool = true;

    fn connect() -> (Self, WorkerVenue) {
        let (server, worker) = connected();
        server.venue().conformance = Some(Default::default());
        (server, worker)
    }

    fn disconnect(&self) {
        self.venue().drop_connection();
    }

    fn order_update(&self, venue_id: &str, client_id: &str, canceled: bool) {
        let mut venue = self.venue();
        let index = venue
            .orders
            .iter()
            .position(|order| order.id == venue_id)
            .unwrap();
        assert_eq!(venue.orders[index].client, client_id);
        let mut row = venue.orders[index].clone();
        row.status = if canceled { "CANCELED" } else { "OPEN" };
        if canceled {
            venue.end(index, "CANCELED", None);
        }
        venue.raw(
            json!({"type": "channel_data", "channel": "orders", "contents": row.row()}).to_string(),
        );
    }

    fn buy(id: &str) -> SubmitOrderRequest {
        order(id)
    }

    fn account<R>(&self, f: impl FnOnce(&mut crate::recovery_conformance::Account) -> R) -> R {
        f(self.venue().conformance.as_mut().unwrap())
    }
}

crate::recovery_conformance::recovery_suite!(Server, preserve_resting);
