use super::*;
use crate::worker::{WriteTime, assert_sent_and_answered, wait_for_send_timings};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{ExecutionVenue, OrderEvent, RejectReason, SubmitOrderRequest};
use serde_json::json;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const META: &str = include_str!("metadata.json");
fn id(n: &str) -> MarketId {
    MarketId {
        contract_id: n.into(),
    }
}
#[test]
fn names_and_sdk_signatures() {
    let response: Response = serde_json::from_str(META).unwrap();
    let defs = resolve(response.data, &[id("30000001"), id("30000002")]).unwrap();
    assert_eq!(defs[0].instrument, "EDGEX.BTCUSDCP");
    assert_eq!(defs[1].instrument, "EDGEX.ETHUSDCP");
    // edgex-Tech/edgex-python-sdk 487274d: create_order and build_hmac_signature
    // over the transmitted fields (without the optional empty defaults).
    let signer = signing::Signer::new(&defs[0], 42, &"11".repeat(32)).unwrap();
    let fields = signer
        .sign(450000, 1, "123".into(), true, "POST_ONLY", 1700000000000)
        .unwrap();
    assert_eq!(fields["l2Nonce"], "2791679065");
    assert_eq!(
        fields["l2Signature"],
        "48a2268684e3c458bee9ecf24a357f79127530567c37856adf812d3cc406b259187067f2cc4149e582320bea9a88ac753d37b8d0eb75ef6a8df82b0acfb5ca2a1c"
    );
    assert_eq!(
        rest::signature(
            "c2VjcmV0",
            "1700000000000",
            "POST",
            "/api/v2/private/order/createOrder",
            &rest::canonical(&fields)
        ),
        "f13e0e2e1fb0b6fce754d195b3f0a7a1fbea557f882ace153e4bbc31532d081d"
    );
}

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Foreign,
    Fill,
    Lost,
    Gateway,
    Delayed,
    Paginated,
    SlowPage,
    ForeignFirst,
    Stale,
    MissingPartials,
    CancelTimeout,
    CancelRefused,
    Cancel,
    Refused(&'static str, &'static str),
}
fn fake(scenario: Scenario) -> (rest::Rest, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut rest = rest::Rest::new(Account {
        account_id: 42,
        contract_id: 30000001,
        instrument: "EDGEX.BTCUSDCP".into(),
        api_key: "key".into(),
        secret: "secret".into(),
        passphrase: "pass".into(),
    })
    .unwrap();
    rest.base = format!("http://{}", listener.local_addr().unwrap());
    let cancels = Arc::new(AtomicUsize::new(0));
    let count = cancels.clone();
    std::thread::spawn(move || {
        let foreign = scenario == Scenario::Foreign;
        // A poll and a command can open connections concurrently. Read each
        // request independently so a pending GET cannot block a cancel.
        #[derive(Default)]
        struct State {
            client: Option<serde_json::Value>,
            canceled: bool,
            filled: bool,
            reported: bool,
        }
        let state = Arc::new(std::sync::Mutex::new(State::default()));
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        listener.set_nonblocking(true).unwrap();
        while !finished.load(Ordering::SeqCst) {
            let socket = match listener.accept() {
                Ok((socket, _)) => {
                    // macOS hands on the listener's nonblocking mode.
                    socket.set_nonblocking(false).unwrap();
                    socket
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                }
                Err(e) => panic!("{e}"),
            };
            let state = state.clone();
            let count = count.clone();
            let finished = finished.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(socket);
                let mut first = String::new();
                if reader.read_line(&mut first).unwrap() == 0 {
                    return;
                }
                let mut len = 0;
                let mut signed = false;
                for l in reader.by_ref().lines() {
                    let l = l.unwrap().to_lowercase();
                    if l.is_empty() {
                        break;
                    }
                    if let Some(n) = l.strip_prefix("content-length: ") {
                        len = n.parse().unwrap()
                    }
                    signed |= l.starts_with("x-edgex-signature:");
                }
                let mut body = vec![0; len];
                reader.read_exact(&mut body).unwrap();
                let mut state = state.lock().unwrap();
                let n = count.load(Ordering::SeqCst);
                let mut done = false;
                let mut status = "200 OK";
                let reply = if first.contains("getMetaData") {
                    META.to_owned()
                } else {
                    assert!(signed);
                    let data = if first.contains("getActiveOrderPage") {
                        done = match scenario {
                            Scenario::Gateway | Scenario::Lost => false,
                            Scenario::ForeignFirst => n > 0,
                            Scenario::SlowPage => first.contains("offsetData="),
                            _ => n >= 2 || foreign,
                        };
                        let first_page = (scenario == Scenario::SlowPage && !done)
                            || n == 0
                                && matches!(scenario, Scenario::ForeignFirst | Scenario::Paginated)
                                && !first.contains("offsetData=next%2Bpage");
                        if first_page {
                            json!({"dataList":[{"id":"2","contractId": if scenario==Scenario::ForeignFirst {"30000002"} else {"30000001"}}],"nextPageOffsetData":"next+page"})
                        } else {
                            let orders = if foreign {
                                json!([{"id":"2","contractId":"30000002"}])
                            } else if n == 0 {
                                json!([{"id":"1","contractId":"30000001"}])
                            } else {
                                json!([])
                            };
                            json!({"dataList":orders})
                        }
                    } else if first.contains("getOrderByClientOrderId") {
                        let client = state.client.as_ref().unwrap().as_str().unwrap();
                        assert!(first.contains(&format!("clientOrderIdList={client}")));
                        // Only the second shutdown sweep reaches the late create.
                        done = if scenario == Scenario::Lost {
                            n == 4
                        } else {
                            n == 3
                        };
                        if scenario == Scenario::Lost {
                            json!([])
                        } else {
                            json!([{"contractId":"30000001","clientOrderId":client,"status":if n==2 {"OPEN"} else {"CANCELED"}}])
                        }
                    } else if first.contains("cancelAllOrder") {
                        assert_eq!(
                            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["filterContractIdList"],
                            json!(["30000001"])
                        );
                        count.fetch_add(1, Ordering::SeqCst);
                        json!({})
                    } else if first.contains("createOrder") {
                        if scenario == Scenario::MissingPartials && state.client.is_some() {
                            json!({"orderId":"5"})
                        } else if state.client.is_some() {
                            json!(null)
                        } else {
                            state.client = Some(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["clientOrderId"].clone());
                            if scenario == Scenario::Lost {
                                return;
                            }
                            if scenario == Scenario::Delayed {
                                count.fetch_add(1, Ordering::SeqCst);
                                std::thread::sleep(Duration::from_millis(250));
                            }
                            if scenario == Scenario::Gateway {
                                status = "504 Gateway Timeout";
                                json!(null)
                            } else if let Scenario::Refused(http, _) = scenario {
                                status = http;
                                json!(null)
                            } else {
                                json!({"orderId":"3"})
                            }
                        }
                    } else if first.contains("cancelOrderByClientOrderId") {
                        assert_eq!(
                            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["clientOrderIdList"],
                            json!([state.client.as_ref().unwrap()])
                        );
                        state.canceled = true;
                        if scenario == Scenario::CancelTimeout {
                            status = "504 Gateway Timeout";
                        }
                        if scenario == Scenario::CancelRefused {
                            status = "400 Bad Request";
                        }
                        json!({})
                    } else if first.contains("getOrderById")
                        && scenario == Scenario::MissingPartials
                    {
                        let both = first.contains("3%2C5") || first.contains("5%2C3");
                        if both {
                            json!([{"id":"3","contractId":"30000001","status":"PARTIALLY_FILLED","cumFillSize":"0.001","updatedTime":"1700000000001"},
                                {"id":"5","contractId":"30000001","status":"PARTIALLY_FILLED","cumFillSize":"0.001","updatedTime":"1700000000001"}])
                        } else {
                            json!([{"id":"3","contractId":"30000001","status":"OPEN","cumFillSize":"0","updatedTime":"1700000000001"}])
                        }
                    } else if first.contains("getOrderById") && scenario == Scenario::CancelTimeout
                    {
                        state.filled = state.canceled;
                        json!([{"id":"3","contractId":"30000001","status":if state.canceled{"CANCELED"}else{"OPEN"},"cumFillSize":if state.canceled{"0.001"}else{"0"},"updatedTime":"1700000000001"}])
                    } else if first.contains("getOrderById") && scenario == Scenario::Stale {
                        state.filled = true;
                        json!([{"id":"3","contractId":"30000001","status":"PARTIALLY_FILLED","cumFillSize":"0.001","updatedTime":"1700000000001"}])
                    } else if first.contains("getOrderById")
                        && matches!(scenario, Scenario::Cancel | Scenario::CancelRefused)
                    {
                        json!([{"id":"3","contractId":"30000001","status":if state.canceled{"CANCELED"}else{"OPEN"},"cumFillSize":"0","updatedTime":"1700000000001"}])
                    } else if first.contains("getOrderById") {
                        state.filled = true;
                        json!([{"id":"3","contractId":"30000001","status":"FILLED","cumFillSize":"0.001","updatedTime":"1700000000001"}])
                    } else if first.contains("getHistoryOrderFillTransactionPage") {
                        if state.filled && !(state.reported && scenario == Scenario::Stale) {
                            state.reported = true;
                            json!({"dataList":[{"id":"4","orderId":"3","contractId":"30000001","orderSide":"BUY","fillPrice":"45000","fillSize":"0.001","fillFee":"0.018","direction":"MAKER","createdTime":"1700000000000"}]})
                        } else {
                            json!({"dataList":[]})
                        }
                    } else {
                        assert!(first.contains("getAccountAsset"));
                        json!({"positionList":[{"contractId":"30000001","openSize":if state.filled{"0.001"}else{"0"}}],"collateralList":[]})
                    };
                    if status.starts_with("504") {
                        json!({"code":"TIMEOUT"})
                    } else if scenario == Scenario::CancelRefused && status.starts_with("400") {
                        json!({"code":"INVALID_PARAMETER"})
                    } else if let (true, Scenario::Refused(_, code)) = (data.is_null(), scenario) {
                        // Words that name other reasons must not change the class.
                        json!({"code":code,"data":null,"msg":"post only order size over rate limit","errorParam":{}})
                    } else if data.is_null() {
                        json!({"code":"POST_ONLY_WOULD_CROSS"})
                    } else {
                        json!({"code":"SUCCESS","data":data})
                    }
                    .to_string()
                };
                drop(state);
                if scenario == Scenario::SlowPage && done {
                    finished.store(true, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_secs(1));
                }
                if (scenario == Scenario::Fill && reply.contains("POST_ONLY_WOULD_CROSS"))
                    || (scenario == Scenario::CancelTimeout && status.starts_with("504"))
                {
                    // The earlier order fills while this second POST is in flight.
                    std::thread::sleep(Duration::from_millis(1200));
                }
                let _ = write!(
                    reader.get_mut(),
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    reply.len(),
                    reply
                );
                if done {
                    finished.store(true, Ordering::SeqCst);
                }
            });
        }
    });
    (rest, cancels)
}
#[test]
fn refuses_foreign_orders() {
    let (rest, n) = fake(Scenario::Foreign);
    assert!(live::start(rest, "11".repeat(32), 0.1).is_err());
    assert_eq!(n.load(Ordering::SeqCst), 0);
}
/// The HTTP client returns only with the response, so `send_done_ts` stays
/// empty; the response still times the answer.
#[test]
fn a_rest_send_leaves_send_done_ts_empty() {
    let (rest, _) = fake(Scenario::Fill);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    venue.submit(submit("a", 45000.)).unwrap();
    assert_sent_and_answered(&mut venue, "a", WriteTime::Unmeasured);
}
#[test]
fn sweeps_timing_rejects_and_fills() {
    let (rest, n) = fake(Scenario::Fill);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    assert_eq!(n.load(Ordering::SeqCst), 1);
    for (id, price) in [("a", 45000.), ("b", 45000.), ("c", 45000.01)] {
        venue.submit(submit(id, price)).unwrap();
    }
    assert_eq!(
        wait_for_send_timings(&mut venue, 3, WriteTime::Unmeasured),
        vec![("a".into(), true), ("b".into(), true), ("c".into(), false)]
    );
    let mut events = vec![];
    for _ in 0..100 {
        events.extend(venue.poll_with_timing());
        if events.len() >= 4 {
            break;
        }
        venue.check_health().unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(events.len(), 4);
    let filled = events
        .iter()
        .position(|e| matches!(e.event, OrderEvent::Filled { .. }))
        .unwrap();
    let refused = events
        .iter()
        .position(|e| {
            matches!(
                e.event,
                OrderEvent::Rejected {
                    reason: RejectReason::PostOnlyWouldCross(_),
                    ..
                }
            )
        })
        .unwrap();
    assert!(filled < refused, "a slow POST blocked fill reconciliation");
    assert!(
        events
            .iter()
            .any(|e| matches!(e.event, OrderEvent::Accepted { .. }))
    );
    assert!(events.iter().any(|e| matches!(
        e.event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    )));
    assert!(events.iter().any(|e| matches!(
        e.event,
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    )));
    assert!(events.iter().any(|e| matches!(
        e.event,
        OrderEvent::Filled {
            fee_quote: 0.018,
            ..
        }
    ) && e.timing.venue_ts == Some(1700000000000000000)));
    venue.verify_shutdown().unwrap();
    assert_eq!(n.load(Ordering::SeqCst), 2);
}

fn submit(id: &str, price: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 0,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("test"),
        instrument: InstrumentId::from("EDGEX.BTCUSDCP"),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: 0.001,
        post_only: true,
        reference_price: None,
    }
}
#[test]
fn refused_creates_keep_trading_and_unknown_codes_stop() {
    for (http, code, reason) in [
        ("400 Bad Request", "INSUFFICIENT_BALANCE", "venue_error"),
        (
            "400 Bad Request",
            "ORDER_LEAD_TO_POSITION_EXCEED_MAX_SIZE",
            "venue_error",
        ),
        (
            "400 Bad Request",
            "ORDER_LIMIT_PRICE_EXCEED_MAX_BUY_PRICE",
            "venue_error",
        ),
        (
            "400 Bad Request",
            "MARKET_CLOSED_PRICE_OUT_OF_RANGE",
            "venue_error",
        ),
        ("400 Bad Request", "INVALID_PRICE", "invalid_price"),
        ("200 OK", "CREATE_ORDER_RATE_LIMIT_EXCEED", "rate_limited"),
    ] {
        let (rest, _) = fake(Scenario::Refused(http, code));
        let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
        venue.submit(submit("refused", 45000.)).unwrap();
        let mut events = vec![];
        for _ in 0..100 {
            events.extend(venue.poll());
            if !events.is_empty() {
                break;
            }
            venue.check_health().unwrap();
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            matches!(&events[..], [OrderEvent::Rejected { reason: r, .. }] if r.code() == reason),
            "{code}: {events:?}"
        );
        venue.verify_shutdown().unwrap();
    }
    let (rest, _) = fake(Scenario::Refused(
        "400 Bad Request",
        "ORDER_IDEMPOTENT_DATA_CONFLICT",
    ));
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    venue.submit(submit("conflict", 45000.)).unwrap();
    let err = wait_for_fault(&mut venue);
    assert!(err.contains("ORDER_IDEMPOTENT_DATA_CONFLICT"), "{err}");
}

#[test]
fn ambiguous_write_stops_and_sweeps_without_resubmitting() {
    let (rest, n) = fake(Scenario::Lost);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    venue.submit(submit("lost", 45000.)).unwrap();
    for _ in 0..150 {
        if venue.check_health().is_err() {
            let err = venue.verify_shutdown().unwrap_err();
            assert!(
                err.to_string().contains("could not verify shutdown"),
                "{err}"
            );
            assert_eq!(n.load(Ordering::SeqCst), 4);
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("lost response did not stop the session");
}

#[test]
fn gateway_error_tracks_late_create_until_terminal() {
    let (rest, n) = fake(Scenario::Gateway);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    venue.submit(submit("gateway", 45000.)).unwrap();
    let err = wait_for_fault(&mut venue);
    assert!(
        err.contains("504") && !err.contains("could not verify"),
        "{err}"
    );
    assert_eq!(n.load(Ordering::SeqCst), 3);
    assert!(venue.poll_with_timing().is_empty());
}

fn wait_for_fault(venue: &mut crate::worker::WorkerVenue) -> String {
    for _ in 0..250 {
        if venue.check_health().is_err() {
            return venue.verify_shutdown().unwrap_err().to_string();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("worker kept trading")
}

#[test]
fn stale_history_stops_before_reapplying_a_partial_fill() {
    let (rest, _) = fake(Scenario::Stale);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    let mut r = submit("partial", 45000.);
    r.quantity = 0.003;
    venue.submit(r).unwrap();
    assert!(wait_for_fault(&mut venue).contains("history gap"));
    assert_eq!(
        venue
            .poll_with_timing()
            .iter()
            .filter(|e| matches!(e.event, OrderEvent::Filled { .. }))
            .count(),
        1
    );
}

#[test]
fn missing_offsetting_partial_fills_stop_trading_even_when_position_matches() {
    let (rest, _) = fake(Scenario::MissingPartials);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    for (name, side) in [("bid", Side::Buy), ("ask", Side::Sell)] {
        let mut order = submit(name, 45000.);
        order.side = side;
        order.quantity = 0.003;
        venue.submit(order).unwrap();
    }
    assert!(wait_for_fault(&mut venue).contains("fills missing from history"));
}

#[test]
fn a_refused_cancel_stops() {
    let (rest, _) = fake(Scenario::CancelRefused);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    let order = submit("cancel", 45000.);
    venue.submit(order.clone()).unwrap();
    wait_for_send_timings(&mut venue, 1, WriteTime::Unmeasured);
    venue
        .cancel(monte_execution::CancelOrderRequest {
            internal_order_id: order.internal_order_id,
            actor_id: order.actor_id,
            instrument: order.instrument,
            side: order.side,
            timestamp: 0,
            venue_order_id: Some("3".into()),
        })
        .unwrap();
    assert!(wait_for_fault(&mut venue).contains("400"));
}

#[test]
fn cancel_timeout_still_reports_an_observed_partial_fill() {
    let (rest, _) = fake(Scenario::CancelTimeout);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    let mut order = submit("cancel", 45000.);
    order.quantity = 0.003;
    venue.submit(order.clone()).unwrap();
    wait_for_send_timings(&mut venue, 1, WriteTime::Unmeasured);
    venue
        .cancel(monte_execution::CancelOrderRequest {
            internal_order_id: order.internal_order_id,
            actor_id: order.actor_id,
            instrument: order.instrument,
            side: order.side,
            timestamp: 0,
            venue_order_id: Some("3".into()),
        })
        .unwrap();
    assert!(wait_for_fault(&mut venue).contains("504"));
    assert!(
        venue
            .poll_with_timing()
            .iter()
            .any(|e| matches!(e.event, OrderEvent::Filled { .. }))
    );
}

#[test]
fn shutdown_drops_queued_submits() {
    let (rest, n) = fake(Scenario::Delayed);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    venue.submit(submit("first", 45000.)).unwrap();
    for _ in 0..250 {
        if n.load(Ordering::SeqCst) == 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(n.load(Ordering::SeqCst), 2);
    venue.submit(submit("stale", 45000.)).unwrap();
    venue.verify_shutdown().unwrap();
    assert_eq!(
        wait_for_send_timings(&mut venue, 2, WriteTime::Unmeasured),
        vec![("first".into(), true), ("stale".into(), false)]
    );
}

#[tokio::test]
async fn shutdown_deadline_covers_all_pages() {
    let (rest, _) = fake(Scenario::SlowPage);
    let err = rest
        .verify_shutdown(None, Duration::from_millis(650))
        .await
        .unwrap_err();
    assert!(err.contains("cancellation unverified"), "{err}");
}

#[test]
fn startup_checks_every_page_before_sweeping_own_orders() {
    let (rest, n) = fake(Scenario::ForeignFirst);
    assert!(live::start(rest, "11".repeat(32), 0.1).is_err());
    assert_eq!(n.load(Ordering::SeqCst), 1);
    let (rest, n) = fake(Scenario::Paginated);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    assert_eq!(n.load(Ordering::SeqCst), 1);
    venue.verify_shutdown().unwrap();
}

#[test]
fn cancels_by_client_id_and_waits_for_terminal_status() {
    let (rest, _) = fake(Scenario::Cancel);
    let (mut venue, _) = live::start(rest, "11".repeat(32), 0.1).unwrap();
    let order = submit("cancel", 45000.);
    venue.submit(order.clone()).unwrap();
    venue
        .cancel(monte_execution::CancelOrderRequest {
            internal_order_id: order.internal_order_id,
            actor_id: order.actor_id,
            instrument: order.instrument,
            side: order.side,
            timestamp: 0,
            venue_order_id: None,
        })
        .unwrap();
    assert_eq!(
        wait_for_send_timings(&mut venue, 2, WriteTime::Unmeasured).len(),
        2
    );
    for _ in 0..150 {
        if venue.poll_with_timing().iter().any(|e| {
            matches!(e.event, OrderEvent::CancelAccepted { .. })
                && e.timing.venue_ts == Some(1700000000001000000)
        }) {
            venue.verify_shutdown().unwrap();
            return;
        }
        venue.check_health().unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("missing cancel confirmation");
}

/// Local CPU only. Run the two ignored cases separately under callgrind.
fn bench(submit_order: bool) {
    let response: Response = serde_json::from_str(META).unwrap();
    let market = resolve(response.data, &[id("30000001")]).unwrap().remove(0);
    let signer = signing::Signer::new(&market, 42, &"11".repeat(32)).unwrap();
    let rest = rest::Rest::new(Account {
        account_id: 42,
        contract_id: 30000001,
        instrument: market.instrument,
        api_key: "key".into(),
        secret: "secret".into(),
        passphrase: "pass".into(),
    })
    .unwrap();
    let request = submit("bench", 45000.1);
    let count = 1000;
    let start = std::time::Instant::now();
    for n in 0..count {
        let id = (1700000000000000000u64 + n).to_string();
        let req = if submit_order {
            rest.create(&signer.order(&request, id, 1700000000000).unwrap())
                .unwrap()
        } else {
            rest.cancel(Some(&id)).unwrap()
        };
        std::hint::black_box(req);
    }
    eprintln!(
        "{:.2} us/op",
        start.elapsed().as_secs_f64() * 1e6 / count as f64
    );
}

#[test]
#[ignore = "local CPU benchmark"]
fn bench_submit() {
    bench(true);
}

#[test]
#[ignore = "local CPU benchmark"]
fn bench_cancel() {
    bench(false);
}
