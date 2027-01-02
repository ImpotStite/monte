use super::*;
use monte_execution::{CancelOrderRequest, ExecutionVenue, SubmitOrderRequest};
use serde_json::Value;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    thread,
};
use tokio_tungstenite::tungstenite::{Message, accept};

fn account() -> Account {
    Account::new(
        "12".into(),
        "BTC-USD.P".into(),
        "ondoKeyId_test".into(),
        "ondoApiSecret_test".into(),
    )
    .unwrap()
}
#[test]
fn signature_includes_the_query_and_secret_prefix() {
    // Python hmac.digest over the concatenation in Ondo's API key guide.
    assert_eq!(
        account().sign("1700000000000GET/v1/perps/orders?status=open"),
        "69dd5243c803573c315c3c16bd111c5c84334172a63949088f1de2f9ad8a2c42"
    );
}
#[test]
fn startup_submit_fill_cancel_and_disconnect() {
    session(Scenario::Disconnect);
}

#[test]
fn liquidation_refusal_stops_and_sweeps() {
    session(Scenario::Liquidation);
}

#[test]
fn graceful_shutdown_verifies_position() {
    session(Scenario::Clean);
    session(Scenario::WrongPosition);
}

#[test]
fn venue_removal_after_cancel_refusal_expires_after_final_fill() {
    session(Scenario::CancelRefused);
}

#[test]
fn foreign_fill_with_equal_sequence_stops_the_worker() {
    session(Scenario::ForeignFill);
}

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Clean,
    WrongPosition,
    Disconnect,
    Liquidation,
    CancelRefused,
    ForeignFill,
}

fn session(scenario: Scenario) {
    let liquidation = scenario == Scenario::Liquidation;
    let http = TcpListener::bind("127.0.0.1:0").unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut a = account();
    a.rest = format!("http://{}", http.local_addr().unwrap());
    let url = format!("ws://{}", socket.local_addr().unwrap());
    let (events, rx) = std::sync::mpsc::channel();
    let control = events.clone();
    let (release, wait) = std::sync::mpsc::channel();
    let ws = thread::spawn(move || {
        let mut ws = accept(socket.accept().unwrap().0).unwrap();
        for channel in ["login", "fillsPerps", "ordersPerps", "liquidationPerps"] {
            let m: Value = serde_json::from_str(ws.read().unwrap().to_text().unwrap()).unwrap();
            let ack = if channel == "login" {
                assert_eq!(m["op"], "login");
                json!({"type":"loggedIn"})
            } else {
                assert_eq!(m["channel"], channel);
                json!({"type":"subscribed","channel":channel})
            };
            ws.send(Message::text(ack.to_string())).unwrap();
        }
        loop {
            let msg: Value = rx.recv_timeout(Duration::from_secs(8)).unwrap();
            if msg.is_null() {
                let _ = ws.close(None);
                break;
            }
            ws.send(Message::text(msg.to_string())).unwrap();
        }
    });
    let server = thread::spawn(move || {
        let mut sweeps = 0;
        let mut posts = 0;
        'requests: loop {
            let mut cursor = None;
            let (mut stream, _) = http.accept().unwrap();
            let mut r = BufReader::new(&stream);
            let mut line = String::new();
            if r.read_line(&mut line).unwrap() == 0 {
                continue;
            }
            let mut len = 0;
            let mut signed = false;
            loop {
                let mut h = String::new();
                if r.read_line(&mut h).unwrap() == 0 {
                    continue 'requests;
                }
                if h == "\r\n" {
                    break;
                }
                if let Some(v) = h.strip_prefix("content-length: ") {
                    len = v.trim().parse().unwrap()
                }
                signed |= h.starts_with("ondo-sign: ");
            }
            let mut body = vec![0; len];
            r.read_exact(&mut body).unwrap();
            if !line.starts_with("GET /v1/markets ") {
                assert!(signed)
            }
            let order = json!({"market":"BTC-USD.P","orderId":"a","createdAt":"2026-01-01T00:00:00Z","filledSize":"0","status":"open"});
            let mut success = true;
            let mut code = "post_only_has_match";
            let result = match line
                .split_whitespace()
                .take(2)
                .collect::<Vec<_>>()
                .as_slice()
            {
                ["GET", "/v1/markets"] => {
                    json!({"perps":{"tradingPairs":[{"market":"BTC-USD.P","quoteIncrement":"1","baseIncrement":"0.0001","tradingState":"TRADING"}]}})
                }
                ["GET", "/v1/account"] => json!({"accountID":"12"}),
                ["GET", "/v1/perps/orders?status=open"] if sweeps == 0 => {
                    cursor = Some("page==");
                    json!([])
                }
                ["GET", "/v1/perps/orders?status=open&cursor=page%3D%3D"] => json!([order]),
                [
                    "GET",
                    "/v1/perps/twap/orders/running" | "/v1/perps/stop_order",
                ] => json!([]),
                ["GET", "/v1/perps/balance"] => {
                    json!({"walletBalance":"150","availableMargin":"99","underLiquidation":false})
                }
                ["GET", "/v1/perps/positions"]
                    if sweeps == 2 && !liquidation && scenario != Scenario::WrongPosition =>
                {
                    json!([{"market":"BTC-USD.P","direction":"long","netQuantity":"0.0015"}])
                }
                [
                    "GET",
                    "/v1/perps/orders?status=open" | "/v1/perps/positions",
                ] => json!([]),
                ["DELETE", "/v1/perps/orders?market=BTC-USD.P"] => {
                    sweeps += 1;
                    Value::Null
                }
                ["POST", "/v1/perps/orders"] => {
                    posts += 1;
                    let v: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(v["postOnly"], true);
                    if liquidation {
                        assert_eq!(posts, 1);
                        code = "account_in_liquidation";
                    }
                    if posts == 1 {
                        success = false;
                        Value::Null
                    } else {
                        events.send(json!({"type":"update","channel":"fillsPerps","sequence":1,"data":[{"orderId":"a","market":"BTC-USD.P","side":"buy","id":"fill","price":"45000","size":"0.001","fee":"0.009","time":"2026-01-01T00:00:01Z","isMaker":true}]})).unwrap();
                        order
                    }
                }
                ["DELETE", "/v1/perps/orders/a"] => {
                    let mut canceled = order;
                    canceled["status"] = json!("canceled");
                    canceled["filledSize"] = json!("0.0015");
                    canceled["canceledAt"] = json!("2026-01-01T00:00:02Z");
                    // A private fill must reach the strategy before HTTP unblocks.
                    events.send(fill(2)).unwrap();
                    wait.recv_timeout(Duration::from_secs(3)).unwrap();
                    if scenario == Scenario::CancelRefused {
                        success = false;
                        code = "order_not_found";
                        Value::Null
                    } else {
                        canceled
                    }
                }
                _ => panic!("{line}"),
            };
            let body = json!({"success":success,"result":result,"error_code":code,"pageInfo":{"nextCursor":cursor}})
                .to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            if sweeps == 2 && line.starts_with("GET /v1/perps/positions ") {
                break;
            }
        }
    });
    let instrument: InstrumentId = "ONDO.BTCUSDP".into();
    let balances = a.balances().unwrap();
    assert_eq!(balances[0].kind, "deposited collateral");
    assert_eq!(balances[0].amount, "150");
    assert_eq!(balances.last().unwrap().kind, "position");
    let recording = crate::events::recording::Recording::start();
    let (mut venue, def) = start(a, instrument.clone(), 1., url).unwrap();
    assert_eq!(def.instrument, "ONDO.BTCUSDP");
    for (id, price) in [("offgrid", 45000.5), ("cross", 45000.), ("rest", 45000.)] {
        venue
            .submit(SubmitOrderRequest {
                timestamp: now_timestamp_ns(),
                internal_order_id: id.into(),
                actor_id: "test".into(),
                instrument: instrument.clone(),
                side: Side::Buy,
                order_type: monte_core::OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price,
                quantity: 0.002,
                post_only: true,
                reference_price: None,
            })
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    if liquidation {
        while venue.check_health().is_ok() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            venue
                .verify_shutdown()
                .unwrap_err()
                .to_string()
                .contains("liquidation")
        );
        control.send(Value::Null).unwrap();
        ws.join().unwrap();
        server.join().unwrap();
        return;
    }
    let mut responses = vec![];
    while responses.len() < 4 {
        assert!(Instant::now() < deadline);
        responses.extend(venue.poll_with_timing());
        thread::sleep(Duration::from_millis(2));
    }
    assert!(matches!(
        responses[0].event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    assert!(matches!(
        responses[1].event,
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
    assert!(matches!(responses[2].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        responses[3].event,
        OrderEvent::Filled {
            fee_quote: 0.009,
            ..
        }
    ));
    assert!(responses[3].timing.venue_ts.is_some());
    venue
        .cancel(CancelOrderRequest {
            timestamp: 2,
            internal_order_id: "rest".into(),
            venue_order_id: Some("a".into()),
            actor_id: "test".into(),
            instrument,
            side: Side::Buy,
        })
        .unwrap();
    while responses.len() < 5 {
        assert!(Instant::now() < deadline);
        responses.extend(venue.poll_with_timing());
        thread::sleep(Duration::from_millis(2));
    }
    assert!(matches!(responses[4].event, OrderEvent::Filled { .. }));
    release.send(()).unwrap();
    // Queue a local rejection behind the cancel as a barrier. The cancel
    // response must already be processed before the final fill is sent.
    venue
        .submit(SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: "stale".into(),
            actor_id: "test".into(),
            instrument: "ONDO.BTCUSDP".into(),
            side: Side::Buy,
            order_type: monte_core::OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 45000.,
            quantity: 0.002,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    let refused = scenario == Scenario::CancelRefused;
    let barrier = if refused { 6 } else { 5 };
    while responses.len() <= barrier {
        assert!(Instant::now() < deadline);
        responses.extend(venue.poll_with_timing());
        thread::sleep(Duration::from_millis(2));
    }
    assert!(matches!(
        responses[barrier].event,
        OrderEvent::Rejected {
            reason: RejectReason::NotSent(_),
            ..
        }
    ));
    if refused {
        assert!(matches!(
            responses[5].event,
            OrderEvent::CancelRejected { .. }
        ));
        control
            .send(
                json!({"type":"update","channel":"ordersPerps","sequence":1,"data":[{
                    "market":"BTC-USD.P","orderId":"a","createdAt":"2026-01-01T00:00:00Z",
                    "filledSize":"0.0015","status":"canceled","cancelReason":"cancelByAdmin",
                    "canceledAt":"2026-01-01T00:00:03Z"
                }]}),
            )
            .unwrap();
    }
    control.send(fill(3)).unwrap();
    while responses.len() < barrier + 3 {
        assert!(Instant::now() < deadline);
        responses.extend(venue.poll_with_timing());
        thread::sleep(Duration::from_millis(2));
    }
    assert!(matches!(
        responses[barrier + 1].event,
        OrderEvent::Filled { .. }
    ));
    let terminal = &responses[barrier + 2].event;
    if refused {
        assert!(matches!(terminal, OrderEvent::Expired { .. }));
    } else {
        assert!(matches!(terminal, OrderEvent::CancelAccepted { .. }));
    }
    if scenario == Scenario::Disconnect {
        control.send(Value::Null).unwrap();
    }
    if scenario == Scenario::ForeignFill {
        let mut foreign = fill(3);
        foreign["data"][0]["market"] = json!("ETH-USD.P");
        control.send(foreign).unwrap();
    }
    if matches!(scenario, Scenario::Disconnect | Scenario::ForeignFill) {
        while venue.check_health().is_ok() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(2));
        }
    }
    let timings = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timings.len(), 5);
    assert!(timings[0].timing.send_start_ts.is_none());
    assert!(
        timings[1..4]
            .iter()
            .all(|t| t.timing.send_start_ts.is_some())
    );
    assert!(timings.iter().all(|t| match t.timing.send_start_ts {
        Some(started) => t.timing.worker_receive_ts.unwrap() <= started,
        None => t.timing.worker_receive_ts.is_none(),
    }));
    assert!(timings.iter().all(|t| t.timing.send_done_ts.is_none()));
    let result = venue.verify_shutdown();
    match scenario {
        Scenario::Clean | Scenario::CancelRefused => result.unwrap(),
        Scenario::ForeignFill => assert!(result.unwrap_err().to_string().contains("foreign")),
        Scenario::WrongPosition => {
            assert!(result.unwrap_err().to_string().contains("unreconciled"))
        }
        Scenario::Disconnect => assert!(!result.unwrap_err().to_string().contains("unreconciled")),
        Scenario::Liquidation => unreachable!(),
    }
    // The account shows no open orders, so only the position is in doubt.
    let logged = recording.take();
    let logged: Vec<_> = logged.iter().map(|event| event["event"].as_str()).collect();
    if scenario == Scenario::WrongPosition {
        assert_eq!(logged, ["strategy.position.unconfirmed"]);
    } else {
        assert!(logged.is_empty(), "{logged:?}");
    }
    if scenario != Scenario::Disconnect {
        control.send(Value::Null).unwrap();
    }
    drop(venue);
    ws.join().unwrap();
    server.join().unwrap();
}

fn fill(sequence: u64) -> Value {
    json!({"type":"update","channel":"fillsPerps","sequence":sequence,"data":[
        {"orderId":"a","market":"BTC-USD.P","side":"buy","id":sequence.to_string(),
        "price":"45000","size":"0.00025","fee":"0.001","time":"2026-01-01T00:00:02Z","isMaker":true}
    ]})
}

#[test]
fn refusal_codes_take_precedence_over_message_text() {
    assert_eq!(
        rejection("order_already_fully_filled", "").unwrap(),
        RejectReason::OrderAlreadyFilled
    );
    assert!(matches!(
        rejection("insufficient_margin", "invalid size").unwrap(),
        RejectReason::VenueError(_)
    ));
    assert!(matches!(
        rejection("post_only_has_match", "").unwrap(),
        RejectReason::PostOnlyWouldCross(_)
    ));
}

#[test]
fn outstanding_triggers_prevent_startup() {
    for path in ["/v1/perps/twap/orders/running", "/v1/perps/stop_order"] {
        let http = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut a = account();
        a.rest = format!("http://{}", http.local_addr().unwrap());
        let server = thread::spawn(move || {
            loop {
                let (mut stream, _) = http.accept().unwrap();
                let mut reader = BufReader::new(&stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let found = line.split_whitespace().nth(1) == Some(path);
                while !line.ends_with("\r\n\r\n") {
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                }
                let result = if found {
                    json!([{"market":"BTC-USD.P"}])
                } else {
                    json!([])
                };
                let body = json!({"success":true, "result":result}).to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
                if found {
                    break;
                }
            }
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(
            rt.block_on(a.verify_no_triggers())
                .unwrap_err()
                .contains(path)
        );
        server.join().unwrap();
    }
}

#[test]
fn closed_queue_skips_batched_cancels_and_buffered_submits() {
    let (tx, mut rx) = mpsc::channel(1);
    let cancel = CancelOrderRequest {
        timestamp: 2,
        internal_order_id: "rest".into(),
        venue_order_id: Some("a".into()),
        actor_id: "test".into(),
        instrument: "ONDO.BTCUSDP".into(),
        side: Side::Buy,
    };
    let mut cancels = std::collections::VecDeque::from([(cancel, 1)]);
    tx.try_send(WorkerCommand::Submit(SubmitOrderRequest {
        timestamp: now_timestamp_ns(),
        internal_order_id: "queued".into(),
        actor_id: "test".into(),
        instrument: "ONDO.BTCUSDP".into(),
        side: Side::Buy,
        order_type: monte_core::OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 45000.,
        quantity: 0.002,
        post_only: true,
        reference_price: None,
    }))
    .unwrap();
    drop(tx);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    assert!(rt.block_on(next_command(&mut rx, &mut cancels)).is_none());
    assert_eq!(cancels.len(), 1);
    cancels.clear();
    assert!(rt.block_on(next_command(&mut rx, &mut cancels)).is_none());
    assert!(matches!(rx.try_recv(), Ok(WorkerCommand::Submit(_))));
}

/// A cancel-all's cancels go out one at a time, each with the moment the
/// worker took the cancel-all; a new command is stamped when it is taken.
#[test]
fn next_command_says_when_the_worker_took_it() {
    let cancel = |id: &str| CancelOrderRequest {
        timestamp: 2,
        internal_order_id: id.into(),
        venue_order_id: Some("a".into()),
        actor_id: "test".into(),
        instrument: "ONDO.BTCUSDP".into(),
        side: Side::Buy,
    };
    let (tx, mut rx) = mpsc::channel(1);
    tx.try_send(WorkerCommand::Cancel(cancel("new"))).unwrap();
    let mut cancels = [(cancel("a"), 1), (cancel("b"), 1)].into();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let before = now_timestamp_ns();
    let mut next = || {
        let (command, received) = rt.block_on(next_command(&mut rx, &mut cancels)).unwrap();
        (command.internal_order_ids()[0].to_string(), received)
    };
    assert_eq!(next(), ("a".to_owned(), 1));
    assert_eq!(next(), ("b".to_owned(), 1));
    let (id, received) = next();
    assert_eq!(id, "new");
    assert!(received >= before && received <= now_timestamp_ns());
}
