use super::live::{
    LighterKeyMode, LighterLiveConfig, RecoveryLimits, Rest, connect_lighter_live_venue,
    spawn_live_venue_with,
};
use super::orders::recovery::Recovery;
use super::orders::{
    CancelAction, ClientIndex, LighterOrders, MAX_BATCH, OutgoingBatch, SendReply,
};
use super::signing::LighterSigner;
use super::signing::tests::{TEST_KEY, TEST_PUBLIC_KEY};
use super::tx::TxContext;
use super::units::MarketUnits;
use super::units::tests::mon;
use crate::recovery::{Action, Reply, Step};
use crate::worker::{VenueEvent, now_timestamp_ns, wait_for_events};
use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectKind, RejectReason,
    SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const ACCOUNT: i64 = 12345;
const API_KEY: u8 = 4;
const MARKET: i64 = 91;
/// 2026-09-21.
const NOW: Timestamp = 1_790_000_000_000_000_000;
const CONTEXT: TxContext = TxContext {
    chain_id: 304,
    account_index: ACCOUNT,
    api_key_index: API_KEY,
};

fn instrument() -> InstrumentId {
    InstrumentId::from("LIGHTER.MONUSDCP")
}

fn orders() -> LighterOrders {
    let mut orders = LighterOrders::new(
        instrument(),
        MarketUnits::new(&mon()).unwrap(),
        LighterSigner::new(TEST_KEY).unwrap(),
        CONTEXT,
        NOW,
    );
    orders.set_next_nonce(40);
    orders
}

/// The client order index of the `n`th order a state made at `NOW` issues.
fn index(n: i64) -> ClientIndex {
    (NOW / 1_000_000) as i64 * 100 + n - 1
}

fn submit(id: &str, side: Side, price: f64, quantity: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: NOW,
        internal_order_id: id.into(),
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument(),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only: true,
        reference_price: None,
    }
}

fn ioc(id: &str, side: Side, price: f64, quantity: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        time_in_force: TimeInForce::Ioc,
        post_only: false,
        ..submit(id, side, price, quantity)
    }
}

fn cancel(id: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: NOW,
        internal_order_id: id.into(),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument(),
        side: Side::Buy,
    }
}

/// Each transaction of `batch`: its type and parsed `tx_info`.
fn txs(batch: &OutgoingBatch) -> Vec<(u8, Value)> {
    batch
        .txs
        .iter()
        .map(|tx| (tx.tx_type, serde_json::from_str(&tx.tx_info).unwrap()))
        .collect()
}

fn take(orders: &mut LighterOrders) -> OutgoingBatch {
    orders.take_batch(NOW).unwrap().expect("a batch")
}

fn accepted(batch: &OutgoingBatch) -> SendReply {
    SendReply::Accepted(json!({
        "code": 200,
        "tx_hash": batch.txs.iter().map(|tx| tx.hash.clone()).collect::<Vec<_>>(),
    }))
}

/// Send `batch` and have the API server take it.
fn send(orders: &mut LighterOrders, batch: &OutgoingBatch) {
    assert_eq!(
        plain(orders.on_send_reply(accepted(batch), NOW).unwrap()),
        vec![]
    );
}

fn order_json(
    index: ClientIndex,
    order_index: i64,
    status: &str,
    initial: &str,
    filled: &str,
) -> Value {
    json!({
        "order_index": order_index, "client_order_index": index, "market_index": MARKET,
        "owner_account_index": ACCOUNT, "initial_base_amount": initial,
        "filled_base_amount": filled, "remaining_base_amount": "0.0", "price": "0.00980",
        "is_ask": false, "status": status, "time_in_force": "post-only",
        "transaction_time": 1_790_000_000_500_000u64,
    })
}

fn update(order: Value) -> Value {
    json!({"type": "update/account_orders", "channel": format!("account_orders:{MARKET}"),
           "account": ACCOUNT, "orders": {MARKET.to_string(): [order]}})
}

fn trade_json(
    id: i64,
    index: ClientIndex,
    order_index: i64,
    side: Side,
    size: &str,
    maker: bool,
) -> Value {
    trade_json_at(
        id,
        index,
        order_index,
        side,
        size,
        maker,
        1_790_000_000_400u64,
    )
}

fn trade_json_at(
    id: i64,
    index: ClientIndex,
    order_index: i64,
    side: Side,
    size: &str,
    maker: bool,
    timestamp_ms: u64,
) -> Value {
    let (bid_account, ask_account, bid_client, ask_client) = match side {
        Side::Buy => (ACCOUNT, 999, index, 7),
        Side::Sell => (999, ACCOUNT, 7, index),
    };
    let (bid_id, ask_id) = match side {
        Side::Buy => (order_index, 1),
        Side::Sell => (1, order_index),
    };
    // We are the maker when the maker's side is ours.
    let is_maker_ask = (side == Side::Sell) == maker;
    json!({
        "trade_id": id, "type": "trade", "market_id": MARKET, "size": size, "price": "0.00980",
        "ask_id": ask_id, "bid_id": bid_id, "ask_client_id": ask_client, "bid_client_id": bid_client,
        "ask_account_id": ask_account, "bid_account_id": bid_account, "is_maker_ask": is_maker_ask,
        "timestamp": timestamp_ms, "maker_fee": 40, "taker_fee": 280,
    })
}

fn trades(trades: Vec<Value>) -> Value {
    json!({"type": "update/account_all_trades", "channel": format!("account_all_trades:{ACCOUNT}"),
           "trades": {MARKET.to_string(): trades}})
}

fn tx_outcome(hash: &str, status: i64, error: &str) -> Value {
    json!({"type": "update/account_tx", "channel": format!("account_tx:{ACCOUNT}"),
           "txs": [{"hash": hash, "status": status,
                    "event_info": json!({"ae": error}).to_string()}]})
}

fn events(orders: &mut LighterOrders, message: Value) -> Vec<OrderEvent> {
    plain(orders.on_message(&message, NOW).unwrap())
}

/// The events of `message`, each with its venue time, if any.
fn venue_events(orders: &mut LighterOrders, message: Value) -> Vec<VenueEvent> {
    orders.on_message(&message, NOW).unwrap()
}

fn plain(events: Vec<VenueEvent>) -> Vec<OrderEvent> {
    events.into_iter().map(|event| event.event).collect()
}

/// Submit `id` for 2500 MON at 0.0098, send it, and have the venue rest it
/// as order index `order_index`.
fn resting(orders: &mut LighterOrders, id: &str, order_index: i64) -> ClientIndex {
    orders
        .submit(&submit(id, Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch = take(orders);
    send(orders, &batch);
    let placed: Value = serde_json::from_str(&batch.txs[0].tx_info).unwrap();
    let index = placed["ClientOrderIndex"].as_i64().unwrap();
    let acknowledged = events(
        orders,
        update(order_json(index, order_index, "open", "2500.0", "0.0")),
    );
    assert!(matches!(
        acknowledged.as_slice(),
        [OrderEvent::Accepted { .. }]
    ));
    index
}

fn rejected(id: &str, reason: RejectReason) -> OrderEvent {
    OrderEvent::Rejected {
        timestamp: NOW,
        internal_order_id: id.into(),
        reason,
        transaction_hash: None,
    }
}

const VENUE_TIME: Timestamp = 1_790_000_000_500_000_000;

/// A post-only order is one CreateOrder: our client order index, integer
/// price and size, post-only, expiring in 28 days, under the key's next
/// nonce. The venue's update accepts it, a trade fills it, and the update
/// that it filled ends it once the trade has counted.
/// An order update carries its `transaction_time` as the venue's time, and a
/// trade its `timestamp`; one without its time is stamped on our clock, with
/// no venue time, rather than at the epoch or on our clock passed off as the
/// venue's.
#[test]
fn venue_times_come_from_the_venues_messages_or_none() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    send(&mut orders, &batch);
    let placed: Value = serde_json::from_str(&batch.txs[0].tx_info).unwrap();
    let index = placed["ClientOrderIndex"].as_i64().unwrap();
    let open = venue_events(
        &mut orders,
        update(order_json(index, 77, "open", "2500.0", "0.0")),
    );
    assert!(matches!(
        open.as_slice(),
        [VenueEvent { event: OrderEvent::Accepted { timestamp, .. }, venue_ts, .. }]
            if *timestamp == 1_790_000_000_500_000_000 && *venue_ts == Some(*timestamp)
    ));
    let mut trade = trade_json(1, index, 77, Side::Buy, "500.0", true);
    trade.as_object_mut().unwrap().remove("timestamp");
    let filled = venue_events(&mut orders, trades(vec![trade]));
    assert!(matches!(
        filled.as_slice(),
        [VenueEvent { event: OrderEvent::Filled { timestamp, .. }, venue_ts: None, .. }]
            if *timestamp == NOW
    ));
    let mut cancelled = order_json(index, 77, "canceled", "2500.0", "500.0");
    cancelled
        .as_object_mut()
        .unwrap()
        .remove("transaction_time");
    let ended = venue_events(&mut orders, update(cancelled));
    assert!(matches!(
        ended.as_slice(),
        [VenueEvent { event: OrderEvent::Expired { timestamp, .. }, venue_ts: None, .. }]
            if *timestamp == NOW
    ));
}

#[test]
fn an_order_goes_out_rests_fills_and_ends() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    let sent = txs(&batch);
    assert_eq!(sent.len(), 1);
    let (tx_type, info) = &sent[0];
    assert_eq!(*tx_type, 14);
    assert_eq!(info["AccountIndex"], ACCOUNT);
    assert_eq!(info["ApiKeyIndex"], API_KEY);
    assert_eq!(info["MarketIndex"], MARKET);
    assert_eq!(info["ClientOrderIndex"], index(1));
    assert_eq!(info["BaseAmount"], 25_000);
    assert_eq!(info["Price"], 980);
    assert_eq!(info["IsAsk"], 0);
    assert_eq!(info["TimeInForce"], 2);
    assert_eq!(info["Nonce"], 40);
    let now_ms = (NOW / 1_000_000) as i64;
    assert_eq!(info["OrderExpiry"], now_ms + 28 * 24 * 3_600_000);
    assert_eq!(info["ExpiredAt"], now_ms + 599_000);
    assert_eq!(batch.request().0, "sendTx");
    send(&mut orders, &batch);
    // The next batch takes the next nonce.
    orders
        .submit(&submit("o2", Side::Sell, 0.0099, 2500.0), NOW)
        .unwrap();
    let second = take(&mut orders);
    assert_eq!(txs(&second)[0].1["Nonce"], 41);
    send(&mut orders, &second);

    assert_eq!(
        events(
            &mut orders,
            update(order_json(
                index(1),
                281_474_976_710_700,
                "open",
                "2500.0",
                "0.0"
            ))
        ),
        vec![OrderEvent::Accepted {
            timestamp: VENUE_TIME,
            internal_order_id: "o1".into(),
            venue_order_id: "281474976710700".into(),
            transaction_hash: None,
        }]
    );
    let filled = events(
        &mut orders,
        trades(vec![trade_json(
            5,
            index(1),
            281_474_976_710_700,
            Side::Buy,
            "1000.0",
            true,
        )]),
    );
    let [
        OrderEvent::Filled {
            quantity,
            price,
            liquidity,
            fee_quote,
            fill_id,
            side,
            ..
        },
    ] = filled.as_slice()
    else {
        panic!("{filled:?}");
    };
    assert_eq!((*quantity, *price, *side), (1000.0, 0.0098, Side::Buy));
    assert_eq!(*liquidity, FillLiquidity::Passive);
    assert_eq!(fill_id, "5");
    // The maker rate, 40 millionths, of 9.8 USDC.
    assert!((fee_quote - 0.000392).abs() < 1e-12, "{fee_quote}");
    assert_eq!(orders.position(), 10_000);
    // The same trade read again counts once.
    assert_eq!(
        events(
            &mut orders,
            trades(vec![trade_json(
                5,
                index(1),
                281_474_976_710_700,
                Side::Buy,
                "1000.0",
                true
            )])
        ),
        vec![]
    );
    // Filled in all, and its update says so: no further event.
    events(
        &mut orders,
        trades(vec![trade_json(
            6,
            index(1),
            281_474_976_710_700,
            Side::Buy,
            "1500.0",
            false,
        )]),
    );
    assert_eq!(
        events(
            &mut orders,
            update(order_json(
                index(1),
                281_474_976_710_700,
                "filled",
                "2500.0",
                "2500.0"
            ))
        ),
        vec![]
    );
    assert_eq!(orders.position(), 25_000);
    assert_eq!(orders.open_orders(), vec![index(2)]);
}

/// A cancel names the order by client order index and may go out before
/// the venue acknowledges it: the key's transactions run in nonce order. In
/// one batch, cancels of orders already sent go before new placements, while
/// a cancel of an unsent queued order short-circuits locally without going on
/// the wire.
#[test]
fn cancels_go_out_by_client_order_index_in_nonce_order() {
    let mut orders = orders();
    let first = resting(&mut orders, "o1", 281_474_976_710_700);
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    // Cancelling an unsent order removes it locally without sending anything.
    assert_eq!(orders.cancel(&cancel("o2")), CancelAction::CancelledLocally);
    assert!(matches!(
        orders.cancel(&cancel("o2")),
        CancelAction::Refused(RejectReason::OrderNotLive(_))
    ));
    orders
        .submit(&submit("o3", Side::Buy, 0.0096, 2500.0), NOW)
        .unwrap();
    assert_eq!(orders.cancel(&cancel("o1")), CancelAction::Queued);
    assert_eq!(orders.cancel(&cancel("o1")), CancelAction::Deferred);
    let batch = take(&mut orders);
    assert_eq!(batch.request().0, "sendTxBatch");
    let sent = txs(&batch);
    let kinds: Vec<(u8, i64, i64)> = sent
        .iter()
        .map(|(kind, info)| {
            let index = info["Index"]
                .as_i64()
                .or(info["ClientOrderIndex"].as_i64())
                .unwrap();
            (*kind, index, info["Nonce"].as_i64().unwrap())
        })
        .collect();
    assert_eq!(kinds, vec![(15, first, 41), (14, index(3), 42)]);
    send(&mut orders, &batch);
    // The cancelled order's update ends it as cancelled.
    assert_eq!(
        events(
            &mut orders,
            update(order_json(
                first,
                281_474_976_710_700,
                "canceled",
                "2500.0",
                "0.0"
            ))
        ),
        vec![OrderEvent::CancelAccepted {
            timestamp: VENUE_TIME,
            internal_order_id: "o1".into(),
            transaction_hash: None,
        }]
    );
    let ended = events(
        &mut orders,
        update(order_json(
            index(3),
            281_474_976_710_701,
            "canceled",
            "2500.0",
            "0.0",
        )),
    );
    assert!(
        matches!(
            ended.as_slice(),
            [OrderEvent::Accepted { .. }, OrderEvent::Expired { .. }]
        ),
        "{ended:?}"
    );
    assert!(!orders.has_open_orders());
    assert!(matches!(
        orders.cancel(&cancel("o1")),
        CancelAction::Refused(RejectReason::OrderNotLive(_))
    ));
}

/// The strategy's cancel-all goes as one `CancelAllOrders` for the market for
/// already-sent orders, while unsent orders are cancelled locally without
/// hitting the wire. Lighter reports each resting order it removes as
/// `canceled` (as on mainnet), which ends each as `CancelAccepted`.
#[test]
fn a_cancel_all_goes_as_one_transaction_and_each_order_reports_its_cancel() {
    let mut orders = orders();
    let first = resting(&mut orders, "o1", 281_474_976_710_700);
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    let immediate = orders.cancel_all(&[cancel("o1"), cancel("o2"), cancel("gone")], NOW);
    assert!(
        matches!(
            immediate.as_slice(),
            [
                OrderEvent::CancelAccepted { internal_order_id: cancelled, .. },
                OrderEvent::CancelRejected { internal_order_id: refused, reason: RejectReason::OrderNotLive(_), .. }
            ] if cancelled.as_str() == "o2" && refused.as_str() == "gone"
        ),
        "{immediate:?}"
    );
    let batch = take(&mut orders);
    let sent = txs(&batch);
    let kinds: Vec<u8> = sent.iter().map(|(kind, _)| *kind).collect();
    assert_eq!(kinds, vec![16], "only cancel-all; unsent o2 was not sent");
    assert_eq!(sent[0].1["Nonce"], 41);
    // Nothing else is queued: no cancel of either order of its own.
    send(&mut orders, &batch);
    assert!(orders.take_batch(NOW).unwrap().is_none());
    assert_eq!(
        events(
            &mut orders,
            update(order_json(
                first,
                281_474_976_710_700,
                "canceled",
                "2500.0",
                "0.0"
            ))
        ),
        vec![OrderEvent::CancelAccepted {
            timestamp: VENUE_TIME,
            internal_order_id: "o1".into(),
            transaction_hash: None,
        }]
    );
    assert!(!orders.has_open_orders());

    // A cancel-all covering only unsent orders sends nothing to the wire.
    orders
        .submit(&submit("o3", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    let immediate = orders.cancel_all(&[cancel("o3")], NOW);
    assert!(matches!(
        immediate.as_slice(),
        [OrderEvent::CancelAccepted { internal_order_id, .. }] if internal_order_id.as_str() == "o3"
    ));
    assert!(!orders.has_queued_requests());
    assert!(orders.take_batch(NOW).unwrap().is_none());
    assert!(!orders.has_open_orders());
}

/// A refused cancel-all leaves each order it covered resting, its cancel
/// rejected, so the strategy can cancel it again.
#[test]
fn a_refused_cancel_all_rejects_each_cancel_it_covered() {
    let mut orders = orders();
    resting(&mut orders, "o1", 281_474_976_710_700);
    resting(&mut orders, "o2", 281_474_976_710_701);
    assert!(
        orders
            .cancel_all(&[cancel("o1"), cancel("o2")], NOW)
            .is_empty()
    );
    let batch = take(&mut orders);
    assert_eq!(txs(&batch).len(), 1);
    let mut events = plain(
        orders
            .on_send_reply(
                SendReply::Refused {
                    code: Some(23000),
                    message: "too many requests".to_owned(),
                },
                NOW,
            )
            .unwrap(),
    );
    events.sort_by_key(|event| format!("{event:?}"));
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::CancelRejected { internal_order_id: a, .. }, OrderEvent::CancelRejected { internal_order_id: b, .. }]
                if a.as_str() == "o1" && b.as_str() == "o2"
        ),
        "{events:?}"
    );
    assert_eq!(orders.cancel(&cancel("o1")), CancelAction::Queued);
}

/// One batch carries at most 50 transactions; the rest wait for the next,
/// which can go only once the first has its reply.
#[test]
fn a_batch_carries_at_most_fifty_and_one_is_in_flight() {
    let mut orders = orders();
    for n in 0..60 {
        orders
            .submit(&submit(&format!("o{n}"), Side::Buy, 0.0098, 2500.0), NOW)
            .unwrap();
    }
    let first = take(&mut orders);
    assert_eq!(first.txs.len(), MAX_BATCH);
    assert!(!orders.can_send());
    assert!(orders.take_batch(NOW).unwrap().is_none());
    send(&mut orders, &first);
    let second = take(&mut orders);
    assert_eq!(second.txs.len(), 10);
    assert_eq!(txs(&second)[0].1["Nonce"], 40 + MAX_BATCH as i64);
}

/// A batch the API server refuses consumed no nonce: its placements are
/// rejected, its cancels rolled back, and the next batch reuses the nonce.
/// A nonce refusal leaves the nonce to be read again.
#[test]
fn a_refused_batch_rejects_its_orders_and_gives_back_its_nonces() {
    let mut orders = orders();
    let first = resting(&mut orders, "o1", 281_474_976_710_700);
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    orders.cancel(&cancel("o1"));
    let batch = take(&mut orders);
    let refused = plain(
        orders
            .on_send_reply(
                SendReply::Refused {
                    code: Some(21739),
                    message: "not enough margin to create the order".into(),
                },
                NOW,
            )
            .unwrap(),
    );
    assert_eq!(refused.len(), 2);
    assert!(
        matches!(&refused[0], OrderEvent::CancelRejected { internal_order_id, reason: RejectReason::BatchRolledBack, .. } if internal_order_id.as_str() == "o1"),
        "{refused:?}"
    );
    assert!(
        matches!(&refused[1], OrderEvent::Rejected { internal_order_id, reason: RejectReason::VenueError(text), .. } if internal_order_id.as_str() == "o2" && text.contains("21739"))
    );
    drop(batch);
    // o1 still rests, and can be cancelled again under the same nonce.
    assert_eq!(orders.cancel(&cancel("o1")), CancelAction::Queued);
    let again = take(&mut orders);
    assert_eq!(txs(&again)[0].1["Index"], first);
    assert_eq!(txs(&again)[0].1["Nonce"], 41);
    let refused = plain(
        orders
            .on_send_reply(
                SendReply::Refused {
                    code: Some(21104),
                    message: "invalid nonce".into(),
                },
                NOW,
            )
            .unwrap(),
    );
    assert!(matches!(
        &refused[0],
        OrderEvent::CancelRejected {
            reason: RejectReason::NotSent(_),
            ..
        }
    ));
    assert!(orders.needs_nonce());
    orders.cancel(&cancel("o1"));
    assert!(!orders.can_send());
    orders.set_next_nonce(77);
    assert_eq!(txs(&take(&mut orders))[0].1["Nonce"], 77);
}

/// A cancel keeps the venue's reason when no placement shared its batch, and
/// when the refusal was not about an order: a rate limit covers the whole
/// batch.
#[test]
fn a_refused_cancel_keeps_a_reason_of_its_own() {
    for (code, with_placement, expected) in [
        (21605, false, "VenueError"),
        (23000, true, "RateLimited"),
        (21104, true, "NotSent"),
    ] {
        let mut orders = orders();
        resting(&mut orders, "o1", 281_474_976_710_700);
        orders.cancel(&cancel("o1"));
        if with_placement {
            orders
                .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
                .unwrap();
        }
        take(&mut orders);
        let refused = plain(
            orders
                .on_send_reply(
                    SendReply::Refused {
                        code: Some(code),
                        message: "refused".into(),
                    },
                    NOW,
                )
                .unwrap(),
        );
        assert!(
            matches!(&refused[0], OrderEvent::CancelRejected { reason, .. } if format!("{reason:?}").starts_with(expected)),
            "code {code}: {refused:?}"
        );
    }
}

/// The venue refusing our signature means signing is broken: fatal.
#[test]
fn a_refused_signature_is_fatal() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    take(&mut orders);
    let error = orders
        .on_send_reply(
            SendReply::Refused {
                code: Some(21120),
                message: "invalid signature".into(),
            },
            NOW,
        )
        .unwrap_err();
    assert!(error.to_string().contains("signing is broken"), "{error}");
}

/// Rejections name their reason, and the local checks (price, size,
/// minimums) are classified as such.
/// A send refused over the account's rate limit (HTTP 429 on REST or error
/// code 23000 on WebSocket, including exhausted volume quota) rejects its
/// order as rate limited, which backs the strategy off the venue rather than
/// stopping it, and gives its nonce back.
#[test]
fn a_rate_limited_send_rejects_as_rate_limited() {
    for (code, message) in [
        (super::orders::RATE_LIMITED, "429 Too Many Requests"),
        (super::orders::TOO_MANY_REQUESTS, "not enough volume quota"),
    ] {
        let mut orders = orders();
        orders
            .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
            .unwrap();
        let batch = take(&mut orders);
        let events = plain(
            orders
                .on_send_reply(
                    SendReply::Refused {
                        code: Some(code),
                        message: message.to_owned(),
                    },
                    NOW,
                )
                .unwrap(),
        );
        assert!(
            matches!(
                events.as_slice(),
                [OrderEvent::Rejected {
                    reason: RejectReason::RateLimited(_),
                    ..
                }]
            ),
            "code {code}: {events:?}"
        );
        orders
            .submit(&submit("o2", Side::Buy, 0.0098, 2500.0), NOW)
            .unwrap();
        assert_eq!(
            txs(&take(&mut orders))[0].1["Nonce"],
            txs(&batch)[0].1["Nonce"]
        );
    }
}

#[test]
fn rejections_name_their_reason() {
    let mut orders = orders();
    let reason = |orders: &mut LighterOrders, request: SubmitOrderRequest| {
        orders.submit(&request, NOW).unwrap_err()
    };
    for (request, kind) in [
        (
            submit("a", Side::Buy, 0.009805, 2500.0),
            RejectKind::LocalCheck,
        ),
        (
            submit("b", Side::Buy, 0.0098, 2500.05),
            RejectKind::LocalCheck,
        ),
        (
            submit("c", Side::Buy, 0.0098, 249.9),
            RejectKind::LocalCheck,
        ),
        (
            submit("d", Side::Buy, 0.0039, 2500.0),
            RejectKind::LocalCheck,
        ),
        (
            SubmitOrderRequest {
                post_only: true,
                ..ioc("e", Side::Buy, 0.0098, 2500.0)
            },
            RejectKind::LocalCheck,
        ),
    ] {
        let reason = reason(&mut orders, request.clone());
        assert_eq!(
            reason.kind(),
            kind,
            "{}: {reason:?}",
            request.internal_order_id
        );
    }
    assert!(matches!(
        reason(&mut orders, submit("d", Side::Buy, 0.0039, 2500.0)),
        RejectReason::BelowMinimumValue(_)
    ));

    // A post-only order that would cross is cancelled by the matching engine.
    orders
        .submit(&submit("p", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    send(&mut orders, &batch);
    let crossed = events(
        &mut orders,
        update(order_json(
            index(1),
            281_474_976_710_700,
            "canceled-post-only",
            "2500.0",
            "0.0",
        )),
    );
    assert!(matches!(
        crossed.as_slice(),
        [OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }]
    ));

    // A transaction applied with an error consumed its nonce and did nothing.
    orders
        .submit(&submit("q", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    send(&mut orders, &batch);
    assert_eq!(
        events(
            &mut orders,
            tx_outcome(&batch.txs[0].hash, 2, "client order index already exists")
        ),
        vec![rejected(
            "q",
            RejectReason::InvalidOrder("Lighter: client order index already exists".into())
        )]
    );
    assert!(!orders.needs_nonce());
}

/// A transaction the sequencer dropped before applying it consumed no nonce,
/// and every later one already sent fails with it: the nonce is read again.
/// An executed transaction with no error changes nothing by itself.
#[test]
fn a_dropped_transaction_rejects_its_order_and_rereads_the_nonce() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    send(&mut orders, &batch);
    assert_eq!(
        events(&mut orders, tx_outcome(&batch.txs[0].hash, 2, "")),
        vec![]
    );
    let dropped = events(&mut orders, tx_outcome(&batch.txs[1].hash, 0, ""));
    assert!(
        matches!(dropped.as_slice(), [OrderEvent::Rejected { internal_order_id, reason: RejectReason::VenueError(_), .. }] if internal_order_id.as_str() == "o2")
    );
    assert!(orders.needs_nonce());
}

/// A cancel that finds its order already gone says nothing: the fill that
/// ended the order does.
#[test]
fn a_cancel_racing_a_fill_leaves_the_fill_to_end_the_order() {
    let mut orders = orders();
    let first = resting(&mut orders, "o1", 281_474_976_710_700);
    orders.cancel(&cancel("o1"));
    let batch = take(&mut orders);
    send(&mut orders, &batch);
    assert_eq!(
        events(
            &mut orders,
            tx_outcome(
                &batch.txs[0].hash,
                2,
                "given order is not an active limit order"
            )
        ),
        vec![]
    );
    let filled = events(
        &mut orders,
        trades(vec![trade_json(
            9,
            first,
            281_474_976_710_700,
            Side::Buy,
            "2500.0",
            true,
        )]),
    );
    assert!(matches!(filled.as_slice(), [OrderEvent::Filled { .. }]));
    assert!(!orders.has_open_orders());
}

/// A cancelled order waits for the trades its update counts, since a cancel
/// can overtake the last trade's report; an IOC's unfilled remainder
/// expires.
#[test]
fn an_ended_order_waits_for_its_trades_and_an_ioc_remainder_expires() {
    let mut orders = orders();
    orders
        .submit(&ioc("i1", Side::Sell, 0.0097, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    assert_eq!(txs(&batch)[0].1["TimeInForce"], 0);
    assert_eq!(txs(&batch)[0].1["OrderExpiry"], 0);
    send(&mut orders, &batch);
    let ended = events(
        &mut orders,
        update(order_json(
            index(1),
            281_474_976_710_700,
            "canceled",
            "2500.0",
            "1000.0",
        )),
    );
    assert!(
        matches!(ended.as_slice(), [OrderEvent::Accepted { .. }]),
        "{ended:?}"
    );
    let filled = events(
        &mut orders,
        trades(vec![trade_json(
            3,
            index(1),
            281_474_976_710_700,
            Side::Sell,
            "1000.0",
            false,
        )]),
    );
    assert!(
        matches!(
            filled.as_slice(),
            [
                OrderEvent::Filled {
                    liquidity: FillLiquidity::Aggressive,
                    ..
                },
                OrderEvent::Expired { .. }
            ]
        ),
        "{filled:?}"
    );
    assert_eq!(orders.position(), -10_000);
}

/// Lighter checks margin after every trade, so a taker can fill in part and
/// then be cancelled for margin. Its update can arrive before the trades, and
/// what it filled still counts.
#[test]
fn a_taker_cancelled_for_margin_after_a_partial_fill_waits_for_its_trades() {
    let mut orders = orders();
    orders
        .submit(&ioc("i1", Side::Sell, 0.0097, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    send(&mut orders, &batch);
    let ended = events(
        &mut orders,
        update(order_json(
            index(1),
            281_474_976_710_700,
            "canceled-margin-not-allowed",
            "2500.0",
            "1000.0",
        )),
    );
    assert!(
        matches!(ended.as_slice(), [OrderEvent::Accepted { .. }]),
        "{ended:?}"
    );
    let filled = events(
        &mut orders,
        trades(vec![trade_json(
            3,
            index(1),
            281_474_976_710_700,
            Side::Sell,
            "1000.0",
            false,
        )]),
    );
    assert!(
        matches!(
            filled.as_slice(),
            [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 1000.0
        ),
        "{filled:?}"
    );
    assert_eq!(orders.position(), -10_000);
}

/// What the order state cannot explain is fatal: a fill of an order this run
/// did not place, a liquidation of the account, or trades past an order's
/// size.
#[test]
fn what_the_order_state_cannot_explain_is_fatal() {
    let mut orders = orders();
    let first = resting(&mut orders, "o1", 281_474_976_710_700);
    let stranger = orders
        .on_message(
            &trades(vec![trade_json(
                1,
                42,
                281_474_976_710_999,
                Side::Buy,
                "1.0",
                true,
            )]),
            NOW,
        )
        .unwrap_err();
    assert!(stranger.to_string().contains("did not place"), "{stranger}");

    // Taking in a liquidation is the account being liquidated; a deleverage
    // is fatal on either side.
    let mut liquidation = trade_json(2, first, 281_474_976_710_700, Side::Buy, "1.0", false);
    liquidation["type"] = json!("liquidation");
    let error = orders
        .on_message(&trades(vec![liquidation]), NOW)
        .unwrap_err();
    assert!(error.to_string().contains("liquidation"), "{error}");
    let mut deleverage = trade_json(2, first, 281_474_976_710_700, Side::Buy, "1.0", true);
    deleverage["type"] = json!("deleverage");
    let error = orders
        .on_message(&trades(vec![deleverage]), NOW)
        .unwrap_err();
    assert!(error.to_string().contains("deleverage"), "{error}");

    let error = orders
        .on_message(
            &trades(vec![trade_json(
                3,
                first,
                281_474_976_710_700,
                Side::Buy,
                "3000.0",
                true,
            )]),
            NOW,
        )
        .unwrap_err();
    assert!(error.to_string().contains("past its size"), "{error}");

    // Another account's trades, another market's, and the snapshot on
    // subscribing are not ours to count.
    let mut orders = self::orders();
    let mut other = trade_json(4, 1, 1, Side::Buy, "1.0", true);
    other["bid_account_id"] = json!(5);
    assert_eq!(events(&mut orders, trades(vec![other])), vec![]);
    let snapshot = json!({"type": "subscribed/account_all_trades", "channel": "account_all_trades:12345",
                          "trades": {MARKET.to_string(): [trade_json(4, 1, 1, Side::Buy, "1.0", true)]}});
    assert_eq!(events(&mut orders, snapshot), vec![]);
}

/// Another account's liquidation that fills our resting order is an ordinary
/// passive fill, and one on an order this run did not place is still fatal.
#[test]
fn another_accounts_liquidation_filling_our_order_is_an_ordinary_fill() {
    let mut orders = orders();
    let first = resting(&mut orders, "o1", 281_474_976_710_700);
    let mut liquidation = trade_json(2, first, 281_474_976_710_700, Side::Buy, "1000.0", true);
    liquidation["type"] = json!("liquidation");
    liquidation["ask_client_id"] = json!(0);
    liquidation["taker_fee"] = json!(10_000);
    let filled = events(&mut orders, trades(vec![liquidation]));
    assert!(
        matches!(
            filled.as_slice(),
            [OrderEvent::Filled {
                liquidity: FillLiquidity::Passive,
                side: Side::Buy,
                ..
            }]
        ),
        "{filled:?}"
    );
    assert_eq!(orders.position(), 10_000);

    let mut stranger = trade_json(3, 42, 281_474_976_710_999, Side::Buy, "1.0", true);
    stranger["type"] = json!("liquidation");
    let error = orders.on_message(&trades(vec![stranger]), NOW).unwrap_err();
    assert!(error.to_string().contains("did not place"), "{error}");
}

/// A lost connection rejects what never went out, and leaves what was sent
/// for recovery to settle from the venue's order reads and trade history.
#[test]
fn a_lost_connection_rejects_what_never_went_out_and_settles_the_rest() {
    let mut orders = orders();
    let first = resting(&mut orders, "o1", 281_474_976_710_700);
    // A full burst of queued placements must not count toward a strategy stop.
    for n in 2..=7 {
        orders
            .submit(&submit(&format!("o{n}"), Side::Buy, 0.0097, 2500.0), NOW)
            .unwrap();
    }
    let lost = orders.lose_connection(NOW);
    assert_eq!(lost.len(), 6);
    for (n, event) in (2..=7).zip(&lost) {
        assert!(matches!(
            event,
            OrderEvent::Rejected {
                internal_order_id,
                reason: RejectReason::Reconnecting(_),
                ..
            } if internal_order_id.as_str() == format!("o{n}")
        ));
    }
    assert!(orders.needs_nonce());
    orders.set_next_nonce(50);
    let cancel_all = orders.cancel_all_batch(0, NOW).unwrap();
    let (kind, info) = &txs(&cancel_all)[0];
    assert_eq!(*kind, 16);
    assert_eq!(info["L2TxAttributes"], json!({"5": MARKET}));
    send(&mut orders, &cancel_all);
    let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
    recovery.episode.reply(Reply::Connected).unwrap();
    let history = vec![order_json(
        first,
        281_474_976_710_700,
        "canceled",
        "2500.0",
        "500.0",
    )];
    let (events, _) = recovery
        .reconcile(&mut orders, Some(vec![]), Some(history), Some(vec![]), NOW)
        .unwrap();
    assert!(events.is_empty());
    let trades = vec![trade_json(
        8,
        first,
        281_474_976_710_700,
        Side::Buy,
        "500.0",
        true,
    )];
    let (events, _) = recovery
        .reconcile(&mut orders, Some(vec![]), Some(vec![]), Some(trades), NOW)
        .unwrap();
    let settled = plain(events);
    assert!(
        matches!(
            settled.as_slice(),
            [OrderEvent::Filled { .. }, OrderEvent::Expired { .. }]
        ),
        "{settled:?}"
    );
    assert!(!orders.has_open_orders());
}

#[test]
fn sent_orders_require_evidence_even_if_the_book_and_position_are_flat() {
    let mut orders = orders();
    resting(&mut orders, "o1", 281_474_976_710_700);
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    let batch = take(&mut orders);
    send(&mut orders, &batch);
    orders.lose_connection(NOW);
    let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
    assert_eq!(
        recovery.episode.reply(Reply::Connected).unwrap(),
        [Action::CancelMarket]
    );
    let (events, actions) = recovery
        .reconcile(&mut orders, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    assert!(events.is_empty());
    assert_eq!(actions, [Action::CancelMarket]);
    assert_eq!(recovery.episode.step, Some(Step::Read));
    assert_eq!(orders.open_orders().len(), 2);
}

#[test]
fn reads_the_position_from_the_account() {
    let orders = orders();
    let account = json!({"code": 200, "total": 1, "accounts": [{"index": ACCOUNT, "positions": [
        {"market_id": 1, "sign": 1, "position": "0.5"},
        {"market_id": MARKET, "sign": -1, "position": "1234.5"},
    ]}]});
    assert_eq!(orders.account_position(&account).unwrap(), -12_345);
    let flat = json!({"accounts": [{"positions": []}]});
    assert_eq!(orders.account_position(&flat).unwrap(), 0);
    assert!(orders.account_position(&json!({"accounts": []})).is_err());
}

// --- The live venue, against local stand-ins for Lighter. ---

type HeldReply = (String, std_mpsc::Receiver<()>);

/// A local stand-in for Lighter's websocket: it greets, acknowledges
/// subscriptions with empty snapshots, and hands every request to the test,
/// which scripts the rest.
enum MockAction {
    Text(Value),
    TextAndConfirm(Value, std_mpsc::Sender<()>),
    Ping(Vec<u8>),
    WaitForHeartbeat(std_mpsc::Sender<()>),
    Close,
    CloseAndWait,
    Abort,
    Stall,
}

struct WsSend {
    kind: String,
    id: String,
    data: Value,
}

impl WsSend {
    fn txs(&self) -> Vec<(u8, Value)> {
        if self.kind == "jsonapi/sendtx" {
            return vec![(
                self.data["tx_type"].as_u64().unwrap() as u8,
                self.data["tx_info"].clone(),
            )];
        }
        let types: Vec<u8> = serde_json::from_str(self.data["tx_types"].as_str().unwrap()).unwrap();
        let infos: Vec<String> =
            serde_json::from_str(self.data["tx_infos"].as_str().unwrap()).unwrap();
        types
            .into_iter()
            .zip(infos)
            .map(|(kind, info)| (kind, serde_json::from_str(&info).unwrap()))
            .collect()
    }
}

struct MockSocket {
    url: String,
    received: std_mpsc::Receiver<Value>,
    pongs: std_mpsc::Receiver<Vec<u8>>,
    connections: Arc<Mutex<Vec<tokio::sync::mpsc::UnboundedSender<MockAction>>>>,
    send_replies: Arc<Mutex<VecDeque<Value>>>,
    hold_sends: Arc<std::sync::atomic::AtomicBool>,
    held_replies: Arc<Mutex<Vec<Value>>>,
    /// Action on the old connection just as a new one connects.
    late_on_old: Arc<Mutex<Option<MockAction>>>,
}

impl MockSocket {
    fn start() -> Self {
        Self::with_taker_gate(None)
    }

    fn with_taker_gate(mut gate: Option<tokio::sync::oneshot::Receiver<()>>) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (received_tx, received) = std_mpsc::channel();
        let (pongs_tx, pongs) = std_mpsc::channel();
        let connections: Arc<Mutex<Vec<tokio::sync::mpsc::UnboundedSender<MockAction>>>> =
            Arc::default();
        let send_replies = Arc::new(Mutex::new(VecDeque::new()));
        let hold_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let held_replies = Arc::new(Mutex::new(Vec::new()));
        let late_on_old = Arc::new(Mutex::new(None));
        let shared = connections.clone();
        let shared_replies = send_replies.clone();
        let shared_hold = hold_sends.clone();
        let shared_held = held_replies.clone();
        let shared_late = late_on_old.clone();
        thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                while let Ok((stream, _)) = listener.accept().await {
                    // Without this the kernel can hold a small frame back until
                    // the client acknowledges the previous one, so a frame the
                    // mock has sent could still arrive after a later REST reply.
                    stream.set_nodelay(true).unwrap();
                    // The fourth connection is the replacement taker on split keys.
                    let taker_reconnect = shared.lock().unwrap().len() == 3;
                    if taker_reconnect && let Some(wait) = gate.take() {
                        let _ = wait.await;
                    }
                    let (to_client, from_test) = tokio::sync::mpsc::unbounded_channel();
                    let mut connections = shared.lock().unwrap();
                    if let Some(late) = shared_late.lock().unwrap().take() {
                        let old = connections.last().unwrap();
                        old.send(late).unwrap();
                    }
                    connections.push(to_client);
                    drop(connections);
                    tokio::spawn(serve(
                        stream,
                        received_tx.clone(),
                        pongs_tx.clone(),
                        from_test,
                        shared_replies.clone(),
                        shared_hold.clone(),
                        shared_held.clone(),
                    ));
                }
            });
        });
        Self {
            url,
            received,
            pongs,
            connections,
            send_replies,
            hold_sends,
            held_replies,
            late_on_old,
        }
    }

    fn connection_count(&self) -> usize {
        self.connections.lock().unwrap().len()
    }

    /// Script the replies for subsequent `jsonapi/sendtx` / `jsonapi/sendtxbatch`
    /// frames. `json!("accept")` replies with `code: 200`; any JSON object has
    /// the request's `id` attached automatically.
    fn send_replies(&self, replies: Vec<Value>) {
        *self.send_replies.lock().unwrap() = replies.into();
    }

    fn hold_sends(&self) {
        self.hold_sends
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release_next_send(&self) {
        let reply = self.held_replies.lock().unwrap().remove(0);
        self.send(reply);
    }

    fn release_sends(&self) {
        self.hold_sends
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let held: Vec<Value> = self.held_replies.lock().unwrap().drain(..).collect();
        for reply in held {
            self.send(reply);
        }
    }

    /// Send `message` on the newest connection.
    fn send(&self, message: Value) {
        let connections = self.connections.lock().unwrap();
        connections
            .last()
            .unwrap()
            .send(MockAction::Text(message))
            .unwrap();
    }

    // Recovery answers server pings too. Only the live loop initiates heartbeats.
    fn wait_for_live_heartbeat(&self) {
        let (tx, rx) = std_mpsc::channel();
        self.connections
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .send(MockAction::WaitForHeartbeat(tx))
            .unwrap();
        rx.recv_timeout(Duration::from_secs(5))
            .expect("no live heartbeat");
    }

    fn send_ping(&self, payload: Vec<u8>) {
        let connections = self.connections.lock().unwrap();
        connections
            .last()
            .unwrap()
            .send(MockAction::Ping(payload))
            .unwrap();
    }

    fn expect_pong(&self) -> Vec<u8> {
        self.pongs
            .recv_timeout(Duration::from_secs(5))
            .expect("no pong received")
    }

    fn close(&self) {
        let connections = self.connections.lock().unwrap();
        connections.last().unwrap().send(MockAction::Close).unwrap();
    }

    /// The next subscription to a channel starting with `channel`.
    fn expect_subscription(&self, channel: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let message = self
                .received
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no {channel} subscription"));
            if message["channel"]
                .as_str()
                .is_some_and(|name| name.starts_with(channel))
            {
                return message;
            }
        }
    }

    /// The next `jsonapi/sendtx` or `jsonapi/sendtxbatch` frame.
    fn expect_send(&self) -> WsSend {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let message = self.received.recv_timeout(left).expect("no ws send");
            if let Some(kind) = message["type"].as_str()
                && (kind == "jsonapi/sendtx" || kind == "jsonapi/sendtxbatch")
            {
                let data = message["data"].clone();
                let id = data["id"].as_str().unwrap_or_default().to_owned();
                return WsSend {
                    kind: kind.to_owned(),
                    id,
                    data,
                };
            }
        }
    }
}

async fn serve(
    stream: tokio::net::TcpStream,
    received: std_mpsc::Sender<Value>,
    pongs: std_mpsc::Sender<Vec<u8>>,
    mut from_test: tokio::sync::mpsc::UnboundedReceiver<MockAction>,
    send_replies: Arc<Mutex<VecDeque<Value>>>,
    hold_sends: Arc<std::sync::atomic::AtomicBool>,
    held_replies: Arc<Mutex<Vec<Value>>>,
) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
    let mut heartbeat: Option<std_mpsc::Sender<()>> = None;
    let hello = json!({"type": "connected", "session_id": "test"});
    socket
        .send(Message::Text(hello.to_string().into()))
        .await
        .unwrap();
    loop {
        tokio::select! {
            frame = socket.next() => {
                let text = match frame {
                    Some(Ok(Message::Text(text))) => text,
                    Some(Ok(Message::Ping(_))) => {
                        if let Some(tx) = heartbeat.take() {
                            let _ = tx.send(());
                        }
                        continue;
                    }
                    Some(Ok(Message::Pong(payload))) => {
                        let _ = pongs.send(payload.to_vec());
                        continue;
                    }
                    Some(Ok(Message::Close(_))) => {
                        // Flush tungstenite's queued close reply before dropping the stream.
                        let _ = socket.flush().await;
                        return;
                    }
                    None | Some(Err(_)) => return,
                    Some(Ok(_)) => continue,
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let req_type = request["type"].as_str().unwrap_or_default();
                if req_type == "jsonapi/sendtx" || req_type == "jsonapi/sendtxbatch" {
                    let id = request["data"]["id"].as_str().unwrap_or_default().to_owned();
                    let scripted = send_replies.lock().unwrap().pop_front();
                    let mut reply = match scripted {
                        Some(v) if v != json!("accept") => v,
                        _ => json!({"code": 200, "tx_hash": [], "predicted_execution_time_ms": 1}),
                    };
                    if let Some(obj) = reply.as_object_mut() {
                        obj.insert("id".to_owned(), Value::String(id));
                    }
                    if hold_sends.load(std::sync::atomic::Ordering::SeqCst) {
                        held_replies.lock().unwrap().push(reply);
                        let _ = received.send(request);
                    } else {
                        let _ = received.send(request);
                        socket
                            .send(Message::Text(reply.to_string().into()))
                            .await
                            .unwrap();
                    }
                    continue;
                }
                let channel = request["channel"].as_str().unwrap_or_default().to_owned();
                let kind = channel.split('/').next().unwrap_or_default().to_owned();
                let reply = match kind.as_str() {
                    "account_orders" => Some(json!({"type": "subscribed/account_orders",
                        "channel": channel.replace('/', ":"), "orders": {}})),
                    "account_all_trades" => Some(json!({"type": "subscribed/account_all_trades",
                        "channel": channel.replace('/', ":"), "trades": []})),
                    _ => None,
                };
                if let Some(reply) = reply {
                    socket.send(Message::Text(reply.to_string().into())).await.unwrap();
                }
                let _ = received.send(request);
            }
            scripted = from_test.recv() => match scripted {
                Some(MockAction::Text(message)) => {
                    socket.send(Message::Text(message.to_string().into())).await.unwrap();
                }
                Some(MockAction::TextAndConfirm(message, sent)) => {
                    socket.send(Message::Text(message.to_string().into())).await.unwrap();
                    sent.send(()).unwrap();
                }
                Some(MockAction::WaitForHeartbeat(tx)) => heartbeat = Some(tx),
                Some(MockAction::Ping(payload)) => {
                    socket.send(Message::Ping(payload.into())).await.unwrap();
                }
                Some(MockAction::CloseAndWait) => {
                    // A queued heartbeat Pong is no proof of overlap. Keep TCP open
                    // so the client can still write after the peer initiates Close.
                    socket.send(Message::Pong(Vec::new().into())).await.unwrap();
                    socket.close(None).await.unwrap();
                    while let Some(Ok(frame)) = socket.next().await {
                        if frame.is_close() {
                            break;
                        }
                    }
                    return;
                }
                Some(MockAction::Abort) => return,
                Some(MockAction::Stall) => {
                    // Leave the connection open without answering the renewal probe.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    return;
                }
                Some(MockAction::Close) | None => {
                    let _ = socket.close(None).await;
                    return;
                }
            },
        }
    }
}

/// A request the mock REST API received: its path, query or form fields,
/// and authorization header.
#[derive(Clone, Debug)]
struct Request {
    path: String,
    fields: HashMap<String, String>,
    auth: Option<String>,
}

impl Request {
    /// The transactions of a `sendTx` or `sendTxBatch`: type and `tx_info`.
    fn txs(&self) -> Vec<(u8, Value)> {
        if let Some(info) = self.fields.get("tx_info") {
            return vec![(
                self.fields["tx_type"].parse().unwrap(),
                serde_json::from_str(info).unwrap(),
            )];
        }
        let types: Vec<u8> = serde_json::from_str(&self.fields["tx_types"]).unwrap();
        let infos: Vec<String> = serde_json::from_str(&self.fields["tx_infos"]).unwrap();
        types
            .into_iter()
            .zip(infos)
            .map(|(kind, info)| (kind, serde_json::from_str(&info).unwrap()))
            .collect()
    }
}

fn decode_form(text: &str) -> HashMap<String, String> {
    let decode = |part: &str| {
        let bytes = part.replace('+', " ").into_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'%' && index + 2 < bytes.len() {
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap();
                out.push(u8::from_str_radix(hex, 16).unwrap());
                index += 3;
            } else {
                out.push(bytes[index]);
                index += 1;
            }
        }
        String::from_utf8(out).unwrap()
    };
    text.split('&')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, value)| (decode(key), decode(value)))
        .collect()
}

/// A local stand-in for Lighter's REST API: answers each path with its
/// scripted replies (the last repeating), which a test can change while the
/// venue runs. `sendTx` and `sendTxBatch` accept by default, echoing the
/// hashes the test cannot know ahead. Every request is handed to the test.
struct MockApi {
    hold_next: Arc<Mutex<Option<HeldReply>>>,
    url: String,
    replies: Arc<Mutex<HashMap<String, VecDeque<Value>>>>,
    requests: std_mpsc::Receiver<Request>,
    /// While set, a send's reply waits until it is cleared.
    sends_held: Arc<(Mutex<bool>, std::sync::Condvar)>,
}

impl MockApi {
    fn start() -> Self {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let replies = Arc::new(Mutex::new(HashMap::new()));
        let shared = replies.clone();
        let (requests_tx, requests) = std_mpsc::channel();
        let sends_held = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let hold_next = Arc::new(Mutex::new(None::<HeldReply>));
        let gate = hold_next.clone();
        let held = sends_held.clone();
        thread::spawn(move || {
            // A protected read can open a connection and then yield to a
            // cancel sweep before writing its request. Let the sweep proceed.
            let handle = Arc::new(move |mut stream: std::net::TcpStream| {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).unwrap() == 0 {
                    return;
                }
                let mut length = 0;
                let mut auth = None;
                loop {
                    let mut header = String::new();
                    if reader.read_line(&mut header).unwrap() <= 2 {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        } else if name.eq_ignore_ascii_case("authorization") {
                            auth = Some(value.trim().to_owned());
                        }
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let target = request_line.split_whitespace().nth(1).unwrap_or_default();
                let (path, query) = target.split_once('?').unwrap_or((target, ""));
                let path = path.trim_start_matches("/api/v1/").to_owned();
                let fields = if body.is_empty() {
                    decode_form(query)
                } else {
                    decode_form(&String::from_utf8_lossy(&body))
                };
                let request = Request {
                    path: path.clone(),
                    fields,
                    auth,
                };
                let scripted = {
                    let mut replies = shared.lock().unwrap();
                    replies
                        .get_mut(&path)
                        .and_then(|queue: &mut VecDeque<Value>| {
                            if queue.len() > 1 {
                                queue.pop_front()
                            } else {
                                queue.front().cloned()
                            }
                        })
                };
                let reply = match (path.as_str(), scripted) {
                    ("tx", Some(reply)) if reply == "placement_error" => Some(json!({
                        "code":200, "hash":request.fields["value"], "status":2,
                        "event_info":json!({"ae":"invalid price"}).to_string(),
                    })),
                    (_, Some(reply)) if reply != json!("accept") => Some(reply),
                    ("sendTx" | "sendTxBatch", _) => Some(accept(&request)),
                    (_, _) => None,
                };
                let is_send = request.path.starts_with("sendTx");
                let _ = requests_tx.send(request);
                if is_send {
                    let (lock, released) = &*held;
                    let _guard = released
                        .wait_while(lock.lock().unwrap(), |held| *held)
                        .unwrap();
                }
                let (status, body) = match reply {
                    Some(body) if body == "disconnect" => return,
                    Some(body) if body == "gateway_timeout" => {
                        ("504 Gateway Timeout", r#"{"code":21104}"#.into())
                    }
                    Some(body) if body == "malformed" => ("200 OK", r#"{"code":"#.into()),
                    Some(body) if body == "throttle" => {
                        ("429 Too Many Requests", "slow down".into())
                    }
                    Some(body) => ("200 OK", body.to_string()),
                    None => (
                        "404 Not Found",
                        format!("{{\"code\":404,\"message\":\"no reply for {path}\"}}"),
                    ),
                };
                let mut respond = move || {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                };
                let pending = gate.lock().unwrap().take_if(|(route, _)| route == &path);
                if let Some((_, release)) = pending {
                    let _ = release.recv();
                }
                respond();
            });
            for stream in listener.incoming() {
                let handle = handle.clone();
                thread::spawn(move || handle(stream.unwrap()));
            }
        });
        let api = Self {
            url,
            replies,
            requests,
            sends_held,
            hold_next,
        };
        api.reply("apikeys", json!({"code": 200, "api_keys": [
            {"account_index": ACCOUNT, "api_key_index": API_KEY, "nonce": 40, "public_key": format!("0x{TEST_PUBLIC_KEY}")},
        ]}));
        api.reply("nextNonce", json!({"code": 200, "nonce": 40}));
        api.reply("accountActiveOrders", json!({"code": 200, "orders": []}));
        api.reply("accountInactiveOrders", json!({"code": 200, "orders": []}));
        api.reply("trades", json!({"code": 200, "trades": []}));
        api.reply("account", account_reply("0"));
        api
    }

    fn reply(&self, path: &str, body: Value) {
        self.replies(path, vec![body]);
    }

    /// Answer `path` with each of `bodies` in turn, then the last again.
    fn replies(&self, path: &str, bodies: Vec<Value>) {
        self.replies
            .lock()
            .unwrap()
            .insert(path.to_owned(), bodies.into());
    }

    fn hold_next(&self, path: &str) -> std_mpsc::Sender<()> {
        let (release, rx) = std_mpsc::channel();
        *self.hold_next.lock().unwrap() = Some((path.to_owned(), rx));
        release
    }

    /// Hold every send's reply until [`Self::release_sends`].
    fn hold_sends(&self) {
        *self.sends_held.0.lock().unwrap() = true;
    }

    fn release_sends(&self) {
        *self.sends_held.0.lock().unwrap() = false;
        self.sends_held.1.notify_all();
    }

    /// The next request to `path`, skipping others.
    fn expect(&self, path: &str) -> Request {
        self.try_expect(path, Duration::from_secs(5))
            .unwrap_or_else(|| panic!("no {path} request"))
    }

    fn try_expect(&self, path: &str, limit: Duration) -> Option<Request> {
        let deadline = Instant::now() + limit;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let request = self.requests.recv_timeout(left).ok()?;
            if request.path == path {
                return Some(request);
            }
        }
    }

    /// The next `sendTx` or `sendTxBatch`.
    fn expect_send(&self) -> Request {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let request = self.requests.recv_timeout(left).expect("no send");
            if request.path.starts_with("sendTx") {
                return request;
            }
        }
    }
}

/// The API server taking `request`'s transactions.
fn accept(request: &Request) -> Value {
    json!({"code": 200, "tx_hash": [], "predicted_execution_time_ms": 1, "volume_quota_remaining": 0,
           "message": format!("{} txs", request.txs().len())})
}

fn account_reply(position: &str) -> Value {
    let (sign, magnitude) = match position.strip_prefix('-') {
        Some(rest) => (-1, rest),
        None => (1, position),
    };
    json!({"code": 200, "total": 1, "accounts": [{"index": ACCOUNT, "collateral": "100.0",
        "positions": [{"market_id": MARKET, "symbol": "MON", "sign": sign, "position": magnitude}]}]})
}

fn live_config(socket: &MockSocket, api: &MockApi) -> LighterLiveConfig {
    LighterLiveConfig {
        key_mode: LighterKeyMode::Legacy,
        instrument: instrument(),
        definition: mon(),
        tick_size: 0.00001,
        rest_url: api.url.clone(),
        websocket_url: socket.url.clone(),
        chain_id: 304,
        api_private_key_hex: TEST_KEY.to_owned(),
        account_index: ACCOUNT,
        api_key_index: API_KEY,
    }
}

fn spawn(
    config: LighterLiveConfig,
    settle: Duration,
) -> Result<crate::worker::WorkerVenue, monte_execution::ExecutionError> {
    spawn_live_venue_with(
        config,
        LighterSigner::new(TEST_KEY).unwrap(),
        RecoveryLimits {
            reconnect: Duration::from_secs(2),
            settle,
            poll: Duration::from_millis(10),
        },
    )
}

fn wait_unhealthy(venue: &mut impl ExecutionVenue) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        venue.poll();
        if let Err(error) = venue.check_health() {
            return error.to_string();
        }
        assert!(Instant::now() < deadline, "the venue stayed healthy");
        thread::sleep(Duration::from_millis(2));
    }
}

fn ws_order(index: ClientIndex, order_index: i64, status: &str, filled: &str) -> Value {
    update(order_json(index, order_index, status, "2500.0", filled))
}

/// Start the venue, rest `o1` for 2500 MON as order index 700, and fill 1000
/// of it; returns the venue and `o1`'s client order index.
fn trading_with_a_partial_fill(
    socket: &MockSocket,
    api: &MockApi,
    settle: Duration,
) -> (crate::worker::WorkerVenue, ClientIndex) {
    let mut venue = spawn(live_config(socket, api), settle).unwrap();
    socket.expect_subscription("account_tx");
    venue
        .submit(submit("o1", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    let sent = socket.expect_send();
    let index = sent.txs()[0].1["ClientOrderIndex"].as_i64().unwrap();
    socket.send(ws_order(index, 700, "open", "0.0"));
    socket.send(trades(vec![trade_json(
        1,
        index,
        700,
        Side::Buy,
        "1000.0",
        true,
    )]));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity, .. }] if *quantity == 1000.0
    ));
    (venue, index)
}

/// Startup checks the API key and reads the nonce, subscribes with an auth
/// token our key signed, and then sends orders and cancels over WebSocket
/// (`jsonapi/sendtx` / `jsonapi/sendtxbatch`).
#[test]
fn the_live_venue_starts_and_trades() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    api.expect("apikeys");
    api.expect("nextNonce");
    let active = api.expect("accountActiveOrders");
    assert!(
        active
            .auth
            .as_deref()
            .is_some_and(|auth| auth.contains(&format!(":{ACCOUNT}:{API_KEY}:")))
    );
    api.expect("account");
    let orders = socket.expect_subscription("account_orders");
    assert_eq!(
        orders["channel"],
        format!("account_orders/{MARKET}/{ACCOUNT}")
    );
    let token = orders["auth"].as_str().unwrap();
    let (message, signature) = token.rsplit_once(':').unwrap();
    assert!(
        message.ends_with(&format!(":{ACCOUNT}:{API_KEY}")),
        "{token}"
    );
    assert_eq!(signature.len(), 160);
    assert_eq!(
        socket.expect_subscription("account_all_trades")["channel"],
        format!("account_all_trades/{ACCOUNT}")
    );
    assert!(socket.expect_subscription("account_tx")["auth"].is_string());

    venue
        .submit(submit("o1", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    let sent = socket.expect_send();
    assert_eq!(sent.kind, "jsonapi/sendtx");
    assert!(!sent.id.is_empty());
    let (kind, info) = &sent.txs()[0];
    assert_eq!(*kind, 14);
    assert_eq!(info["Nonce"], 40);
    assert_eq!(info["Price"], 980);
    let index = info["ClientOrderIndex"].as_i64().unwrap();
    // A cancel before any acknowledgment goes out at once, by client index.
    venue.cancel(cancel("o1")).unwrap();
    let cancelled = socket.expect_send();
    assert_eq!(cancelled.kind, "jsonapi/sendtx");
    assert_eq!(cancelled.txs()[0].0, 15);
    assert_eq!(cancelled.txs()[0].1["Index"], index);
    assert_eq!(cancelled.txs()[0].1["Nonce"], 41);
    socket.send(ws_order(index, 700, "canceled", "0.0"));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::CancelAccepted { .. }
            ]
        ),
        "{events:?}"
    );
}

/// Submits sent while an earlier WebSocket send is unanswered pipeline
/// immediately without waiting for the first reply, with strictly increasing
/// nonces; once `MAX_IN_FLIGHT_TXS` are in flight, further submits wait until
/// replies arrive.
#[test]
fn a_burst_of_submits_goes_out_in_one_batch() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    socket.hold_sends();
    // Fill the 16-tx in-flight window without releasing any WS reply: proves
    // pipelining does not block behind the first send's RTT.
    let mut seen_nonces = Vec::new();
    for n in 1..=super::orders::MAX_IN_FLIGHT_TXS {
        venue
            .submit(submit(&format!("o{n}"), Side::Buy, 0.0098, 2500.0))
            .unwrap();
    }
    while seen_nonces.len() < super::orders::MAX_IN_FLIGHT_TXS {
        let sent = socket.expect_send();
        for (_, info) in sent.txs() {
            seen_nonces.push(info["Nonce"].as_i64().unwrap());
        }
    }
    assert_eq!(
        seen_nonces,
        (40..40 + super::orders::MAX_IN_FLIGHT_TXS as i64).collect::<Vec<_>>()
    );
    // Window is full: three more submits queue until replies arrive.
    for n in 1..=3 {
        venue
            .submit(submit(&format!("queued-{n}"), Side::Buy, 0.0097, 2500.0))
            .unwrap();
    }
    // Barrier: a locally-refused cancel confirms the worker has processed the
    // three queued submits above before we release the held replies.
    venue.cancel(cancel("barrier")).unwrap();
    wait_for_events(&mut venue, |events| {
        events.iter().any(|event| {
            matches!(
                event,
                OrderEvent::CancelRejected { internal_order_id, .. }
                    if internal_order_id.as_str() == "barrier"
            )
        })
    });
    socket.release_sends();
    // Releasing held replies frees slots as each in-flight frame's reply
    // arrives, so the three queued txs may span 1..=3 frames depending on how
    // the first window was partitioned.
    let mut nonces = Vec::new();
    while nonces.len() < 3 {
        let sent = socket.expect_send();
        for (_, info) in sent.txs() {
            nonces.push(info["Nonce"].as_i64().unwrap());
        }
    }
    assert_eq!(nonces, vec![56, 57, 58]);
}

/// Multiple submits queued when the worker flushes against an empty in-flight
/// window go out together in a single `jsonapi/sendtxbatch` frame with
/// consecutive nonces.
#[test]
fn queued_submits_go_out_in_one_sendtxbatch() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    socket.hold_sends();
    socket.send_replies(vec![
        json!({"code": 21104, "message": "invalid nonce"}),
        json!("accept"),
    ]);

    // Pipeline two submits, then refuse the first so the worker pauses for a
    // nonce refresh until the second's reply empties the in-flight window.
    venue
        .submit(submit("o1", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    let _ = socket.expect_send();
    venue
        .submit(submit("o2", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    let _ = socket.expect_send();

    socket.release_next_send();
    wait_for_events(&mut venue, |events| {
        events.iter().any(|event| {
            matches!(
                event,
                OrderEvent::Rejected { internal_order_id, .. }
                    if internal_order_id.as_str() == "o1"
            )
        })
    });

    for n in 1..=3 {
        venue
            .submit(submit(&format!("batch-{n}"), Side::Buy, 0.0097, 2500.0))
            .unwrap();
    }
    // Barrier: confirm all three submits are queued before releasing `o2`.
    venue.cancel(cancel("barrier")).unwrap();
    wait_for_events(&mut venue, |events| {
        events.iter().any(|event| {
            matches!(
                event,
                OrderEvent::CancelRejected { internal_order_id, .. }
                    if internal_order_id.as_str() == "barrier"
            )
        })
    });

    api.reply("nextNonce", json!({"code": 200, "nonce": 50}));
    socket.release_sends();
    let batch = socket.expect_send();
    assert_eq!(batch.kind, "jsonapi/sendtxbatch");
    let nonces: Vec<i64> = batch
        .txs()
        .iter()
        .map(|(_, info)| info["Nonce"].as_i64().unwrap())
        .collect();
    assert_eq!(nonces, vec![50, 51, 52]);
}

/// An ECDSA key, which Lighter lists by its checksummed address, starts and
/// signs orders with 64 bytes.
#[test]
fn an_ecdsa_api_key_starts_and_trades() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply(
        "apikeys",
        json!({"code": 200, "api_keys": [
            {"account_index": ACCOUNT, "api_key_index": API_KEY, "nonce": 40, "key_type": 1,
             "public_key": "0xc7cddbf948d1F78144306Ac73F197482fe035C2a"},
        ]}),
    );
    let mut config = live_config(&socket, &api);
    config.api_private_key_hex = format!("0x{:064x}", 1);
    let mut venue = connect_lighter_live_venue(config).unwrap();
    socket.expect_subscription("account_tx");
    venue
        .submit(submit("o1", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    let (_, order) = socket.expect_send().txs().remove(0);
    let signature = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        order["Sig"].as_str().unwrap(),
    );
    assert_eq!(signature.unwrap().len(), 64);
}

#[test]
fn startup_cancels_the_orders_the_account_already_rests() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let resting = json!({"code": 200, "orders": [
        {"order_index": 281_474_976_710_800i64, "client_order_index": 0, "market_index": MARKET, "status": "open"},
    ]});
    api.replies(
        "accountActiveOrders",
        vec![resting, json!({"code": 200, "orders": []})],
    );
    let _venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    let cancel = api.expect_send();
    assert_eq!(cancel.txs()[0].0, 15);
    assert_eq!(cancel.txs()[0].1["Index"], 281_474_976_710_800i64);
    assert_eq!(cancel.txs()[0].1["Nonce"], 40);
}

#[test]
fn startup_refuses_what_does_not_fit_the_venue() {
    let socket = MockSocket::start();
    let api = MockApi::start();

    let mut config = live_config(&socket, &api);
    config.tick_size = 0.000001;
    let error = spawn(config, Duration::from_secs(1))
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("price tick"), "{error}");

    let mut config = live_config(&socket, &api);
    config.instrument = InstrumentId::from("LIGHTER.BTCUSDCP");
    let error = spawn(config, Duration::from_secs(1))
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("not LIGHTER.BTCUSDCP"), "{error}");

    api.reply(
        "apikeys",
        json!({"code": 200, "api_keys": [
            {"account_index": ACCOUNT, "api_key_index": API_KEY, "public_key": "0x00"},
        ]}),
    );
    let error = spawn(live_config(&socket, &api), Duration::from_secs(1))
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("another public key"), "{error}");
    api.reply(
        "apikeys",
        json!({"code": 200, "api_keys": [
            {"account_index": ACCOUNT, "api_key_index": API_KEY, "public_key": TEST_PUBLIC_KEY},
        ]}),
    );

    api.reply(
        "accountActiveOrders",
        json!({"code": 200, "orders": [
            {"order_index": 5, "client_order_index": 0, "market_index": 1, "status": "open"},
        ]}),
    );
    let error = spawn(live_config(&socket, &api), Duration::from_secs(1))
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("rests an order on market 1"), "{error}");
}

/// After a lost connection the venue reconnects, reads the nonce again,
/// cancels everything on the market, settles the open order from the
/// venue's order reads and trade history, and confirms the position.
#[test]
fn a_lost_connection_reconnects_and_settles_the_missed_fills() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    api.reply("nextNonce", json!({"code": 200, "nonce": 41}));
    api.reply(
        "accountInactiveOrders",
        json!({"code": 200, "orders": [
            order_json(index, 700, "canceled", "2500.0", "1500.0"),
        ]}),
    );
    let now_ms = now_timestamp_ns() / 1_000_000;
    api.reply(
        "trades",
        json!({"code": 200, "trades": [
            trade_json_at(1, index, 700, Side::Buy, "1000.0", true, now_ms),
            trade_json_at(2, index, 700, Side::Buy, "500.0", true, now_ms),
        ]}),
    );
    api.reply("account", account_reply("1500.0"));
    socket.close();
    let cancel_all = api.expect_send();
    let (kind, info) = &cancel_all.txs()[0];
    assert_eq!(*kind, 16);
    assert_eq!(info["Nonce"], 41);
    assert_eq!(info["L2TxAttributes"], json!({"5": MARKET}));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 500.0),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
    assert!(socket.connection_count() >= 2);
}

/// `Rest::trades_since` paginates until a page contains a trade older than
/// `since_ms` and excludes trades with `timestamp < since_ms` from the final
/// page.
#[test]
fn trades_since_excludes_trades_older_than_since_ms_on_the_final_page() {
    let api = MockApi::start();
    let since_ms = 1_790_000_100_000u64;
    // Page 1: full page (100 trades) all >= since_ms, with a next_cursor.
    let page1: Vec<Value> = (0..100i64)
        .map(|i| {
            trade_json_at(
                1000 - i,
                10,
                700,
                Side::Buy,
                "10.0",
                true,
                since_ms + 500 - i as u64,
            )
        })
        .collect();
    // Page 2: full page (100 trades) with two trades >= since_ms (including
    // exact boundary) and 98 older trades < since_ms, plus a next_cursor that
    // must not be followed (proving `reached` stops pagination).
    let mut page2 = vec![
        trade_json_at(50, 10, 700, Side::Buy, "10.0", true, since_ms + 10),
        trade_json_at(49, 10, 700, Side::Buy, "10.0", true, since_ms),
    ];
    for i in 0..98i64 {
        page2.push(trade_json_at(
            48 - i,
            9,
            699,
            Side::Buy,
            "10.0",
            true,
            since_ms - 1 - i as u64,
        ));
    }
    api.replies(
        "trades",
        vec![
            json!({"code": 200, "trades": page1, "next_cursor": "cursor-2"}),
            json!({"code": 200, "trades": page2, "next_cursor": "cursor-3"}),
            json!({"code": 500, "message": "page 3 must not be requested"}),
        ],
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let rest = Rest::new(&api.url, ACCOUNT, API_KEY).unwrap();
    let fetched = rt
        .block_on(rest.trades_since(MARKET, since_ms, "test-auth"))
        .unwrap();
    let req1 = api.expect("trades");
    assert!(!req1.fields.contains_key("cursor"));
    let req2 = api.expect("trades");
    assert_eq!(
        req2.fields.get("cursor").map(String::as_str),
        Some("cursor-2")
    );
    assert_eq!(fetched.len(), 102);
    assert!(
        fetched
            .iter()
            .all(|t| t["timestamp"].as_u64().unwrap() >= since_ms),
        "returned trades must all have timestamp >= since_ms"
    );
    let ids: Vec<i64> = fetched
        .iter()
        .map(|t| t["trade_id"].as_i64().unwrap())
        .collect();
    assert!(ids.contains(&50));
    assert!(ids.contains(&49));
    assert!(!ids.contains(&48));
    assert!(!ids.contains(&-49));

    // Single page containing only older trades returns an empty vec.
    api.reply(
        "trades",
        json!({"code": 200, "trades": [
            trade_json_at(10, 1, 100, Side::Buy, "10.0", true, since_ms - 1_000),
        ]}),
    );
    let empty = rt
        .block_on(rest.trades_since(MARKET, since_ms, "test-auth"))
        .unwrap();
    assert!(empty.is_empty(), "expected no trades, got {empty:?}");
}

/// Reconnect recovery succeeds when `GET /trades` returns older trades from
/// prior runs on the same page as the current run's trades.
#[test]
fn reconnect_recovery_ignores_older_prior_run_trades_on_same_page() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    let now_ms = now_timestamp_ns() / 1_000_000;
    let prior_run_client_index = index - 1_000_000;
    api.reply("nextNonce", json!({"code": 200, "nonce": 41}));
    api.reply(
        "accountInactiveOrders",
        json!({"code": 200, "orders": [
            order_json(index, 700, "canceled", "2500.0", "1500.0"),
        ]}),
    );
    api.reply(
        "trades",
        json!({"code": 200, "trades": [
            trade_json_at(2, index, 700, Side::Buy, "500.0", true, now_ms),
            trade_json_at(1, index, 700, Side::Buy, "1000.0", true, now_ms),
            trade_json_at(
                99,
                prior_run_client_index,
                650,
                Side::Sell,
                "500.0",
                true,
                now_ms.saturating_sub(60_000),
            ),
        ]}),
    );
    api.reply("account", account_reply("1500.0"));
    socket.close();
    api.expect_send();
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 500.0),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

/// Reconnect recovery succeeds when a prior run's trade occurred within
/// `TRADE_LOOKBACK_MS` of startup, because startup seeds `seen_trades`.
#[test]
fn reconnect_recovery_ignores_recent_prior_run_trade_within_lookback_window() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let startup_ms = now_timestamp_ns() / 1_000_000;
    let prior_trade = trade_json_at(98, 42, 640, Side::Sell, "500.0", true, startup_ms);
    // Startup reads recent trades and seeds `seen_trades` with trade 98.
    api.reply(
        "trades",
        json!({"code": 200, "trades": [prior_trade.clone()]}),
    );
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    let recovery_now_ms = now_timestamp_ns() / 1_000_000;
    api.reply("nextNonce", json!({"code": 200, "nonce": 41}));
    api.reply(
        "accountInactiveOrders",
        json!({"code": 200, "orders": [
            order_json(index, 700, "canceled", "2500.0", "1500.0"),
        ]}),
    );
    // Recovery's `GET /trades` still sees prior_trade within TRADE_LOOKBACK_MS.
    api.reply(
        "trades",
        json!({"code": 200, "trades": [
            trade_json_at(2, index, 700, Side::Buy, "500.0", true, recovery_now_ms),
            trade_json_at(1, index, 700, Side::Buy, "1000.0", true, recovery_now_ms),
            prior_trade,
        ]}),
    );
    api.reply("account", account_reply("1500.0"));
    socket.close();
    api.expect_send();
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 500.0),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

/// `seed_seen_trades` records trade IDs for this market so prior-run trades
/// (including non-ordinary trades like liquidations, deleverages, or
/// self-trades) are skipped without mutating position, while unseeded foreign
/// trades on this market remain fatal and other-market/malformed entries are
/// ignored.
#[test]
fn seed_seen_trades_skips_seeded_prior_run_trades_and_keeps_unseeded_fatal() {
    let mut orders = orders();
    let prior_ordinary = trade_json(501, 42, 600, Side::Sell, "100.0", true);
    let mut prior_liquidation = trade_json(502, 43, 601, Side::Buy, "100.0", false);
    prior_liquidation["type"] = json!("liquidation");
    let mut prior_deleverage = trade_json(503, 44, 602, Side::Sell, "100.0", true);
    prior_deleverage["type"] = json!("deleverage");
    let mut prior_self_trade = trade_json(504, 45, 603, Side::Buy, "100.0", true);
    prior_self_trade["bid_account_id"] = json!(ACCOUNT);
    prior_self_trade["ask_account_id"] = json!(ACCOUNT);
    let mut other_market = trade_json(505, 46, 604, Side::Buy, "100.0", true);
    other_market["market_id"] = json!(MARKET + 1);
    let missing_id = json!({"market_id": MARKET, "type": "trade"});

    orders.seed_seen_trades(&[
        prior_ordinary.clone(),
        prior_liquidation.clone(),
        prior_deleverage.clone(),
        prior_self_trade.clone(),
        other_market,
        missing_id,
    ]);

    // All seeded prior-run trades on this market are skipped with no events
    // and no position change.
    let events = orders
        .apply_trades(
            &[
                prior_ordinary,
                prior_liquidation,
                prior_deleverage,
                prior_self_trade,
            ],
            NOW,
        )
        .unwrap();
    assert!(events.is_empty(), "{events:?}");
    assert_eq!(orders.position(), 0);

    // Trade ID 505 was on another market when seeded, so an unseeded trade with
    // ID 505 on this market is still fatal.
    let unseeded_same_id = trade_json(505, 46, 604, Side::Buy, "100.0", true);
    let err = orders.apply_trades(&[unseeded_same_id], NOW).unwrap_err();
    assert!(err.message().contains("did not place"), "{err}");

    // Any brand-new foreign trade on this market is still fatal.
    let new_foreign = trade_json(506, 47, 605, Side::Buy, "100.0", true);
    let err = orders.apply_trades(&[new_foreign], NOW).unwrap_err();
    assert!(err.message().contains("did not place"), "{err}");
}

/// A server's websocket ping is answered with a pong carrying its payload.
/// tungstenite already queued that pong and sent it at the next read; the
/// session now sends it itself, as the other websocket venues do.
#[test]
fn server_ping_frames_are_answered_with_pong() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let _venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    let payload = b"lighter-keepalive".to_vec();
    socket.send_ping(payload.clone());
    assert_eq!(socket.expect_pong(), payload);
}

/// Commands queued while reconnecting and drained at the end of `recover()`
/// are timed as locally answered so their action records are never leaked.
#[test]
fn commands_queued_during_recovery_are_timed() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    // Drain the initial placement's timing.
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("o1".to_owned(), true)]
    );
    api.reply("nextNonce", json!({"code": 200, "nonce": 41}));
    api.reply(
        "accountInactiveOrders",
        json!({"code": 200, "orders": [
            order_json(index, 700, "canceled", "2500.0", "1000.0"),
        ]}),
    );
    let now_ms = now_timestamp_ns() / 1_000_000;
    api.reply(
        "trades",
        json!({"code": 200, "trades": [
            trade_json_at(1, index, 700, Side::Buy, "1000.0", true, now_ms),
        ]}),
    );
    api.reply("account", account_reply("1000.0"));
    // Hold the recovery cancel-all send so `o2` is queued in `commands` before
    // `settle()` completes in one pass and drains `commands.try_recv()`.
    api.hold_sends();
    socket.close();
    api.expect_send();
    venue
        .submit(submit("o2", Side::Buy, 0.0097, 2500.0))
        .unwrap();
    api.release_sends();
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { internal_order_id, reason, .. }
                if internal_order_id.as_str() == "o2"
                    && matches!(reason, RejectReason::Reconnecting(text) if text.contains("reconnecting"))
        )),
        "{events:?}"
    );
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("o2".to_owned(), false)]
    );
}

#[test]
fn a_position_the_fills_do_not_explain_stops_the_venue() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(200));
    api.reply(
        "accountInactiveOrders",
        json!({"code": 200, "orders": [
            order_json(index, 700, "canceled", "2500.0", "1000.0"),
        ]}),
    );
    api.reply("account", account_reply("2000.0"));
    socket.close();
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("but the fills add up to 1000.0"), "{error}");
}

#[test]
fn a_fill_this_strategy_did_not_place_stops_the_venue() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    socket.send(trades(vec![trade_json(1, 77, 700, Side::Buy, "1.0", true)]));
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("did not place"), "{error}");
    // The fatal cancels everything on the market.
    let cancel_all = api.expect_send();
    assert_eq!(cancel_all.txs()[0].0, 16);
}

#[test]
fn dropping_the_venue_with_orders_open_cancels_them() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(1));
    drop(venue);
    let cancel_all = api.expect_send();
    assert_eq!(cancel_all.txs()[0].0, 16);
}

/// A batch the API server refused via WS `{"error":{"code":...,"message":...},"id":...}`:
/// the order is rejected cleanly without triggering `SessionEnd::Fatal`, and
/// the next batch reuses the nonce.
#[test]
fn a_refused_send_rejects_and_the_next_reuses_the_nonce() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    socket.send_replies(vec![
        json!({"error": {"code": 21739, "message": "not enough margin to create the order"}}),
        json!("accept"),
    ]);
    venue
        .submit(submit("o1", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 40);
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Rejected {
            reason: RejectReason::VenueError(_),
            ..
        }]
    ));
    assert!(venue.check_health().is_ok());
    venue
        .submit(submit("o2", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 40);
}

/// Every request is timed, so the strategy writes its action record: those
/// a batch carries when it goes out, with the send's start and answer, and
/// those nothing is sent for as soon as that is known. An order's requests
/// are timed in the order they went out.
#[test]
fn every_request_is_timed_sent_or_not() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    assert!(venue.defers_action_records_until_timing());
    socket.expect_subscription("account_tx");
    socket.hold_sends();
    // Fill the 16-tx in-flight window so subsequent orders queue locally.
    for n in 1..=super::orders::MAX_IN_FLIGHT_TXS {
        venue
            .submit(submit(&format!("w{n}"), Side::Buy, 0.0098, 2500.0))
            .unwrap();
    }
    let mut sent_window = 0;
    while sent_window < super::orders::MAX_IN_FLIGHT_TXS {
        sent_window += socket.expect_send().txs().len();
    }
    // Drain the 16 window timings.
    let window_timings =
        crate::worker::wait_for_timings(&mut venue, super::orders::MAX_IN_FLIGHT_TXS);
    assert!(window_timings.iter().all(|(_, sent)| *sent));

    // While the in-flight window is full:
    // - o2 and its cancel short-circuit locally without hitting the wire (and a
    //   second cancel of o2 is refused as not open);
    // - cancel of already-sent w1 and submit of o3 wait for the next batch;
    // - two requests are refused locally.
    venue
        .submit(submit("o2", Side::Buy, 0.0097, 2500.0))
        .unwrap();
    venue.cancel(cancel("o2")).unwrap();
    venue.cancel(cancel("o2")).unwrap();
    venue.cancel(cancel("w1")).unwrap();
    venue
        .submit(submit("o3", Side::Buy, 0.0096, 2500.0))
        .unwrap();
    venue
        .submit(submit("off-tick", Side::Buy, 0.009705, 2500.0))
        .unwrap();
    venue.cancel(cancel("unknown")).unwrap();
    thread::sleep(Duration::from_millis(100));
    socket.release_sends();
    // Only cancel(w1) and place(o3) go out; o2 never touches the wire.
    // Releasing held replies frees slots as each batch reply arrives, so the
    // two transactions may go out in one 2-tx batch or two 1-tx frames.
    let mut after_window = 0;
    while after_window < 2 {
        after_window += socket.expect_send().txs().len();
    }
    assert_eq!(after_window, 2);

    crate::worker::assert_timings(
        &mut venue,
        [
            ("o2", false),
            ("o2", false),
            ("o2", false),
            ("off-tick", false),
            ("unknown", false),
            ("w1", true),
            ("o3", true),
        ],
    );
}

/// Cancelling a queued unsent order while the in-flight window is full emits
/// `CancelAccepted` immediately, transitions `OrderManager` cleanly to
/// `Canceled`, sends nothing on the wire for it, and times both requests.
#[test]
fn cancelling_unsent_order_while_in_flight_skips_wire_and_updates_order_manager() {
    use monte_actors::OrderIntent;
    use monte_execution::{CancelOrderIdentifier, OrderManager, OrderRequest, OrderStatus};

    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    socket.hold_sends();

    let mut manager =
        OrderManager::new("s").with_cancel_identifier(CancelOrderIdentifier::InternalOrderId);
    // Fill the 16-tx in-flight window so the next order queues locally.
    for n in 1..=super::orders::MAX_IN_FLIGHT_TXS {
        venue
            .submit(submit(&format!("w{n}"), Side::Buy, 0.0098, 2500.0))
            .unwrap();
    }
    let mut sent_window = 0;
    while sent_window < super::orders::MAX_IN_FLIGHT_TXS {
        sent_window += socket.expect_send().txs().len();
    }
    let _ = crate::worker::wait_for_timings(&mut venue, super::orders::MAX_IN_FLIGHT_TXS);

    // Queue o2 while the window is full, then cancel o2 before replies arrive.
    let OrderRequest::Submit(req2) = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: "a2".into(),
                instrument: instrument(),
                side: Side::Buy,
                price: 0.0097,
                quantity: 2500.0,
                post_only: true,
            }],
            NOW + 1,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected submit");
    };
    let id2 = req2.internal_order_id.clone();
    venue.submit(req2).unwrap();
    let OrderRequest::Cancel(c2) = manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: "a2".into(),
                instrument: instrument(),
                internal_order_id: id2.clone(),
            }],
            NOW + 2,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected cancel");
    };
    assert_eq!(
        manager.live_order(&id2).unwrap().status,
        OrderStatus::PendingSubmitAndCancel
    );
    venue.cancel(c2).unwrap();

    // CancelAccepted arrives immediately while the window is still held.
    let evs = wait_for_events(&mut venue, |evs| !evs.is_empty());
    assert!(
        matches!(
            evs.as_slice(),
            [OrderEvent::CancelAccepted { internal_order_id, .. }]
                if internal_order_id == &id2
        ),
        "{evs:?}"
    );
    for event in evs {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(
        manager.live_order(&id2).unwrap().status,
        OrderStatus::Canceled
    );

    // Both o2's submit and cancel are timed locally before replies arrive.
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 2),
        [(id2.to_string(), false), (id2.to_string(), false)]
    );

    // Release held replies; no frame is sent for o2.
    socket.release_sends();
    thread::sleep(Duration::from_millis(50));
    assert!(socket.received.try_recv().is_err());
}

/// While a send is in flight, `account_tx` can deliver the transaction's
/// outcome before the send reply returns. Both status 2 (applied error) and
/// status 0 (dropped, invalidating the cached nonce) must still settle the
/// order instead of being dropped.
#[test]
fn account_tx_arriving_before_send_reply_settles_in_flight_order() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch1 = take(&mut orders);

    // Status 2 arrives before on_send_reply.
    let early_reject = events(
        &mut orders,
        tx_outcome(&batch1.txs[0].hash, 2, "invalid price"),
    );
    assert!(matches!(
        early_reject.as_slice(),
        [OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::InvalidPrice(_),
            ..
        }] if internal_order_id.as_str() == "o1"
    ));
    assert!(orders.open_orders().is_empty());
    // The later Accepted reply does not double-reject or re-insert o1.
    assert!(
        orders
            .on_send_reply(accepted(&batch1), NOW)
            .unwrap()
            .is_empty()
    );
    assert!(orders.open_orders().is_empty());

    // Status 0 arrives before on_send_reply: rejects the order and clears next_nonce.
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    let batch2 = take(&mut orders);
    let dropped = events(&mut orders, tx_outcome(&batch2.txs[0].hash, 0, ""));
    assert!(matches!(
        dropped.as_slice(),
        [OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::VenueError(_),
            ..
        }] if internal_order_id.as_str() == "o2"
    ));
    assert!(orders.needs_nonce());
    assert!(
        orders
            .on_send_reply(accepted(&batch2), NOW)
            .unwrap()
            .is_empty()
    );
    assert!(orders.needs_nonce());
}

/// Closing the command channel while a placement is in flight flushes queued
/// shutdown cancels and waits for in-flight WS replies before exiting, so the
/// in-flight placement cannot race `cancel_everything`'s nonce and queued
/// cancels are not dropped.
#[test]
fn shutdown_waits_for_in_flight_send_and_flushes_queued_cancels() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    socket.hold_sends();

    venue
        .submit(submit("o1", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    let first = socket.expect_send();
    assert_eq!(first.txs()[0].0, 14);
    assert_eq!(first.txs()[0].1["Nonce"], 40);

    // Queue a cancel while o1's placement reply is still held, then drop the
    // venue (closing the command channel).
    venue.cancel(cancel("o1")).unwrap();
    let second = socket.expect_send();
    assert_eq!(second.txs()[0].0, 15);
    assert_eq!(second.txs()[0].1["Nonce"], 41);

    let dropper = thread::spawn(move || drop(venue));
    thread::sleep(Duration::from_millis(50));
    socket.release_sends();
    dropper.join().unwrap();
}

/// An error frame whose `id` does not match any in-flight send (e.g. a
/// connection or subscription error) still ends the session fatally.
#[test]
fn unmatched_ws_error_frame_is_fatal() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    socket.send(json!({"error": {"code": 20001, "message": "subscription failed"}}));
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("subscription failed"), "{error}");
}

/// When an earlier pipelined batch is refused while a later batch is still in
/// flight, the venue pauses new sends (`next_nonce = None`) until the later
/// batch settles and then re-reads `nextNonce` from REST.
#[test]
fn pipelined_refusal_pauses_and_rereads_nonce_after_later_batch_settles() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch1 = take(&mut orders);
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    let batch2 = take(&mut orders);

    let evs = orders
        .on_send_reply_for(
            &batch1.id,
            SendReply::Refused {
                code: Some(21739),
                message: "not enough margin".to_owned(),
            },
            NOW,
        )
        .unwrap();
    assert_eq!(evs.len(), 1);
    assert!(
        orders.needs_nonce(),
        "must re-read nonce after pipelined refusal"
    );
    assert!(orders.has_in_flight());

    let evs2 = orders
        .on_send_reply_for(
            &batch2.id,
            SendReply::Refused {
                code: Some(21104),
                message: "invalid nonce".to_owned(),
            },
            NOW,
        )
        .unwrap();
    assert_eq!(evs2.len(), 1);
    assert!(!orders.has_in_flight());
    assert!(orders.needs_nonce());
}

/// If an earlier pipelined batch is refused (clearing `next_nonce`), a later
/// batch refused with a non-nonce error (such as rate-limiting) must NOT
/// overwrite `next_nonce` back to `Some(batch2.first_nonce)`.
#[test]
fn pipelined_non_nonce_refusal_does_not_overwrite_cleared_nonce() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 0.0098, 2500.0), NOW)
        .unwrap();
    let batch1 = take(&mut orders);
    orders
        .submit(&submit("o2", Side::Buy, 0.0097, 2500.0), NOW)
        .unwrap();
    let batch2 = take(&mut orders);

    orders
        .on_send_reply_for(
            &batch1.id,
            SendReply::Refused {
                code: Some(21739),
                message: "not enough margin".to_owned(),
            },
            NOW,
        )
        .unwrap();
    assert!(orders.needs_nonce());

    orders
        .on_send_reply_for(
            &batch2.id,
            SendReply::Refused {
                code: Some(23000),
                message: "too many requests".to_owned(),
            },
            NOW,
        )
        .unwrap();
    assert!(!orders.has_in_flight());
    assert!(
        orders.needs_nonce(),
        "must not restore batch2's nonce after batch1 was refused"
    );
}

/// Pipelining behind an already in-flight batch caps the new batch at the
/// remaining `MAX_IN_FLIGHT_TXS` window instead of `MAX_BATCH`.
#[test]
fn pipelined_batch_caps_at_remaining_in_flight_window() {
    let mut orders = orders();
    for n in 0..10 {
        orders
            .submit(&submit(&format!("a{n}"), Side::Buy, 0.0098, 2500.0), NOW)
            .unwrap();
    }
    let first = take(&mut orders);
    assert_eq!(first.txs.len(), 10);
    assert_eq!(orders.in_flight_tx_count(), 10);

    for n in 0..10 {
        orders
            .submit(&submit(&format!("b{n}"), Side::Buy, 0.0097, 2500.0), NOW)
            .unwrap();
    }
    let second = take(&mut orders);
    assert_eq!(second.txs.len(), super::orders::MAX_IN_FLIGHT_TXS - 10);
    assert_eq!(
        orders.in_flight_tx_count(),
        super::orders::MAX_IN_FLIGHT_TXS
    );
    assert!(!orders.can_send());
    assert!(orders.has_queued_requests());

    // Once the first batch settles, the remaining 4 queued orders can go out.
    orders
        .on_send_reply_for(&first.id, accepted(&first), NOW)
        .unwrap();
    let third = take(&mut orders);
    assert_eq!(third.txs.len(), 4);
}

/// Whether Lighter reports each order a market's `CancelAllOrders` removes,
/// which a graceful shutdown relies on to end each order. Against mainnet
/// with a funded test account (`LIGHTER_TEST_ACCOUNT`, its API key's private
/// key in `LIGHTER_TEST_KEY` at `LIGHTER_TEST_API_KEY_INDEX`, default 4,
/// with at least $5 of collateral and no resting MON orders): two
/// minimum-size post-only MON bids 10% under the best bid, which cannot
/// fill, then the shutdown's cancels, which go as one `CancelAllOrders`.
/// Each order must come back `CancelAccepted`. Prints every event. Lighter
/// refuses transactions from some jurisdictions. Run with
/// `LIGHTER_TEST_ACCOUNT=... LIGHTER_TEST_KEY=0x... cargo test -p
/// monte-venues lighter::order_entry_tests::live_venue_reports_each_order_a_cancel_all_removes
/// -- --ignored --nocapture`.
#[test]
#[ignore = "trades on Lighter mainnet"]
fn live_venue_reports_each_order_a_cancel_all_removes() {
    use monte_execution::OrderRequest;
    const REST: &str = "https://mainnet.zklighter.elliot.ai";
    let definition = crate::lighter::fetch_definition_blocking(REST, MARKET).unwrap();
    let book: Value = reqwest::blocking::get(format!(
        "{REST}/api/v1/orderBookOrders?market_id={MARKET}&limit=1"
    ))
    .and_then(reqwest::blocking::Response::json)
    .unwrap();
    let best_bid: f64 = book["bids"][0]["price"].as_str().unwrap().parse().unwrap();
    let price = (best_bid * 0.9 * 1e5).round() / 1e5;
    let quantity = (250.0f64).max((11.0 / price * 10.0).ceil() / 10.0);
    let config = LighterLiveConfig {
        key_mode: LighterKeyMode::Legacy,
        instrument: instrument(),
        definition,
        tick_size: 0.00001,
        rest_url: REST.to_owned(),
        websocket_url: "wss://mainnet.zklighter.elliot.ai/stream".to_owned(),
        chain_id: 304,
        api_private_key_hex: std::env::var("LIGHTER_TEST_KEY").expect("set LIGHTER_TEST_KEY"),
        account_index: std::env::var("LIGHTER_TEST_ACCOUNT")
            .expect("set LIGHTER_TEST_ACCOUNT")
            .parse()
            .unwrap(),
        api_key_index: std::env::var("LIGHTER_TEST_API_KEY_INDEX")
            .map_or(4, |index| index.parse().unwrap()),
    };
    let mut venue = super::connect_lighter_live_venue(config).unwrap();
    println!("two bids for {quantity} MON at {price}, 10% under the best bid {best_bid}");
    for (name, offset) in [("cancel-all-1", 0.0), ("cancel-all-2", 0.00001)] {
        venue
            .submit(submit(name, Side::Buy, price - offset, quantity))
            .unwrap();
    }
    let long = |venue: &mut _, done: &dyn Fn(&[OrderEvent]) -> bool| {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut events = Vec::new();
        while Instant::now() < deadline {
            events.extend(ExecutionVenue::poll(venue));
            if done(&events) {
                return events;
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!("timed out; events so far: {events:?}");
    };
    let events = long(&mut venue, &|events| events.len() >= 2);
    println!("after submits: {events:?}");
    assert!(
        events
            .iter()
            .all(|event| matches!(event, OrderEvent::Accepted { .. })),
        "{events:?}"
    );

    let cancel = |id: &str| OrderRequest::Cancel(cancel(id));
    venue
        .send_shutdown_cancels(&[cancel("cancel-all-1"), cancel("cancel-all-2")])
        .unwrap();
    let events = long(&mut venue, &|events| events.len() >= 2);
    println!("after CancelAllOrders: {events:?}");
    let mut cancelled: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            } => Some(internal_order_id.as_str()),
            _ => None,
        })
        .collect();
    cancelled.sort_unstable();
    assert_eq!(cancelled, ["cancel-all-1", "cancel-all-2"], "{events:?}");
    assert!(venue.check_health().is_ok());
}

#[test]
fn ws_message_batch_matches_serde_json_reference() {
    let batch = OutgoingBatch {
        id: "tx-42".to_owned(),
        txs: vec![
            super::tx::SignedTx {
                tx_type: 15,
                tx_info: r#"{"AccountIndex":1,"Sig":"abc/def+123=","Extra":"a\\b"}"#.to_owned(),
                hash: "h1".to_owned(),
                nonce: 1,
            },
            super::tx::SignedTx {
                tx_type: 14,
                tx_info: r#"{"AccountIndex":1,"Price":12345,"Sig":"xyz==","L2TxAttributes":null}"#
                    .to_owned(),
                hash: "h2".to_owned(),
                nonce: 2,
            },
        ],
        requests: Vec::new(),
    };
    let types: Vec<u8> = batch.txs.iter().map(|tx| tx.tx_type).collect();
    let infos: Vec<&str> = batch.txs.iter().map(|tx| tx.tx_info.as_str()).collect();
    let tx_types = serde_json::to_string(&types).unwrap();
    let tx_infos = serde_json::to_string(&infos).unwrap();
    let tx_types_json = serde_json::to_string(&tx_types).unwrap();
    let tx_infos_json = serde_json::to_string(&tx_infos).unwrap();
    let expected = format!(
        r#"{{"type":"jsonapi/sendtxbatch","data":{{"id":"{}","tx_types":{tx_types_json},"tx_infos":{tx_infos_json}}}}}"#,
        batch.id
    );
    assert_eq!(batch.ws_message(), expected);
}

#[test]
fn cancel_all_failure_only_rejects_its_own_orders() {
    let mut orders = orders();
    resting(&mut orders, "a", 281_474_976_710_700);
    resting(&mut orders, "b", 281_474_976_710_701);
    assert_eq!(orders.cancel(&cancel("a")), CancelAction::Queued);
    let first = take(&mut orders);
    send(&mut orders, &first);
    assert!(orders.cancel_all(&[cancel("b")], NOW).is_empty());
    let second = take(&mut orders);
    send(&mut orders, &second);
    // The individual cancel fails while the batch for B is pending.
    // A becomes eligible for the next shutdown round.
    assert_eq!(
        events(
            &mut orders,
            tx_outcome(&first.txs[0].hash, 2, "too many requests")
        )
        .len(),
        1
    );
    assert!(orders.cancel_all(&[cancel("a")], NOW).is_empty());
    let third = take(&mut orders);
    send(&mut orders, &third);
    let rejected = events(
        &mut orders,
        tx_outcome(&second.txs[0].hash, 2, "too many requests"),
    );
    assert!(matches!(
        rejected.as_slice(),
        [OrderEvent::CancelRejected { internal_order_id, .. }] if internal_order_id.as_str() == "b"
    ));
    assert_eq!(orders.cancel(&cancel("a")), CancelAction::Deferred);
    assert_eq!(orders.cancel(&cancel("b")), CancelAction::Queued);
}

fn split_orders() -> LighterOrders {
    let mut o = orders();
    o.add_taker(
        LighterSigner::new(&format!("02{}", "00".repeat(39))).unwrap(),
        5,
        80,
    );
    o
}

#[test]
fn flush_consumes_ready_refill_before_signing_queued_order() {
    let mut o = orders();
    let (mut refill, finish) = super::signing::refill::Refill::controlled();
    o.start_refill(&mut refill).unwrap();
    o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    finish();
    assert!(o.take_for_flush(&mut refill, 0, NOW).unwrap().is_some());
    assert!(!refill.busy());
    // A refill installed after signing would leave one unused entry.
    let mut missing = 0;
    while o.precompute_one().unwrap() {
        missing += 1;
    }
    assert_eq!(missing, super::signing::PRECOMPUTE_POOL_SIZE);
}

#[tokio::test]
async fn split_refill_replenishes_only_the_depleted_taker() {
    let mut o = split_orders();
    while o.precompute_one().unwrap() {}
    o.submit(&ioc("taker", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    assert!(o.take_for(1, NOW).unwrap().is_some());
    assert!(!o.signer().needs_precompute());
    assert!(o.needs_precompute());

    let mut refill = super::signing::refill::Refill::new().unwrap();
    o.start_refill(&mut refill).unwrap();
    let (key, item) = refill.next().await.unwrap();
    assert_eq!(key, 1);
    o.finish_refill(key, item);
    assert!(!o.needs_precompute());
    assert!(!o.signer().needs_precompute());
}

#[test]
fn split_keys_keep_cancels_after_their_placements_and_isolate_nonce_failures() {
    let mut o = split_orders();
    let mut gtc = submit("gtc", Side::Sell, 0.0102, 2500.);
    gtc.post_only = false;
    o.submit(&gtc, NOW).unwrap();
    o.submit(&submit("alo", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    o.submit(&ioc("ioc", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    let maker = take(&mut o);
    let taker = o.take_for(1, NOW).unwrap().unwrap();
    assert_ne!(maker.id, taker.id);
    let placed = txs(&maker);
    assert_eq!(placed.len(), 1);
    assert_eq!(placed[0].1["ApiKeyIndex"], API_KEY);
    assert_eq!(placed[0].1["Nonce"], 40);
    let taken = txs(&taker);
    assert_eq!(taken.len(), 2);
    for (i, (_, tx)) in taken.iter().enumerate() {
        assert_eq!(tx["ApiKeyIndex"], 5);
        assert_eq!(tx["Nonce"], 80 + i);
        assert_ne!(tx["ClientOrderIndex"], placed[0].1["ClientOrderIndex"]);
    }
    assert_eq!(o.cancel(&cancel("alo")), CancelAction::Queued);
    assert_eq!(o.cancel(&cancel("gtc")), CancelAction::Queued);
    let cxl = take(&mut o);
    let other = o.take_for(1, NOW).unwrap().unwrap();
    assert_eq!(txs(&cxl)[0].1["Nonce"], 41);
    assert_eq!(txs(&other)[0].1["Nonce"], 82);
    o.on_send_reply_for(
        &other.id,
        SendReply::Refused {
            code: Some(21104),
            message: "invalid nonce".to_owned(),
        },
        NOW,
    )
    .unwrap();
    o.on_send_reply_for(&taker.id, accepted(&taker), NOW)
        .unwrap();
    o.submit(&ioc("next", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    assert!(o.refresh_needed(1));
    assert!(o.take_for(1, NOW).unwrap().is_none());
    o.submit(&submit("fresh", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    assert_eq!(txs(&take(&mut o))[0].1["Nonce"], 42);
    o.reset_nonce(1, 100);
    assert_eq!(
        txs(&o.take_for(1, NOW).unwrap().unwrap())[0].1["Nonce"],
        100
    );
}

#[test]
fn split_keys_taker_saturation_does_not_block_maker_cancel() {
    let mut o = split_orders();
    o.submit(&submit("alo", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    take(&mut o);
    for i in 0..super::orders::MAX_IN_FLIGHT_TXS {
        o.submit(&ioc(&format!("take{i}"), Side::Buy, 0.0102, 2500.), NOW)
            .unwrap();
        assert!(o.take_for(1, NOW).unwrap().is_some());
    }
    o.submit(&ioc("held", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    assert!(o.take_for(1, NOW).unwrap().is_none());
    o.cancel(&cancel("alo"));
    let batch = take(&mut o);
    assert_eq!(txs(&batch)[0].1["Nonce"], 41);
    assert!(matches!(
        o.lose_connection(NOW).as_slice(),
        [OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::Reconnecting(_),
            ..
        }] if internal_order_id.as_str() == "held"
    ));
    assert!(!o.has_in_flight());
    assert!(!o.has_queued_requests());
}

fn split_live_config(socket: &MockSocket, api: &MockApi) -> LighterLiveConfig {
    let secret = format!("02{}", "00".repeat(39));
    let public = LighterSigner::new(&secret).unwrap().public_key_hex();
    let mut config = live_config(socket, api);
    config.api_key_index = 6;
    config.key_mode = LighterKeyMode::SplitMakerTaker {
        taker_index: 5,
        taker_secret: secret,
    };
    api.reply(
        "apikeys",
        json!({"code":200,"api_keys":[
            {"api_key_index":6,"public_key":TEST_PUBLIC_KEY},
            {"api_key_index":5,"public_key":public}
        ]}),
    );
    api.reply(
        "getMakerOnlyApiKeys",
        json!({"code":200,"api_key_indexes":[6]}),
    );
    api.replies("nextNonce", vec![json!({"nonce":40}), json!({"nonce":80})]);
    config
}

#[test]
fn generic_key_rejects_maker_only_before_startup_cancellation() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut config = split_live_config(&socket, &api);
    config.key_mode = LighterKeyMode::Generic;
    let err = spawn(config, Duration::from_secs(1)).err().unwrap();
    assert!(
        err.message().contains("generic key 6 is maker-only"),
        "{err}"
    );
    assert!(
        !api.requests
            .try_iter()
            .any(|r| r.path == "accountActiveOrders")
    );
    assert_eq!(socket.connection_count(), 0);
}

#[test]
fn unrestricted_generic_key_can_send_iocs() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut config = split_live_config(&socket, &api);
    config.key_mode = LighterKeyMode::Generic;
    api.reply(
        "getMakerOnlyApiKeys",
        json!({"code":200,"api_key_indexes":[5]}),
    );
    let mut venue = spawn(config, Duration::from_secs(1)).unwrap();
    socket.expect_subscription("account_tx");
    venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["ApiKeyIndex"], 6);
}

#[test]
fn split_keys_check_restrictions_before_trading() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let config = split_live_config(&socket, &api);
    api.reply(
        "getMakerOnlyApiKeys",
        json!({"code":200,"api_key_indexes":[5]}),
    );
    let err = spawn(config, Duration::from_secs(1)).err().unwrap();
    assert!(err.message().contains("maker-only"), "{err}");
    assert_eq!(socket.connection_count(), 0);
}

#[test]
fn split_keys_send_on_two_sockets_with_one_account_stream() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(split_live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    socket.expect_subscription("account_tx");
    assert_eq!(socket.connection_count(), 2);
    venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
    let taker = socket.expect_send().txs();
    assert_eq!(taker[0].1["ApiKeyIndex"], 5);
    assert_eq!(taker[0].1["Nonce"], 80);
    venue
        .submit(submit("make", Side::Buy, 0.0098, 2500.))
        .unwrap();
    let maker = socket.expect_send().txs();
    assert_eq!(maker[0].1["ApiKeyIndex"], 6);
    assert_eq!(maker[0].1["Nonce"], 40);
    let index = maker[0].1["ClientOrderIndex"].as_i64().unwrap();
    socket.connections.lock().unwrap()[0]
        .send(MockAction::Text(ws_order(index, 700, "open", "0.0")))
        .unwrap();
    assert!(matches!(
        wait_for_events(&mut venue, |events| !events.is_empty()).as_slice(),
        [OrderEvent::Accepted { .. }]
    ));
}

#[test]
fn split_keys_drop_before_reply_invalidates_only_the_originating_key() {
    let mut o = split_orders();
    o.submit(&ioc("early", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    let batch = o.take_for(1, NOW).unwrap().unwrap();
    let dropped = events(&mut o, tx_outcome(&batch.txs[0].hash, 0, ""));
    assert!(matches!(dropped.as_slice(), [OrderEvent::Rejected { .. }]));
    o.on_send_reply_for(&batch.id, accepted(&batch), NOW)
        .unwrap();
    o.submit(&ioc("later", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    assert!(o.refresh_needed(1));
    assert!(!o.needs_nonce());
    assert!(events(&mut o, tx_outcome(&batch.txs[0].hash, 0, "")).is_empty());
}

/// A transaction accepted but not yet executed may still use its nonce or be
/// dropped, so an early read waits for it. A queued order does not wait.
#[test]
fn an_early_nonce_read_waits_for_transactions_still_executing() {
    let mut o = split_orders();
    let mut batches = Vec::new();
    for id in ["first", "second"] {
        o.submit(&ioc(id, Side::Buy, 0.0102, 2500.), NOW).unwrap();
        batches.push(o.take_for(1, NOW).unwrap().unwrap());
    }
    events(&mut o, tx_outcome(&batches[0].txs[0].hash, 0, ""));
    assert!(o.nonce_unknown(1));
    assert!(!o.early_refresh_needed(1), "both sends await a reply");
    for batch in &batches {
        o.on_send_reply_for(&batch.id, accepted(batch), NOW)
            .unwrap();
    }
    assert!(!o.early_refresh_needed(1), "the second is still executing");
    o.submit(&ioc("third", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    assert!(o.refresh_needed(1));
    events(&mut o, tx_outcome(&batches[1].txs[0].hash, 0, ""));
    assert!(o.early_refresh_needed(1));
    assert!(!o.early_refresh_needed(0), "the maker key's nonce is known");
}

/// A recovery cancel can still execute after trading resumes, so an early
/// read waits for it even once another cancel on the key was dropped.
#[test]
fn an_early_nonce_read_waits_for_recovery_cancels_still_pending() {
    let mut o = split_orders();
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    o.reset_nonce(0, 40);
    o.reset_nonce(1, 80);
    let first = o.cancel_indexes(1, &[index(1)], NOW).unwrap();
    let second = o.cancel_indexes(1, &[index(2)], NOW).unwrap();
    r.reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    r.episode.reply(Reply::Position(0)).unwrap();
    r.episode.reply(Reply::Drained).unwrap();
    r.finish(&mut o);
    events(&mut o, tx_outcome(&second.txs[0].hash, 0, ""));
    assert!(o.nonce_unknown(1));
    assert!(
        !o.early_refresh_needed(1),
        "the first cancel may still execute"
    );
    assert!(!o.early_refresh_needed(0), "the maker key's nonce is known");
    events(&mut o, tx_outcome(&first.txs[0].hash, 2, ""));
    assert!(o.early_refresh_needed(1));
}

/// Start with two keys, reconnect, and return once both keys' nonces have
/// been asked for, with no order sent.
fn reconnect_idle_split_keys(
    socket: &MockSocket,
    api: &MockApi,
    nonce: Value,
) -> crate::worker::WorkerVenue {
    let venue = spawn(split_live_config(socket, api), Duration::from_secs(3)).unwrap();
    socket.expect_subscription("account_tx");
    for _ in 0..2 {
        api.expect("nextNonce");
    }
    api.reply("nextNonce", nonce);
    socket.close();
    for _ in 0..2 {
        api.expect("nextNonce");
    }
    venue
}

#[test]
fn a_reconnect_rereads_nonces_before_an_order_needs_them() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = reconnect_idle_split_keys(&socket, &api, json!({"nonce":90}));
    socket.wait_for_live_heartbeat();
    venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 90);
    assert!(
        api.try_expect("nextNonce", Duration::from_millis(100))
            .is_none(),
        "the order caused another read"
    );
}

#[test]
fn a_failed_early_nonce_read_waits_for_an_order_and_keeps_the_session() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = reconnect_idle_split_keys(&socket, &api, json!("throttle"));
    socket.wait_for_live_heartbeat();
    assert!(
        api.try_expect("nextNonce", Duration::from_millis(100))
            .is_none(),
        "retried without an order"
    );
    api.reply("nextNonce", json!({"nonce":90}));
    venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 90);
    assert!(venue.check_health().is_ok());
    assert_eq!(socket.connection_count(), 4, "reconnected only once");
}

/// An early read that fails or stalls does not cost the order queued
/// meanwhile a reconnect: the order starts its own read.
#[test]
fn an_early_nonce_read_failing_with_an_order_waiting_is_read_again() {
    for stalls in [false, true] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let mut venue = spawn(split_live_config(&socket, &api), Duration::from_secs(3)).unwrap();
        socket.expect_subscription("account_tx");
        for _ in 0..2 {
            api.expect("nextNonce");
        }
        // One key's early read fails at once; the other's is held.
        api.reply("nextNonce", json!("throttle"));
        let held = api.hold_next("nextNonce");
        socket.close();
        for _ in 0..2 {
            api.expect("nextNonce");
        }
        socket.wait_for_live_heartbeat();
        api.reply("nextNonce", json!({"nonce":90}));
        venue
            .submit(submit("make", Side::Buy, 0.0098, 2500.))
            .unwrap();
        venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
        assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 90);
        // Let the other order queue behind the held read.
        thread::sleep(Duration::from_millis(50));
        let _held = stalls.then_some(held);
        assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 90);
        assert!(venue.check_health().is_ok());
        assert_eq!(socket.connection_count(), 4, "reconnected only once");
    }
}

#[test]
fn a_nonce_read_an_order_needs_still_reconnects_when_it_fails() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = reconnect_idle_split_keys(&socket, &api, json!("throttle"));
    socket.expect_subscription("account_tx");
    socket.wait_for_live_heartbeat();
    venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
    socket.expect_subscription("account_tx");
}

/// Startup cancels may never report an outcome. They must not hold back
/// early reads all session, but a late drop still invalidates the nonce.
#[test]
fn startup_cancels_do_not_block_early_nonce_reads() {
    let mut o = split_orders();
    o.reset_nonce(0, 40);
    let startup = o.startup_cancel_batch(&[7, 8], NOW).unwrap();
    events(&mut o, tx_outcome(&startup.txs[0].hash, 0, ""));
    assert!(o.nonce_unknown(0));
    assert!(!o.early_refresh_needed(0), "the second may still execute");
    o.presume_sweeps_resolved();
    assert!(o.early_refresh_needed(0));
    o.reset_nonce(0, 41);
    events(&mut o, tx_outcome(&startup.txs[1].hash, 0, ""));
    assert!(o.early_refresh_needed(0), "the late drop was ignored");
}

#[test]
fn split_keys_cancel_all_cannot_overtake_a_taker_gtc() {
    let mut o = split_orders();
    let mut gtc = submit("gtc", Side::Buy, 0.0098, 2500.);
    gtc.post_only = false;
    o.submit(&gtc, NOW).unwrap();
    o.submit(&submit("alo", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    take(&mut o);
    o.take_for(1, NOW).unwrap().unwrap();
    assert!(o.has_taker_gtc());
    assert!(
        o.cancel_all(&[cancel("gtc"), cancel("alo")], NOW)
            .is_empty()
    );
    let maker = take(&mut o);
    let taker = o.take_for(1, NOW).unwrap().unwrap();
    assert_eq!(txs(&maker)[0].0, super::tx::TX_TYPE_CANCEL_ALL_ORDERS);
    assert_eq!(txs(&taker)[0].0, super::tx::TX_TYPE_CANCEL_ORDER);
    assert_eq!(txs(&taker)[0].1["Nonce"], 81);
    assert_eq!(txs(&taker)[0].1["Index"], index(1));
}

#[test]
fn lost_taker_socket_reconciles_open_maker_order() {
    recover_split_maker(false);
}

#[test]
fn refused_split_sweep_refreshes_the_originating_nonce_before_retry() {
    recover_split_maker(true);
}

fn recover_split_maker(refuse: bool) {
    let (release, wait) = tokio::sync::oneshot::channel();
    let socket = MockSocket::with_taker_gate(Some(wait));
    let api = MockApi::start();
    let mut venue = spawn(split_live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    socket.expect_subscription("account_tx");
    venue
        .submit(submit("make", Side::Buy, 0.0098, 2500.))
        .unwrap();
    let order = socket.expect_send().txs();
    let index = order[0].1["ClientOrderIndex"].as_i64().unwrap();
    socket.connections.lock().unwrap()[0]
        .send(MockAction::Text(ws_order(index, 700, "open", "0.0")))
        .unwrap();
    wait_for_events(&mut venue, |events| !events.is_empty());
    // Only the maker key has an outstanding order.
    api.replies("nextNonce", vec![json!({"nonce":41}), json!({"nonce":47})]);
    if refuse {
        api.replies("sendTx", vec![json!({"code":21104}), json!("accept")]);
    }
    api.reply(
        "accountInactiveOrders",
        json!({"code":200,"orders":[
            order_json(index,700,"canceled","2500.0","0.0")
        ]}),
    );
    socket.close();
    // A stalled secondary handshake cannot delay protection on the maker key.
    let sweep = api
        .try_expect("sendTx", Duration::from_secs(1))
        .expect("maker cancel blocked by taker handshake")
        .txs();
    release.send(()).unwrap();
    assert_eq!(sweep[0].1["Nonce"], 41);
    assert_eq!(sweep[0].1["ApiKeyIndex"], 6);
    assert_eq!(sweep[0].0, super::tx::TX_TYPE_CANCEL_ORDER);
    assert_eq!(sweep[0].1["Index"], index);
    if refuse {
        let retry = api.expect_send().txs();
        assert_eq!(retry[0].1["ApiKeyIndex"], 6);
        assert_eq!(retry[0].1["Index"], index);
        assert_eq!(retry[0].1["Nonce"], 47);
    }
    assert!(matches!(
        wait_for_events(&mut venue, |events| !events.is_empty()).as_slice(),
        [OrderEvent::Expired { .. }]
    ));
    assert!(venue.check_health().is_ok());
    assert_eq!(socket.connection_count(), 4);
}

/// An IOC lost with the connection leaves its nonce unused. Only a cancel on
/// the taker key can use that nonce and prove the IOC never executed.
#[test]
fn lost_split_key_ioc_is_resolved_by_a_cancel_on_the_taker_key() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(split_live_config(&socket, &api), Duration::from_secs(3)).unwrap();
    socket.expect_subscription("account_tx");
    venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
    let place = socket.expect_send().txs();
    assert_eq!(place[0].1["ApiKeyIndex"], 5);
    api.hold_sends();
    socket.close();
    let sweep = api
        .try_expect("sendTx", Duration::from_secs(1))
        .expect("no cancel for the lost IOC")
        .txs();
    assert_eq!(sweep[0].0, super::tx::TX_TYPE_CANCEL_ORDER);
    assert_eq!(sweep[0].1["Index"], place[0].1["ClientOrderIndex"]);
    assert_eq!(sweep[0].1["ApiKeyIndex"], 5);
    assert_eq!(sweep[0].1["Nonce"], place[0].1["Nonce"]);
    let cancel = super::tx::Tx::CancelOrder {
        market_index: MARKET,
        index: sweep[0].1["Index"].as_i64().unwrap(),
    };
    let context = super::tx::TxContext {
        api_key_index: 5,
        ..CONTEXT
    };
    let hash = hex::encode(cancel.message_hash(
        &context,
        sweep[0].1["Nonce"].as_i64().unwrap(),
        sweep[0].1["ExpiredAt"].as_i64().unwrap(),
    ));
    api.reply(
        "tx",
        json!({"code":200, "hash":hash, "status":2, "event_info":"{}"}),
    );
    api.release_sends();
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Rejected {
                reason: RejectReason::Reconnecting(_),
                ..
            }]
        ),
        "{events:?}"
    );
    socket.wait_for_live_heartbeat();
    assert!(venue.check_health().is_ok());
}

/// A filled IOC needs no cancel, so refused cancels must not keep recovery
/// from reading the history that settles it.
#[test]
fn filled_split_key_ioc_is_settled_from_history_while_sends_fail() {
    for failure in ["throttle", "gateway_timeout"] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let mut venue = spawn(split_live_config(&socket, &api), Duration::from_secs(3)).unwrap();
        socket.expect_subscription("account_tx");
        venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
        let place = socket.expect_send().txs();
        let index = place[0].1["ClientOrderIndex"].as_i64().unwrap();
        let now_ms = now_timestamp_ns() / 1_000_000;
        api.reply(
            "accountInactiveOrders",
            json!({"code":200, "orders":[order_json(index, 700, "filled", "2500.0", "2500.0")]}),
        );
        api.reply(
            "trades",
            json!({"code":200, "trades":[
                trade_json_at(1, index, 700, Side::Buy, "2500.0", false, now_ms)
            ]}),
        );
        api.reply("account", account_reply("2500.0"));
        api.reply("sendTx", json!(failure));
        socket.close();
        let events = wait_for_events(&mut venue, |events| events.len() >= 2);
        assert!(
            matches!(
                events.as_slice(),
                [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity, .. }]
                    if *quantity == 2500.0
            ),
            "{failure}: {events:?}"
        );
        socket.wait_for_live_heartbeat();
        assert!(venue.check_health().is_ok(), "{failure}");
    }
}

#[test]
fn split_keys_renew_only_the_authenticated_socket() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (_, begin) = tokio::sync::oneshot::channel();
    let mut venue =
        super::live::spawn_for_renewal(split_live_config(&socket, &api), begin).unwrap();
    socket.expect_subscription("account_tx");
    socket.expect_subscription("account_tx");
    assert_eq!(socket.connection_count(), 3);
    venue.submit(ioc("take", Side::Buy, 0.0102, 2500.)).unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["ApiKeyIndex"], 5);
}

fn open_order_before_renewal(
    socket: &MockSocket,
    api: &MockApi,
) -> (crate::worker::WorkerVenue, ClientIndex) {
    // Renewal waits for the held reply.
    socket.hold_sends();
    let (begin, begun) = tokio::sync::oneshot::channel();
    let mut venue = super::live::spawn_for_renewal(live_config(socket, api), begun).unwrap();
    venue
        .submit(submit("o1", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    begin.send(()).unwrap();
    let index = socket.expect_send().txs()[0].1["ClientOrderIndex"]
        .as_i64()
        .unwrap();
    socket.send(ws_order(index, 700, "open", "0.0"));
    wait_for_events(&mut venue, |events| !events.is_empty());
    (venue, index)
}

/// A fill Lighter sends on the old connection while a renewal opens the new
/// one is applied, not dropped with the old socket.
#[test]
fn renewal_applies_a_fill_sent_on_the_old_connection() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = open_order_before_renewal(&socket, &api);
    let fill = trade_json(1, index, 700, Side::Buy, "1000.0", true);
    *socket.late_on_old.lock().unwrap() = Some(MockAction::Text(trades(vec![fill])));
    socket.release_sends();
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(events.as_slice(), [OrderEvent::Filled { quantity, .. }] if *quantity == 1000.0),
        "{events:?}"
    );
    // Wait for the worker to finish draining and service the replacement.
    socket.send_ping(vec![1]);
    assert_eq!(socket.expect_pong(), vec![1]);
    assert_eq!(socket.connection_count(), 2);
    venue.check_health().unwrap();
}

fn assert_renewal_recovers_missed_fill(action: MockAction) {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = open_order_before_renewal(&socket, &api);
    api.reply(
        "accountInactiveOrders",
        json!({"code": 200, "orders": [
            order_json(index, 700, "canceled", "2500.0", "1000.0"),
        ]}),
    );
    let now_ms = now_timestamp_ns() / 1_000_000;
    api.reply(
        "trades",
        json!({"code": 200, "trades": [
            trade_json_at(1, index, 700, Side::Buy, "1000.0", true, now_ms),
        ]}),
    );
    api.reply("account", account_reply("1000.0"));
    *socket.late_on_old.lock().unwrap() = Some(action);
    socket.release_sends();

    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 1000.0),
        "{events:?}"
    );
    assert_eq!(socket.connection_count(), 3);
    venue.check_health().unwrap();
}

#[test]
fn renewal_recovers_a_missed_fill_when_the_peer_closes_before_subscription() {
    assert_renewal_recovers_missed_fill(MockAction::CloseAndWait);
}

#[test]
fn renewal_recovers_a_missed_fill_after_an_abrupt_disconnect() {
    assert_renewal_recovers_missed_fill(MockAction::Abort);
}

#[test]
fn renewal_recovers_a_missed_fill_after_a_malformed_frame() {
    assert_renewal_recovers_missed_fill(MockAction::Text(json!({"type": 42})));
}

#[test]
fn renewal_recovers_a_missed_fill_when_the_old_socket_stalls() {
    assert_renewal_recovers_missed_fill(MockAction::Stall);
}

#[test]
fn split_keys_recovery_targets_only_old_orders_on_each_key() {
    let mut o = split_orders();
    let mut gtc = submit("gtc", Side::Buy, 0.0098, 2500.);
    gtc.post_only = false;
    o.submit(&gtc, NOW).unwrap();
    o.submit(&submit("alo", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    o.submit(&ioc("ioc", Side::Buy, 0.0102, 2500.), NOW)
        .unwrap();
    take(&mut o);
    o.take_for(1, NOW).unwrap().unwrap();
    o.lose_connection(NOW);
    let mut recovery = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    let actions = recovery.episode.reply(Reply::Connected).unwrap();
    let [Action::CancelByKey(targets)] = actions.as_slice() else {
        panic!("{actions:?}")
    };
    assert_eq!(recovery.targets(&targets[&0]), [index(2)]);
    assert_eq!(recovery.targets(&targets[&1]), [index(1)]);
    // The first read does not settle the IOC, so the next sweep includes it.
    let (_, actions) = recovery
        .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    let [Action::CancelByKey(targets)] = actions.as_slice() else {
        panic!("{actions:?}")
    };
    for (key, expected) in [(0, vec![index(2)]), (1, vec![index(1), index(3)])] {
        o.reset_nonce(key, 91);
        let indexes = recovery.targets(&targets[&key]);
        assert_eq!(indexes, expected);
        let batch = o.cancel_indexes(key, &indexes, NOW).unwrap();
        for (offset, (tx, expected)) in txs(&batch).iter().zip(expected).enumerate() {
            assert_eq!(tx.0, super::tx::TX_TYPE_CANCEL_ORDER);
            assert_eq!(tx.1["Index"], expected);
            assert_eq!(tx.1["Nonce"], 91 + offset);
            assert_eq!(tx.1["ApiKeyIndex"], if key == 0 { API_KEY } else { 5 });
        }
    }
}
#[test]
fn recovery_converges_across_trade_terminal_and_reconnect_schedules() {
    // Each pass can deliver either fact, both or neither. Replay both at
    // the end, including after publication, on a fresh connection.
    for schedule in 0..16 {
        let mut orders = orders();
        let index = resting(&mut orders, "maker", 700);
        orders.lose_connection(NOW);
        let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
        recovery.episode.reply(Reply::Connected).unwrap();
        let end = order_json(index, 700, "canceled", "2500.0", "500.0");
        let fill = trade_json(1, index, 700, Side::Buy, "500.0", true);
        let mut published = Vec::new();
        for mask in [schedule & 3, schedule >> 2, 3] {
            let history = if mask & 1 != 0 {
                vec![end.clone()]
            } else {
                vec![]
            };
            let trades = if mask & 2 != 0 {
                vec![fill.clone(), fill.clone()]
            } else {
                vec![]
            };
            let (events, _) = recovery
                .reconcile(&mut orders, Some(vec![]), Some(history), Some(trades), NOW)
                .unwrap();
            published.extend(plain(events));
            if published.len() < 2 {
                assert_eq!(recovery.episode.step, Some(Step::Read));
            }
            if recovery.episode.step == Some(Step::Position) && published.len() == 2 {
                // Reconnect below even if only the position read is pending.
                assert!(!orders.has_open_orders());
            }
            recovery.episode.lost().unwrap();
            recovery.episode.reply(Reply::Connected).unwrap();
        }
        assert!(
            matches!(
                published.as_slice(),
                [
                    OrderEvent::Filled {
                        quantity: 500.0,
                        ..
                    },
                    OrderEvent::Expired { .. }
                ]
            ),
            "schedule {schedule}: {published:?}"
        );
        recovery
            .reconcile(&mut orders, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap();
        assert_eq!(recovery.episode.step, Some(Step::Position));
        recovery
            .episode
            .reply(Reply::Position(orders.position()))
            .unwrap();
        assert_eq!(recovery.episode.step, Some(Step::Drain));
        recovery.episode.reply(Reply::Drained).unwrap();
        assert_eq!(recovery.episode.step, None);
    }
}

#[test]
fn recovery_retains_a_terminal_report_across_failed_reads_and_checks_replays() {
    let mut orders = orders();
    let index = resting(&mut orders, "maker", 700);
    orders.lose_connection(NOW);
    let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
    recovery.episode.reply(Reply::Connected).unwrap();
    let history = vec![order_json(index, 700, "canceled", "2500.0", "500.0")];
    let (events, _) = recovery
        .reconcile(&mut orders, None, Some(history), None, NOW)
        .unwrap();
    assert!(events.is_empty());
    let trade = trade_json(1, index, 700, Side::Buy, "500.0", true);
    let (events, _) = recovery
        .reconcile(&mut orders, None, Some(vec![]), Some(vec![trade]), NOW)
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(recovery.episode.step, Some(Step::Read));
    let changed = trade_json(1, index, 700, Side::Buy, "600.0", true);
    let error = recovery
        .reconcile(
            &mut orders,
            Some(vec![]),
            Some(vec![]),
            Some(vec![changed]),
            NOW,
        )
        .unwrap_err();
    assert!(error.message().contains("conflicting trade ID"), "{error}");
}

#[test]
fn reconnect_does_not_write_off_a_sent_order_on_timeout() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(200)).unwrap();
    socket.expect_subscription("account_tx");
    venue
        .submit(submit("unknown", Side::Buy, 0.0098, 2500.))
        .unwrap();
    socket.expect_send();
    socket.close();
    api.expect_send();
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("recovery deadline exceeded"), "{error}");
}

#[test]
fn generated_recovery_history() {
    for schedule in crate::recovery::generated::schedules() {
        let mut tracker = orders();
        let index = resting(&mut tracker, "a", 700);
        tracker.lose_connection(NOW);
        let mut recovery = Recovery::start(&mut tracker, RecoveryLimits::default()).unwrap();
        recovery.episode.reply(Reply::Connected).unwrap();
        schedule.replay("a", 500., true, |page| {
            page.interrupt(&mut recovery.episode);
            let trades = page
                .trades()
                .map(|id| trade_json(id as i64, index, 700, Side::Buy, "500.0", true))
                .collect();
            let rows = page
                .cancellations()
                .map(|_| order_json(index, 700, "canceled", "2500.0", "1000.0"))
                .collect();
            let (events, _) = recovery
                .reconcile(&mut tracker, Some(vec![]), Some(rows), Some(trades), NOW)
                .unwrap();
            (plain(events), recovery.episode.step == Some(Step::Position))
        });
        assert_eq!(tracker.position(), 10000);
        recovery.episode.reply(Reply::Position(10000)).unwrap();
        recovery.episode.reply(Reply::Drained).unwrap();
        assert_eq!(recovery.episode.step, None);
    }
}

#[test]
fn stalled_inactive_orders_keeps_market_protected() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    api.reply(
        "accountInactiveOrders",
        json!({"orders":[
            order_json(index,700,"canceled","2500.0","1000.0")
        ]}),
    );
    api.reply("account", account_reply("1000.0"));
    let hold = api.hold_next("accountInactiveOrders");
    socket.close();
    assert_eq!(
        api.expect_send().txs()[0].0,
        super::tx::TX_TYPE_CANCEL_ALL_ORDERS
    );
    api.expect("accountInactiveOrders");
    assert_eq!(
        api.expect_send().txs()[0].0,
        super::tx::TX_TYPE_CANCEL_ALL_ORDERS
    );
    drop(hold);
    assert!(matches!(
        wait_for_events(&mut venue, |events| !events.is_empty()).as_slice(),
        [OrderEvent::Expired { .. }]
    ));
    venue.check_health().unwrap();
}

#[test]
fn stalled_split_sweep_does_not_block_the_other_key() {
    for route in ["nextNonce", "sendTx"] {
        check_split_sweep(route);
    }
}

fn check_split_sweep(route: &str) {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(split_live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    socket.expect_subscription("account_tx");
    let mut gtc = submit("take", Side::Buy, 0.0098, 2500.);
    gtc.post_only = false;
    venue.submit(gtc).unwrap();
    let take = socket.expect_send().txs()[0].1["ClientOrderIndex"]
        .as_i64()
        .unwrap();
    venue
        .submit(submit("make", Side::Buy, 0.0098, 2500.))
        .unwrap();
    let make = socket.expect_send().txs()[0].1["ClientOrderIndex"]
        .as_i64()
        .unwrap();
    for (index, oid) in [(take, 700), (make, 701)] {
        socket.connections.lock().unwrap()[0]
            .send(MockAction::Text(ws_order(index, oid, "open", "0.0")))
            .unwrap();
    }
    wait_for_events(&mut venue, |events| events.len() == 2);
    api.replies("nextNonce", vec![json!({"nonce":41}), json!({"nonce":81})]);
    api.reply(
        "accountInactiveOrders",
        json!({"orders":[
            order_json(take,700,"canceled","2500.0","0.0"),
            order_json(make,701,"canceled","2500.0","0.0")
        ]}),
    );
    let mut hold = Some(api.hold_next(route));
    socket.close();
    let mut cancels = vec![];
    for _ in 0..2 {
        let send = api
            .try_expect("sendTx", Duration::from_secs(1))
            .expect("other key stalled");
        let (kind, tx) = &send.txs()[0];
        assert_eq!(*kind, super::tx::TX_TYPE_CANCEL_ORDER);
        cancels.push((
            tx["ApiKeyIndex"].as_u64().unwrap(),
            tx["Index"].as_i64().unwrap(),
        ));
        if route == "nextNonce" {
            drop(hold.take());
        }
    }
    cancels.sort();
    assert_eq!(cancels, [(5, take), (6, make)]);
    drop(hold);
    wait_for_events(&mut venue, |events| events.len() == 2);
    venue.check_health().unwrap();
}

#[test]
fn shutdown_interrupts_recovery_io_and_sweeps_with_a_fresh_nonce() {
    for route in ["accountInactiveOrders", "sendTx"] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let (venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(10));
        api.replies("nextNonce", vec![json!({"nonce":41}), json!({"nonce":48})]);
        let hold = api.hold_next(route);
        socket.close();
        assert_eq!(api.expect_send().txs()[0].1["Nonce"], 41);
        if route == "accountInactiveOrders" {
            api.expect(route);
        }
        crate::live_session::drop_during_recovery(venue);
        let sweep = api.expect_send().txs();
        assert_eq!(sweep[0].0, super::tx::TX_TYPE_CANCEL_ALL_ORDERS);
        assert_eq!(sweep[0].1["Nonce"], 48);
        drop(hold);
    }
}

#[test]
fn shutdown_sweeps_both_keys_while_one_nonce_read_is_stalled() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(split_live_config(&socket, &api), Duration::from_secs(10)).unwrap();
    socket.expect_subscription("account_tx");
    let mut gtc = submit("take", Side::Buy, 0.0098, 2500.);
    gtc.post_only = false;
    venue.submit(gtc).unwrap();
    let index = socket.expect_send().txs()[0].1["ClientOrderIndex"]
        .as_i64()
        .unwrap();
    socket.connections.lock().unwrap()[0]
        .send(MockAction::Text(ws_order(index, 700, "open", "0.0")))
        .unwrap();
    wait_for_events(&mut venue, |events| !events.is_empty());
    let held = api.hold_next("nextNonce");
    let dropper = thread::spawn(move || drop(venue));
    let first = api
        .try_expect("sendTx", Duration::from_secs(1))
        .expect("both keys stalled");
    drop(held);
    let second = api.expect_send();
    dropper.join().unwrap();
    let mut keys = [first, second].map(|request| {
        let (kind, tx) = &request.txs()[0];
        assert_eq!(*kind, super::tx::TX_TYPE_CANCEL_ALL_ORDERS);
        tx["ApiKeyIndex"].as_u64().unwrap()
    });
    keys.sort();
    assert_eq!(keys, [5, 6]);
}

#[test]
fn stalled_retry_read_preserves_the_position_mismatch() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(500));
    api.reply(
        "accountInactiveOrders",
        json!({"code": 200, "orders": [
            order_json(index, 700, "canceled", "2500.0", "1000.0"),
        ]}),
    );
    api.reply("account", account_reply("2000.0"));
    socket.close();
    api.expect_send();
    api.expect("account");
    let hold = api.hold_next("accountInactiveOrders");
    api.expect("accountInactiveOrders");
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("but the fills add up to 1000.0"), "{error}");
    drop(hold);
}

#[test]
fn recovery_keeps_socket_only_closure_across_another_disconnect() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(3));
    socket.close();
    api.expect_send();
    socket.expect_subscription("account_tx");
    // Neither REST page contains the cancellation or the last execution.
    socket.send(ws_order(index, 700, "canceled", "1500.0"));
    socket.send_ping(vec![42]);
    assert_eq!(socket.expect_pong(), [42]);
    socket.close();
    socket.expect_subscription("account_tx");
    api.reply("account", account_reply("1500.0"));
    let trade = trade_json(2, index, 700, Side::Buy, "500.0", true);
    socket.send(trades(vec![trade.clone(), trade]));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 500.0
        ),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

#[test]
fn recovery_subscription_evidence_cannot_certify_rest_coverage() {
    let mut orders = orders();
    let index = resting(&mut orders, "maker", 700);
    orders.lose_connection(NOW);
    let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
    let mut prior = trades(vec![trade_json(9, 99, 123, Side::Sell, "500.0", true)]);
    prior["type"] = json!("subscribed/account_all_trades");
    recovery.observe(prior, &orders);
    let mut end = ws_order(index, 700, "canceled", "500.0");
    end["type"] = json!("subscribed/account_orders");
    recovery.observe(end, &orders);
    let trade = trade_json(1, index, 700, Side::Buy, "500.0", true);
    recovery.observe(trades(vec![trade.clone()]), &orders);
    recovery.episode.reply(Reply::Connected).unwrap();
    let (events, _) = recovery
        .reconcile(&mut orders, Some(vec![]), None, None, NOW)
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(recovery.episode.step, Some(Step::Read));
    let (events, _) = recovery
        .reconcile(
            &mut orders,
            Some(vec![]),
            Some(vec![]),
            Some(vec![trade]),
            NOW,
        )
        .unwrap();
    assert!(events.is_empty());
    assert_eq!(recovery.episode.step, Some(Step::Position));
}

#[test]
fn later_recovery_validates_trades_even_after_the_order_is_gone() {
    let mut orders = orders();
    let index = resting(&mut orders, "maker", 700);
    let original = trade_json(1, index, 700, Side::Buy, "2500.0", true);
    assert_eq!(events(&mut orders, trades(vec![original.clone()])).len(), 1);
    assert!(orders.open_orders().is_empty());
    let position = orders.position();
    for (field, value) in [
        ("size", json!("500.0")),
        ("bid_client_id", json!(index + 1)),
        ("bid_id", json!(701)),
        ("price", json!("0.00981")),
        ("is_maker_ask", json!(true)),
        ("maker_fee", json!(100)),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
        recovery.episode.reply(Reply::Connected).unwrap();
        let err = recovery
            .reconcile(
                &mut orders,
                Some(vec![]),
                Some(vec![]),
                Some(vec![changed.clone()]),
                NOW,
            )
            .unwrap_err();
        assert!(
            err.message().contains("conflicting trade ID"),
            "{field}: {err}"
        );
        assert!(orders.on_message(&trades(vec![changed]), NOW).is_err());
        assert_eq!(orders.position(), position);
    }
    let mut equivalent = original;
    equivalent["size"] = json!("2500.00");
    equivalent["price"] = json!("0.009800");
    assert!(events(&mut orders, trades(vec![equivalent])).is_empty());
}

#[test]
fn recovery_checks_the_whole_trade_batch_before_mutating_inventory() {
    let mut orders = orders();
    let index = resting(&mut orders, "maker", 700);
    let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
    recovery.episode.reply(Reply::Connected).unwrap();
    let first = trade_json(1, index, 700, Side::Buy, "500.0", true);
    let mut invalid = trade_json(2, index, 700, Side::Buy, "500.0", true);
    invalid["price"] = json!("invalid");
    assert!(
        recovery
            .reconcile(&mut orders, None, None, Some(vec![first, invalid]), NOW)
            .is_err()
    );
    assert_eq!(orders.position(), 0);
    assert!(!recovery.episode.manager.tracks_trade("1"));
}

#[test]
fn conflicting_socket_and_rest_prices_reject_the_recovery_batch() {
    let mut orders = orders();
    let index = resting(&mut orders, "maker", 700);
    let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
    recovery.episode.reply(Reply::Connected).unwrap();
    let trade = trade_json(1, index, 700, Side::Buy, "500.0", true);
    let mut changed = trade.clone();
    changed["price"] = json!("0.00981");
    recovery.observe(trades(vec![changed]), &orders);
    let error = recovery
        .reconcile(&mut orders, None, None, Some(vec![trade]), NOW)
        .unwrap_err();
    assert!(error.message().contains("conflicting trade ID"));
    assert_eq!(orders.position(), 0);
}

#[test]
fn socket_update_supersedes_a_stalled_recovery_position_check() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(3));
    api.reply(
        "accountInactiveOrders",
        json!({"orders": [
            order_json(index, 700, "canceled", "2500.0", "1000.0")
        ]}),
    );
    api.reply("account", account_reply("1000.0"));
    let hold = api.hold_next("account");
    socket.close();
    api.expect_send();
    api.expect("account");
    // A new report contradicts the published closure. The stale position
    // response stays blocked until the worker has rejected the contradiction.
    socket.send(ws_order(index, 700, "canceled", "1500.0"));
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("inconsistent terminal quantity"), "{error}");
    drop(hold);
}

#[test]
fn queued_report_contradicting_rest_prevents_expiry() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(3));
    api.reply(
        "accountInactiveOrders",
        json!({"orders": [
            order_json(index, 700, "canceled", "2500.0", "1000.0")
        ]}),
    );
    let hold = api.hold_next("accountInactiveOrders");
    socket.close();
    api.expect_send();
    api.expect("accountInactiveOrders");
    // Flush the socket update before releasing the blocked REST read.
    let (sent, flushed) = std_mpsc::channel();
    socket
        .connections
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .send(MockAction::TextAndConfirm(
            ws_order(index, 700, "canceled", "1500.0"),
            sent,
        ))
        .unwrap();
    flushed.recv_timeout(Duration::from_secs(2)).unwrap();
    drop(hold);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let events = venue.poll();
        assert!(
            events.is_empty(),
            "published a disputed closure: {events:?}"
        );
        if let Err(error) = venue.check_health() {
            assert!(
                error.to_string().contains("inconsistent terminal quantity"),
                "{error}"
            );
            assert!(venue.poll().is_empty());
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn lost_rest_sweep_does_not_block_sends_after_a_live_refusal() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, index) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(3));
    api.replies("sendTx", vec![json!("disconnect"), json!("accept")]);
    api.replies("nextNonce", vec![json!({"nonce":41}), json!({"nonce":42})]);
    api.reply(
        "accountInactiveOrders",
        json!({"orders": [
            order_json(index, 700, "canceled", "2500.0", "1000.0")
        ]}),
    );
    api.reply("account", account_reply("1000.0"));
    socket.close();
    for nonce in [41, 42] {
        assert_eq!(api.expect_send().txs()[0].1["Nonce"], nonce);
    }
    wait_for_events(&mut venue, |events| !events.is_empty());
    api.expect("account");
    socket.wait_for_live_heartbeat();
    socket.send_replies(vec![json!({"error":{"code":21739,"message":"margin"}})]);
    venue
        .submit(submit("o2", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 43);
    wait_for_events(&mut venue, |events| !events.is_empty());
    venue
        .submit(submit("o3", Side::Buy, 0.0098, 2500.0))
        .unwrap();
    assert_eq!(socket.expect_send().txs()[0].1["Nonce"], 43);
}

#[test]
fn optional_trade_facts_survive_sparse_replays() {
    for field in ["is_maker_ask", "maker_fee"] {
        for same_batch in [true, false] {
            let mut orders = orders();
            let index = resting(&mut orders, "maker", 700);
            let full = trade_json(1, index, 700, Side::Buy, "500.0", true);
            let mut sparse = full.clone();
            sparse.as_object_mut().unwrap().remove(field);
            let mut conflict = full.clone();
            conflict[field] = if field == "maker_fee" {
                json!(100)
            } else {
                json!(true)
            };
            let rows = if same_batch {
                vec![sparse, full, conflict]
            } else {
                assert_eq!(events(&mut orders, trades(vec![sparse])).len(), 1);
                assert!(events(&mut orders, trades(vec![full])).is_empty());
                vec![conflict]
            };
            let before = orders.position();
            let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
            recovery.episode.reply(Reply::Connected).unwrap();
            let error = recovery
                .reconcile(&mut orders, None, None, Some(rows), NOW)
                .unwrap_err();
            assert!(error.message().contains("conflicting trade ID"));
            assert_eq!(orders.position(), before);
        }
    }
}

#[test]
fn recovery_rechecks_the_book_after_an_unmanaged_socket_open() {
    for still_open in [true, false] {
        let mut orders = orders();
        orders.lose_connection(NOW);
        let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
        recovery.episode.reply(Reply::Connected).unwrap();
        recovery.observe(ws_order(42, 700, "open", "0.0"), &orders);
        let (events, _) = recovery
            .reconcile(&mut orders, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap();
        assert!(events.is_empty());
        assert_eq!(recovery.episode.step, Some(Step::Read));
        let active = if still_open {
            vec![order_json(42, 700, "open", "2500.0", "0.0")]
        } else {
            vec![]
        };
        let result = recovery.reconcile(&mut orders, Some(active), Some(vec![]), Some(vec![]), NOW);
        if still_open {
            assert!(
                result
                    .unwrap_err()
                    .message()
                    .contains("unmanaged open Lighter order")
            );
        } else {
            // A delayed update is harmless once a subsequent read confirms absence.
            result.unwrap();
            assert_eq!(recovery.episode.step, Some(Step::Position));
        }
    }
}

#[test]
fn replayed_trade_must_agree_with_the_recovered_order_index() {
    for replay_id in [701, 700] {
        let mut orders = orders();
        orders
            .submit(&submit("maker", Side::Buy, 0.0098, 2500.0), NOW)
            .unwrap();
        let batch = take(&mut orders);
        send(&mut orders, &batch);
        let placed: Value = serde_json::from_str(&batch.txs[0].tx_info).unwrap();
        let index = placed["ClientOrderIndex"].as_i64().unwrap();
        let replay = trade_json(1, index, replay_id, Side::Buy, "500.0", true);
        let mut sparse = replay.clone();
        sparse.as_object_mut().unwrap().remove("bid_id");
        assert_eq!(events(&mut orders, trades(vec![sparse])).len(), 2);
        let before = orders.position();
        orders.lose_connection(NOW);
        let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
        recovery.episode.reply(Reply::Connected).unwrap();
        let end = order_json(index, 700, "canceled", "2500.0", "500.0");
        let result = recovery.reconcile(
            &mut orders,
            Some(vec![]),
            Some(vec![end]),
            Some(vec![replay]),
            NOW,
        );
        if replay_id == 700 {
            assert_eq!(result.unwrap().0.len(), 1);
            assert_eq!(recovery.episode.step, Some(Step::Position));
        } else {
            assert!(
                result
                    .unwrap_err()
                    .message()
                    .contains("conflicting Lighter order indexes")
            );
            assert_eq!(orders.open_orders().len(), 1);
        }
        assert_eq!(orders.position(), before);
    }
}

#[test]
fn recovery_waits_for_trades_on_a_margin_cancel_before_acknowledgment() {
    for filled in ["1000.0", "0.0"] {
        let mut orders = orders();
        orders
            .submit(&ioc("i1", Side::Sell, 0.0097, 2500.0), NOW)
            .unwrap();
        let batch = take(&mut orders);
        send(&mut orders, &batch);
        orders.lose_connection(NOW);
        let mut recovery = Recovery::start(&mut orders, RecoveryLimits::default()).unwrap();
        recovery.episode.reply(Reply::Connected).unwrap();
        let oid = 281_474_976_710_700;
        let mut end = order_json(
            index(1),
            oid,
            "canceled-margin-not-allowed",
            "2500.0",
            filled,
        );
        end["is_ask"] = json!(true);
        end["time_in_force"] = json!("immediate-or-cancel");
        let (events, _) = recovery
            .reconcile(
                &mut orders,
                Some(vec![]),
                Some(vec![end]),
                Some(vec![]),
                NOW,
            )
            .unwrap();
        if filled == "0.0" {
            assert!(matches!(
                plain(events).as_slice(),
                [OrderEvent::Rejected { .. }]
            ));
            assert_eq!(orders.position(), 0);
        } else {
            assert!(matches!(
                plain(events).as_slice(),
                [OrderEvent::Accepted { .. }]
            ));
            assert_eq!(recovery.episode.step, Some(Step::Read));
            let trade = trade_json(3, index(1), oid, Side::Sell, filled, false);
            let (events, _) = recovery
                .reconcile(
                    &mut orders,
                    Some(vec![]),
                    Some(vec![]),
                    Some(vec![trade]),
                    NOW,
                )
                .unwrap();
            assert!(matches!(plain(events).as_slice(),
                [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 1000.0));
            assert_eq!(orders.position(), -10_000);
        }
        assert_eq!(recovery.episode.step, Some(Step::Position));
        assert!(orders.open_orders().is_empty());
    }
}

#[test]
fn recovery_requires_applied_sweep_on_same_key_and_nonce() {
    let mut o = split_orders();
    o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    let place = take(&mut o);
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    let nonce = place.txs[0].nonce;
    for (key, n, status) in [
        (1, nonce, 2),
        (0, nonce + 1, 2),
        (0, nonce, 0),
        (0, nonce, 1),
        (0, nonce, 2),
    ] {
        o.reset_nonce(key, n);
        let sweep = o.cancel_indexes(key, &[index(1)], NOW).unwrap();
        let hash = format!("0x{}", sweep.txs[0].hash);
        r.observe(tx_outcome(&hash, status, "order not found"), &o);
        let (events, _) = r
            .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap();
        if key == 0 && n == nonce && status == 2 {
            assert!(matches!(
                plain(events).as_slice(),
                [OrderEvent::Rejected {
                    reason: RejectReason::Reconnecting(_),
                    ..
                }]
            ));
            assert_eq!(r.episode.step, Some(Step::Position));
        } else {
            assert!(events.is_empty());
            assert_eq!(r.episode.step, Some(Step::Read));
        }
    }
}

#[test]
fn recovery_matches_placement_failures_and_keeps_checking_history() {
    for (status, error) in [(0, ""), (2, "invalid price")] {
        let mut o = orders();
        o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
            .unwrap();
        let place = take(&mut o);
        send(&mut o, &place);
        o.lose_connection(NOW);
        let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
        r.episode.reply(Reply::Connected).unwrap();
        let hash = &place.txs[0].hash;
        r.observe(tx_outcome("other", status, error), &o);
        r.observe(tx_outcome(hash, 1, ""), &o);
        let (events, _) = r
            .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap();
        assert!(events.is_empty());
        assert_eq!(r.episode.step, Some(Step::Read));
        let mut outcome = tx_outcome(hash, status, error);
        if status == 2 {
            outcome["txs"][0]["transaction_time"] = json!(123456);
        }
        r.observe(outcome.clone(), &o);
        r.observe(outcome, &o);
        let (events, _) = r.reconcile(&mut o, Some(vec![]), None, None, NOW).unwrap();
        assert_eq!(events[0].venue_ts, (status == 2).then_some(123456000));
        assert!(matches!(
            plain(events).as_slice(),
            [OrderEvent::Rejected { .. }]
        ));
        assert_eq!(r.episode.step, Some(Step::Read));
        let (events, _) = r
            .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap();
        assert!(events.is_empty());
        assert_eq!(r.episode.step, Some(Step::Position));
    }
}

#[test]
fn recovery_refuses_transaction_failure_conflicting_with_open_order() {
    let mut o = orders();
    o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    let place = take(&mut o);
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    r.observe(tx_outcome(&place.txs[0].hash, 0, ""), &o);
    let active = order_json(index(1), 700, "open", "2500.0", "0.0");
    assert!(
        r.reconcile(&mut o, Some(vec![active]), Some(vec![]), Some(vec![]), NOW)
            .is_err()
    );
    assert!(o.has_open_orders());
}

#[test]
fn reconnect_resolves_lost_submission_from_applied_cancel_by_hash() {
    recover_from_original_cancel("accept");
}

#[test]
fn gateway_timeout_keeps_the_original_cancel_eligible_for_lookup() {
    recover_from_original_cancel("gateway_timeout");
}

#[test]
fn malformed_success_keeps_the_original_cancel_eligible_for_lookup() {
    recover_from_original_cancel("malformed");
}

fn recover_from_original_cancel(first_reply: &str) {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(3)).unwrap();
    socket.expect_subscription("account_tx");
    venue
        .submit(submit("unknown", Side::Buy, 0.0098, 2500.))
        .unwrap();
    let place = socket.expect_send().txs();
    api.replies("sendTx", vec![json!(first_reply), json!("accept")]);
    api.hold_sends();
    socket.close();
    let sweep = api.expect_send().txs();
    api.reply("nextNonce", json!({"nonce":41}));
    assert_eq!(place[0].1["Nonce"], sweep[0].1["Nonce"]);
    let cancel = super::tx::Tx::CancelAllOrders {
        market_index: Some(MARKET),
    };
    let hash = hex::encode(cancel.message_hash(
        &CONTEXT,
        sweep[0].1["Nonce"].as_i64().unwrap(),
        sweep[0].1["ExpiredAt"].as_i64().unwrap(),
    ));
    api.reply(
        "tx",
        json!({"code":200, "hash":hash, "status":2, "event_info":"{}"}),
    );
    api.release_sends();
    if first_reply != "accept" {
        // The original cancel consumed nonce 40. Only its history can
        // exclude the placement, since the retry uses a different nonce.
        let retry = api.expect_send().txs();
        assert_eq!(retry[0].1["Nonce"], 41);
    }
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Rejected {
                reason: RejectReason::Reconnecting(_),
                ..
            }]
        ),
        "{events:?}"
    );
    socket.wait_for_live_heartbeat();
    // There may be several concurrent lookups. Their arrival order is arbitrary.
    assert!(
        api.requests
            .try_iter()
            .any(|r| { r.path == "tx" && r.fields["by"] == "hash" && r.fields["value"] == hash })
    );
    assert!(venue.check_health().is_ok());
}

#[test]
fn applied_placement_without_order_history_stays_unresolved() {
    let mut o = orders();
    o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    let place = take(&mut o);
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    o.set_next_nonce(place.txs[0].nonce + 1);
    let sweep = o.cancel_all_batch(0, NOW).unwrap();
    r.observe(tx_outcome(&place.txs[0].hash, 2, ""), &o);
    r.observe(tx_outcome(&sweep.txs[0].hash, 2, ""), &o);
    let (events, _) = r
        .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    assert!(events.is_empty());
    assert_eq!(r.episode.step, Some(Step::Read));
    assert!(o.has_open_orders());
}

#[tokio::test]
async fn rest_send_distinguishes_definite_refusals_from_unrecognized_replies() {
    let api = MockApi::start();
    let rest = Rest::new(&api.url, ACCOUNT, API_KEY).unwrap();
    let batch = orders().cancel_all_batch(0, NOW).unwrap();
    api.replies(
        "sendTx",
        vec![
            json!("throttle"),
            json!({"code":21104}),
            json!({"code":504}),
            json!({"message":"unexpected"}),
            json!({"code":"200"}),
        ],
    );
    for expected in [429, 21104] {
        assert!(matches!(
            rest.send(&batch).await,
            Ok(SendReply::Refused { code: Some(code), .. }) if code == expected
        ));
    }
    for _ in 0..3 {
        assert!(rest.send(&batch).await.is_err());
    }
}

#[tokio::test]
async fn transaction_lookup_requires_matching_hash_and_success_code() {
    let api = MockApi::start();
    let rest = Rest::new(&api.url, ACCOUNT, API_KEY).unwrap();
    api.replies(
        "tx",
        vec![
            json!({"code":200, "hash":"other", "status":0}),
            json!({"code":404, "hash":"expected", "status":0}),
            json!({"hash":"expected", "status":0}),
            json!({"code":200, "hash":"0xexpected", "status":0}),
        ],
    );
    for _ in 0..3 {
        assert!(rest.transaction("expected").await.unwrap().is_none());
    }
    assert_eq!(
        rest.transaction("expected").await.unwrap().unwrap()["status"],
        0
    );
}

#[test]
fn recovery_rechecks_removed_orders_against_late_transactions() {
    for sweep_applied in [false, true] {
        let mut o = orders();
        o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
            .unwrap();
        let place = take(&mut o);
        o.lose_connection(NOW);
        let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
        r.episode.reply(Reply::Connected).unwrap();
        o.set_next_nonce(place.txs[0].nonce);
        let sweep = o.cancel_all_batch(0, NOW).unwrap();
        let closed = order_json(index(1), 700, "canceled", "2500.0", "0.0");
        r.reconcile(&mut o, Some(vec![]), Some(vec![closed]), Some(vec![]), NOW)
            .unwrap();
        assert!(!o.has_open_orders());
        assert_eq!(r.episode.step, Some(Step::Position));
        let tx = if sweep_applied {
            tx_outcome(&sweep.txs[0].hash, 2, "")
        } else {
            tx_outcome(&place.txs[0].hash, 0, "")
        };
        r.observe(tx, &o);
        assert!(r.has_updates());
        r.episode.invalidate().unwrap();
        let error = r
            .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap_err();
        assert!(
            error.message().contains("rejection after acceptance"),
            "{error}"
        );
    }
}

#[test]
fn recovery_rejects_two_consumers_of_one_nonce_in_either_order() {
    for sweep_first in [false, true] {
        for separate_reads in [false, true] {
            let mut o = orders();
            o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
                .unwrap();
            let place = take(&mut o);
            o.lose_connection(NOW);
            let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
            r.episode.reply(Reply::Connected).unwrap();
            o.set_next_nonce(place.txs[0].nonce);
            let sweep = o.cancel_all_batch(0, NOW).unwrap();
            let mut txs = [
                tx_outcome(&place.txs[0].hash, 2, ""),
                tx_outcome(&sweep.txs[0].hash, 2, "order not found"),
            ];
            if sweep_first {
                txs.reverse();
            }
            let [first, second] = txs;
            r.observe(first, &o);
            if separate_reads {
                r.reconcile(&mut o, Some(vec![]), None, None, NOW).unwrap();
                assert_eq!(r.episode.step, Some(Step::Read));
            }
            r.observe(second, &o);
            let error = r
                .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
                .unwrap_err();
            assert!(
                error
                    .message()
                    .contains("conflicting Lighter transaction outcomes"),
                "{error}"
            );
        }
    }
}

#[test]
fn live_placement_outcome_survives_disconnect_before_order_ack() {
    let mut o = orders();
    o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    let place = take(&mut o);
    assert!(events(&mut o, tx_outcome(&place.txs[0].hash, 2, "")).is_empty());
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    o.set_next_nonce(place.txs[0].nonce);
    let sweep = o.cancel_all_batch(0, NOW).unwrap();
    r.observe(tx_outcome(&sweep.txs[0].hash, 2, ""), &o);
    assert!(
        r.reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .is_err()
    );
}

#[test]
fn full_split_batch_checks_accepted_retries_before_placement_fallbacks() {
    let mut o = split_orders();
    for n in 0..MAX_BATCH {
        o.submit(
            &submit(&format!("maker-{n}"), Side::Buy, 0.0098, 2500.),
            NOW,
        )
        .unwrap();
    }
    let placements = take(&mut o);
    assert_eq!(placements.txs.len(), MAX_BATCH);
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    o.reset_nonce(0, placements.txs[0].nonce);
    let indexes: Vec<_> = (1..=MAX_BATCH as i64).map(index).collect();
    let refused = o.cancel_indexes(0, &indexes, NOW).unwrap();
    o.sweep_reply(
        &refused,
        &SendReply::Refused {
            code: Some(429),
            message: "rate limited".into(),
        },
    );
    o.reset_nonce(0, placements.txs[0].nonce);
    let sweep = o.cancel_indexes(0, &indexes, NOW + 1_000_000).unwrap();
    o.sweep_reply(&sweep, &accepted(&sweep));
    let hashes = r.lookup_hashes(&o);
    assert!(refused.txs.iter().all(|tx| !hashes.contains(&tx.hash)));
    assert_eq!(hashes.len(), MAX_BATCH * 2);
    for hash in &hashes[..MAX_BATCH] {
        assert!(sweep.txs.iter().any(|tx| &tx.hash == hash));
        r.observe_transaction(tx_outcome(hash, 2, "order not found")["txs"][0].take());
    }
    let (events, _) = r
        .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    assert_eq!(events.len(), MAX_BATCH);
    assert_eq!(r.episode.step, Some(Step::Position));
}

#[test]
fn accepted_cancel_precedes_uncertain_send_without_discarding_its_evidence() {
    let mut o = orders();
    o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    let place = take(&mut o);
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    o.set_next_nonce(place.txs[0].nonce);
    let uncertain = o.cancel_all_batch(0, NOW).unwrap();
    o.abandon_sweep(&uncertain.id);
    o.set_next_nonce(place.txs[0].nonce);
    let retry = o.cancel_all_batch(0, NOW + 1_000_000).unwrap();
    o.sweep_reply(&retry, &accepted(&retry));
    assert_eq!(
        r.lookup_hashes(&o),
        [
            retry.txs[0].hash.clone(),
            uncertain.txs[0].hash.clone(),
            place.txs[0].hash.clone(),
        ]
    );
    assert!(o.has_open_orders());
    r.observe(tx_outcome(&uncertain.txs[0].hash, 2, ""), &o);
    let (events, _) = r
        .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(r.episode.step, Some(Step::Position));
}

#[test]
fn sweep_signed_after_removal_still_checks_the_original_nonce() {
    let mut o = orders();
    for id in ["first", "second"] {
        o.submit(&submit(id, Side::Buy, 0.0098, 2500.), NOW)
            .unwrap();
    }
    let nonce = take(&mut o).txs[0].nonce;
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    o.set_next_nonce(nonce);
    let first = o.cancel_all_batch(0, NOW).unwrap();
    r.observe(tx_outcome(&first.txs[0].hash, 2, ""), &o);
    let (events, actions) = r
        .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(o.open_orders().len(), 1);
    assert!(actions.contains(&Action::CancelMarket));

    // The second order still needs protection. Simulate a stale nonce read.
    o.set_next_nonce(nonce);
    let retry = o.cancel_all_batch(0, NOW + 1_000_000).unwrap();
    assert_ne!(first.txs[0].hash, retry.txs[0].hash);
    r.observe(tx_outcome(&retry.txs[0].hash, 2, ""), &o);
    let err = r
        .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap_err();
    assert!(
        err.message()
            .contains("conflicting Lighter transaction outcomes")
    );
}

#[test]
fn dropped_recovery_cancel_requires_a_nonce_read_before_the_next_order() {
    for late in [false, true] {
        let mut o = split_orders();
        o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
            .unwrap();
        let place = take(&mut o);
        let nonce = place.txs[0].nonce;
        o.lose_connection(NOW);
        let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
        r.episode.reply(Reply::Connected).unwrap();
        o.reset_nonce(0, nonce);
        o.reset_nonce(1, 80);
        let sweep = o.cancel_indexes(0, &[index(1)], NOW).unwrap();
        let drop = tx_outcome(&sweep.txs[0].hash, 0, "");
        r.observe(tx_outcome(&place.txs[0].hash, 0, ""), &o);
        if !late {
            r.observe(drop.clone(), &o);
        }
        r.reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap();
        r.episode.reply(Reply::Position(0)).unwrap();
        r.episode.reply(Reply::Drained).unwrap();
        r.finish(&mut o);
        if late {
            assert!(!o.nonce_unknown(0));
            assert!(events(&mut o, drop).is_empty());
        }
        assert!(!o.nonce_unknown(1));
        o.submit(&submit("next", Side::Buy, 0.0098, 2500.), NOW)
            .unwrap();
        assert!(o.refresh_needed(0));
        assert!(o.take_for(0, NOW).unwrap().is_none());
        o.reset_nonce(0, nonce);
        assert_eq!(take(&mut o).txs[0].nonce, nonce);
    }
}

#[test]
fn unrelated_transactions_do_not_interrupt_position_or_drain() {
    let mut o = split_orders();
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    r.reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
        .unwrap();
    for reply in [Reply::Position(0), Reply::Drained] {
        for n in 0..100 {
            r.observe(tx_outcome(&format!("other-{n}"), 2, ""), &o);
            assert!(!r.has_updates());
        }
        r.episode.reply(reply).unwrap();
    }
    assert_eq!(r.episode.step, None);
}

#[test]
fn full_batch_can_settle_from_transaction_history_before_deadline() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    // Scale the default 30 polls down to keep the test fast. A single lookup
    // per poll cannot cover the full batch even with instantaneous responses.
    let mut venue = spawn_live_venue_with(
        live_config(&socket, &api),
        LighterSigner::new(TEST_KEY).unwrap(),
        RecoveryLimits {
            poll: Duration::from_millis(100),
            settle: Duration::from_secs(3),
            ..RecoveryLimits::default()
        },
    )
    .unwrap();
    socket.expect_subscription("account_tx");
    for n in 0..MAX_BATCH {
        venue
            .submit(submit(&format!("maker-{n}"), Side::Buy, 0.0098, 2500.))
            .unwrap();
    }
    let mut sent = 0;
    while sent < MAX_BATCH {
        sent += socket.expect_send().txs().len();
    }
    api.reply("nextNonce", json!({"nonce":40 + MAX_BATCH}));
    api.reply("tx", json!("placement_error"));
    // Queue a second disconnect during the sweep just before the first
    // lookup poll. All 50 attempts must still be available on reconnect.
    let read = api.hold_next("accountInactiveOrders");
    socket.close();
    api.expect_send();
    api.expect("accountInactiveOrders");
    api.hold_sends();
    drop(read);
    api.expect_send();
    let (sent, flushed) = std_mpsc::channel();
    socket
        .connections
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .send(MockAction::TextAndConfirm(
            json!({"error":{"code":20001,"message":"connection lost"}}),
            sent,
        ))
        .unwrap();
    flushed.recv_timeout(Duration::from_secs(2)).unwrap();
    api.release_sends();
    let events = wait_for_events(&mut venue, |events| events.len() >= MAX_BATCH);
    assert_eq!(events.len(), MAX_BATCH);
    assert!(events.iter().all(|e| matches!(
        e,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    )));
    socket.wait_for_live_heartbeat();
    assert!(venue.check_health().is_ok());
}

#[test]
fn stalled_transaction_lookup_cannot_delay_order_history() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    socket.expect_subscription("account_tx");
    venue
        .submit(submit("maker", Side::Buy, 0.0098, 2500.))
        .unwrap();
    let index = socket.expect_send().txs()[0].1["ClientOrderIndex"]
        .as_i64()
        .unwrap();
    api.reply("nextNonce", json!({"nonce":41}));
    let closed = order_json(index, 700, "canceled", "2500.0", "0.0");
    api.replies(
        "accountInactiveOrders",
        vec![json!({"orders":[]}), json!({"orders":[closed]})],
    );
    let held = api.hold_next("tx");
    socket.close();
    api.expect("tx");
    // The second order read and position check must beat the 250 ms lookup timeout.
    api.try_expect("account", Duration::from_millis(200))
        .expect("position check waited for optional transaction evidence");
    drop(held);
    socket.wait_for_live_heartbeat();
    assert!(venue.check_health().is_ok());
}

#[test]
fn conflicting_applied_placement_reports_stop_recovery_in_either_order() {
    for first_error in ["", "invalid price"] {
        for separate in [false, true] {
            let mut o = orders();
            o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
                .unwrap();
            let batch = take(&mut o);
            let hash = &batch.txs[0].hash;
            o.lose_connection(NOW);
            let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
            r.episode.reply(Reply::Connected).unwrap();
            r.observe(tx_outcome(hash, 2, first_error), &o);
            if separate {
                r.reconcile(&mut o, Some(vec![]), None, None, NOW).unwrap();
                assert!(r.lookup_hashes(&o).is_empty());
            }
            let second_error = if first_error.is_empty() {
                "invalid price"
            } else {
                ""
            };
            r.observe(tx_outcome(hash, 2, second_error), &o);
            let err = r
                .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
                .unwrap_err();
            assert!(
                err.message()
                    .contains("conflicting Lighter transaction outcomes")
            );
        }
    }
}

#[test]
fn missing_live_application_details_can_be_refined_but_success_cannot() {
    for info in [None, Some("bad JSON"), Some("{}"), Some(r#"{"ae":""}"#)] {
        let mut o = orders();
        o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
            .unwrap();
        let place = take(&mut o);
        let hash = &place.txs[0].hash;
        let mut frame = tx_outcome(hash, 2, "");
        frame["txs"][0]["event_info"] = json!(info);
        assert!(events(&mut o, frame).is_empty());
        o.lose_connection(NOW);
        let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
        r.episode.reply(Reply::Connected).unwrap();
        let explicit = info == Some(r#"{"ae":""}"#);
        assert_eq!(r.lookup_hashes(&o).is_empty(), explicit);
        r.observe(tx_outcome(hash, 2, "invalid price"), &o);
        let result = r.reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW);
        if explicit {
            assert!(result.is_err());
        } else {
            assert!(matches!(
                plain(result.unwrap().0).as_slice(),
                [OrderEvent::Rejected {
                    reason: RejectReason::InvalidPrice(_),
                    ..
                }]
            ));
        }
    }
}

#[test]
fn replay_of_applied_sweep_is_safe_but_another_hash_cannot_consume_its_nonce() {
    let mut o = orders();
    o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
        .unwrap();
    let nonce = take(&mut o).txs[0].nonce;
    o.lose_connection(NOW);
    let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
    r.episode.reply(Reply::Connected).unwrap();
    o.set_next_nonce(nonce);
    let first = o.cancel_all_batch(0, NOW).unwrap();
    o.set_next_nonce(nonce);
    let retry = o.cancel_all_batch(0, NOW + 1_000_000).unwrap();
    assert_ne!(first.txs[0].hash, retry.txs[0].hash);
    for expected in [1, 0] {
        r.observe(tx_outcome(&first.txs[0].hash, 2, ""), &o);
        let (events, _) = r.reconcile(&mut o, Some(vec![]), None, None, NOW).unwrap();
        assert_eq!(events.len(), expected);
    }
    r.observe(tx_outcome(&retry.txs[0].hash, 2, ""), &o);
    assert!(
        r.reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .is_err()
    );
}

#[test]
fn direct_drop_wins_over_applied_sweep_regardless_of_reply_order() {
    for reverse in [false, true] {
        let mut o = orders();
        o.submit(&submit("maker", Side::Buy, 0.0098, 2500.), NOW)
            .unwrap();
        let place = take(&mut o);
        o.lose_connection(NOW);
        let mut r = Recovery::start(&mut o, RecoveryLimits::default()).unwrap();
        r.episode.reply(Reply::Connected).unwrap();
        o.set_next_nonce(place.txs[0].nonce);
        let sweep = o.cancel_all_batch(0, NOW).unwrap();
        let mut rows = [
            tx_outcome(&place.txs[0].hash, 0, ""),
            tx_outcome(&sweep.txs[0].hash, 2, ""),
        ];
        rows[0]["txs"][0]["transaction_time"] = json!(200);
        rows[1]["txs"][0]["transaction_time"] = json!(100);
        if reverse {
            rows.reverse();
        }
        for row in rows {
            r.observe(row, &o);
        }
        let (events, _) = r
            .reconcile(&mut o, Some(vec![]), Some(vec![]), Some(vec![]), NOW)
            .unwrap();
        assert_eq!(events[0].venue_ts, Some(200_000));
        assert!(matches!(
            plain(events).as_slice(),
            [OrderEvent::Rejected {
                reason: RejectReason::VenueError(_),
                ..
            }]
        ));
    }
}

/// Throttling stops the optional lookups after the first; any other failure
/// lets them go on, up to the episode's limit. The order reads continue.
#[test]
fn optional_lookup_limit_and_throttling_preserve_order_reconciliation() {
    // A lookup is dropped at the next poll, so a throttled reply only counts if
    // it arrives within one.
    for (reply, limit, poll) in [
        (json!("throttle"), 1, 250),
        (json!({"code":23000}), 1, 250),
        (json!({"code":404}), 50, 50),
    ] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let mut venue = spawn_live_venue_with(
            live_config(&socket, &api),
            LighterSigner::new(TEST_KEY).unwrap(),
            RecoveryLimits {
                reconnect: Duration::from_secs(2),
                settle: Duration::from_secs(20),
                poll: Duration::from_millis(poll),
            },
        )
        .unwrap();
        socket.expect_subscription("account_tx");
        venue
            .submit(submit("maker", Side::Buy, 0.0098, 2500.))
            .unwrap();
        let index = socket.expect_send().txs()[0].1["ClientOrderIndex"]
            .as_i64()
            .unwrap();
        api.reply("nextNonce", json!({"nonce":41}));
        api.reply("tx", reply);
        socket.close();
        let mut count = 0;
        let mut reads = 0;
        // Dropped lookups count against the limit but may never reach the mock.
        // So wait for the lookups to stop, not for the count to reach it.
        let deadline = Instant::now() + Duration::from_secs(15);
        while reads < 3 {
            let request = api
                .requests
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap();
            if request.path == "tx" {
                count += 1;
                reads = 0;
                assert!(
                    count <= limit,
                    "continued optional lookups after {limit} requests"
                );
            }
            if count > 0 && request.path == "accountInactiveOrders" {
                reads += 1;
            }
        }
        assert!(limit == 1 || count > 1, "stopped after {count} lookups");
        let closed = order_json(index, 700, "canceled", "2500.0", "0.0");
        api.reply("accountInactiveOrders", json!({"orders":[closed]}));
        socket.wait_for_live_heartbeat();
        assert!(venue.check_health().is_ok());
    }
}

#[test]
fn live_cumulative_fill_survives_stale_open_and_reconnect() {
    for reconnect in [false, true] {
        let mut tracker = orders();
        let index = resting(&mut tracker, "a", 700);
        for filled in ["500.0", "0.0"] {
            assert!(
                events(
                    &mut tracker,
                    update(order_json(index, 700, "open", "2500.0", filled))
                )
                .is_empty()
            );
        }
        let canceled = order_json(index, 700, "canceled", "2500.0", "0.0");
        let error = if reconnect {
            tracker.lose_connection(NOW);
            let mut recovery = Recovery::start(&mut tracker, RecoveryLimits::default()).unwrap();
            recovery.episode.reply(Reply::Connected).unwrap();
            recovery
                .reconcile(
                    &mut tracker,
                    Some(vec![]),
                    Some(vec![canceled]),
                    Some(vec![]),
                    NOW,
                )
                .unwrap_err()
        } else {
            tracker.on_message(&update(canceled), NOW).unwrap_err()
        };
        assert!(
            error.message().contains("inconsistent terminal quantity"),
            "{error}"
        );
        assert_eq!(tracker.position(), 0);
    }
}

#[test]
fn live_terminal_limits_trades_before_and_after_disconnect() {
    for reconnect in [false, true] {
        let mut tracker = orders();
        let index = resting(&mut tracker, "a", 700);
        assert!(
            events(
                &mut tracker,
                update(order_json(index, 700, "canceled", "2500.0", "500.0"))
            )
            .is_empty()
        );
        let oversized = trade_json(1, index, 700, Side::Buy, "2500.0", true);
        assert!(tracker.on_message(&trades(vec![oversized]), NOW).is_err());
        assert_eq!(tracker.position(), 0);
        let trade = trade_json(1, index, 700, Side::Buy, "500.0", true);
        let published = if reconnect {
            tracker.lose_connection(NOW);
            let mut recovery = Recovery::start(&mut tracker, RecoveryLimits::default()).unwrap();
            recovery.episode.reply(Reply::Connected).unwrap();
            let (events, _) = recovery
                .reconcile(
                    &mut tracker,
                    Some(vec![]),
                    Some(vec![]),
                    Some(vec![trade]),
                    NOW,
                )
                .unwrap();
            assert_eq!(recovery.episode.step, Some(Step::Position));
            recovery.episode.reply(Reply::Position(5000)).unwrap();
            recovery.episode.reply(Reply::Drained).unwrap();
            plain(events)
        } else {
            events(&mut tracker, trades(vec![trade]))
        };
        assert!(matches!(
            &published[..],
            [OrderEvent::Filled { .. }, OrderEvent::Expired { .. }]
        ));
        assert_eq!(tracker.position(), 5000);
    }
}
