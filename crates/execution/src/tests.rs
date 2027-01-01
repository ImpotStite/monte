use super::*;
use monte_actors::{ActorOrderStatus, InFlightIoc, OrderIntent, RestingOrder};
use monte_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId,
};

#[test]
fn maker_rebate_is_a_negative_fee_but_nonfinite_fees_are_rejected() {
    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    let fill = OrderEvent::Filled {
        timestamp: 200,
        internal_order_id: internal_order_id.clone(),
        fill_id: "crystal-rebate".into(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: 99.5,
        quantity: 1.0,
        fee_quote: -0.01,
        transaction_hash: None,
        left_book: false,
    };
    manager.apply_order_event(fill).unwrap();
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().fee_quote,
        -0.01
    );
    for fee_quote in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(
            manager
                .apply_order_event(OrderEvent::Filled {
                    timestamp: 201,
                    internal_order_id: internal_order_id.clone(),
                    fill_id: "invalid".into(),
                    liquidity: FillLiquidity::Passive,
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 1.0,
                    fee_quote,
                    transaction_hash: None,
                    left_book: false,
                })
                .is_err()
        );
    }
}

#[test]
fn a_cancelled_trade_takes_its_fill_back_once() {
    let id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    let fill = |fill_id: &str| OrderEvent::Filled {
        timestamp: 200,
        internal_order_id: id.clone(),
        fill_id: fill_id.into(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: 99.5,
        quantity: 1.0,
        fee_quote: 0.25,
        transaction_hash: None,
        left_book: false,
    };
    let reversal = |fill_id: &str, side| OrderEvent::FillReversed {
        timestamp: 300,
        internal_order_id: id.clone(),
        fill_id: fill_id.into(),
        side,
        price: 99.5,
        quantity: 1.0,
        fee_quote: 0.25,
    };
    manager.apply_order_event(fill("a")).unwrap();
    manager.apply_order_event(fill("b")).unwrap();
    let before = manager.live_order(&id).unwrap().clone();

    // Neither a fill that never happened nor the wrong side is taken back.
    assert!(manager.apply_order_event(reversal("c", Side::Buy)).is_err());
    assert!(
        manager
            .apply_order_event(reversal("a", Side::Sell))
            .is_err()
    );
    assert_eq!(manager.live_order(&id).unwrap(), &before);

    assert!(
        manager
            .apply_order_event(reversal("a", Side::Buy))
            .unwrap()
            .is_some()
    );
    let order = manager.live_order(&id).unwrap();
    assert_eq!((order.filled_quantity, order.fee_quote), (1.0, 0.25));
    assert_eq!(order.status, before.status);
    assert_eq!(order.remaining_quantity, before.remaining_quantity);

    // Repeats of the cancellation or of the original fill change nothing.
    assert_eq!(
        manager.apply_order_event(reversal("a", Side::Buy)),
        Ok(None)
    );
    assert_eq!(manager.apply_order_event(fill("a")), Ok(None));
    assert_eq!(manager.live_order(&id).unwrap().filled_quantity, 1.0);
}

#[test]
fn a_cancelled_trade_of_a_dropped_order_is_an_error() {
    let id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 200,
            internal_order_id: id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    manager.prune_ended(200 + PRUNED_ORDER_RETENTION_NS);
    assert!(manager.live_order(&id).is_none());
    assert!(
        manager
            .apply_order_event(OrderEvent::FillReversed {
                timestamp: 300,
                internal_order_id: id,
                fill_id: "a".into(),
                side: Side::Buy,
                price: 99.5,
                quantity: 1.0,
                fee_quote: 0.0,
            })
            .is_err()
    );
}

#[test]
fn reused_order_ids_follow_actor_side_and_nonce_across_failed_batches() {
    let mut manager = OrderManager::new("Strategy:α");
    let submit = |actor: &str, side, quantity| OrderIntent::SubmitLimit {
        actor_id: ActorId::from(actor),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side,
        price: 99.5,
        quantity,
        post_only: true,
    };
    let actors = ["Quoter:a", "Quoter:longer_β", "Quoter:a"];
    let mut saved = Vec::new();
    for actor in actors {
        let requests = manager
            .apply_intents(
                [Side::Buy, Side::Sell, Side::Buy, Side::Sell].map(|side| submit(actor, side, 1.0)),
                100,
            )
            .unwrap();
        for request in requests {
            let nonce = saved.len() + 1;
            let side = if nonce % 2 == 1 { "buy" } else { "sell" };
            let expected = format!("Strategy:α|{actor}|{side}|{nonce}");
            saved.push((request.internal_order_id().clone(), expected));
        }
        assert!(
            manager
                .apply_intents(
                    [
                        submit("Quoter:other", Side::Buy, 2.0),
                        submit(actor, Side::Sell, 0.0)
                    ],
                    101,
                )
                .is_err()
        );
        assert_eq!(manager.orders().len(), saved.len());
    }
    for (id, expected) in saved {
        assert_eq!(id.as_str(), expected);
        assert!(manager.live_order(&id).is_some());
    }
}

#[test]
fn cancel_batch_skips_ineligible_orders_and_preserves_creation_order() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit = || submit_bid_on("KURU1.MONUSDC");
    let bids = manager
        .apply_intents([submit(), submit(), submit()], 1)
        .unwrap();
    let cancel = |actor: &str, instrument: &str| OrderIntent::CancelOrder {
        actor_id: ActorId::from(actor),
        instrument: InstrumentId::from(instrument),
        internal_order_id: bids[0].internal_order_id().clone(),
    };
    let cancels = manager
        .apply_intents(
            [
                cancel("Quoter:wrong", "KURU1.MONUSDC"),
                cancel("Quoter:q1", "KURU1.OTHER"),
                cancel_bid(),
                cancel("Quoter:q1", "KURU1.MONUSDC"),
                cancel_bid(),
            ],
            2,
        )
        .unwrap();
    assert_eq!(cancels.len(), 2);
    assert_eq!(cancels[0].internal_order_id(), bids[0].internal_order_id());
    assert_eq!(cancels[1].internal_order_id(), bids[1].internal_order_id());
    assert_eq!(
        status(&manager, bids[2].internal_order_id()),
        OrderStatus::PendingSubmit
    );
}

#[test]
fn submit_limit_creates_pending_order_and_venue_request() {
    let mut manager = OrderManager::new("Strategy:test");

    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();

    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    assert_eq!(
        requests,
        vec![OrderRequest::Submit(SubmitOrderRequest {
            timestamp: 100,
            internal_order_id: internal_order_id.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.5,
            quantity: 10.0,
            post_only: true,
            reference_price: None,
        })]
    );

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::PendingSubmit);
    assert_eq!(order.remaining_quantity, 10.0);
}

#[test]
fn accepted_and_cancel_lifecycle_updates_status() {
    let mut manager = manager_with_live_bid();
    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");

    let requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }],
            120,
        )
        .unwrap();

    assert_eq!(
        requests,
        vec![OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 120,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: Some(VenueOrderId::from("venue-1")),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
        })]
    );
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingCancel
    );

    let applied = manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 130,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();

    assert!(applied.is_some());
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.remaining_quantity, 0.0);
}

fn modify_bid(price: f64, quantity: f64) -> OrderIntent {
    OrderIntent::ModifyLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
        price,
        quantity,
    }
}

fn cancel_bid() -> OrderIntent {
    OrderIntent::Cancel {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
    }
}

fn status(manager: &OrderManager, internal_order_id: &InternalOrderId) -> OrderStatus {
    manager.live_order(internal_order_id).unwrap().status
}

#[test]
fn modify_cancels_the_parent_and_submits_a_new_order() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");

    let requests = manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    assert_eq!(
        requests,
        vec![OrderRequest::Replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 120,
                internal_order_id: parent.clone(),
                venue_order_id: Some(VenueOrderId::from("venue-1")),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            },
            submit: SubmitOrderRequest {
                timestamp: 120,
                internal_order_id: child.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 99.25,
                quantity: 6.0,
                post_only: false,
                reference_price: None,
            },
        })]
    );
    assert_eq!(status(&manager, &parent), OrderStatus::PendingCancel);
    assert_eq!(
        manager.live_order(&parent).unwrap().replaced_by,
        Some(child.clone())
    );
    let new_order = manager.live_order(&child).unwrap();
    assert_eq!(new_order.status, OrderStatus::PendingSubmit);
    assert_eq!(new_order.parent_internal_order_id, Some(parent.clone()));
    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![
            RestingOrder {
                internal_order_id: parent.clone(),
                side: Side::Buy,
                price: 99.5,
                price_slack: 0.0,
                remaining_quantity: 10.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::PendingCancel,
                parent_internal_order_id: None,
                modify_group: None,
            },
            RestingOrder {
                internal_order_id: child.clone(),
                side: Side::Buy,
                price: 99.25,
                price_slack: 0.0,
                remaining_quantity: 6.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::PendingSubmit,
                parent_internal_order_id: Some(parent.clone()),
                modify_group: None,
            },
        ]
    );

    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    for event in replacement.accepted(130, VenueOrderId::from("venue-1"), None) {
        assert!(manager.apply_order_event(event).unwrap().is_some());
    }

    assert_eq!(status(&manager, &parent), OrderStatus::Canceled);
    let new_order = manager.live_order(&child).unwrap();
    assert_eq!(new_order.status, OrderStatus::Resting);
    assert_eq!(new_order.price, 99.25);
    assert_eq!(new_order.remaining_quantity, 6.0);
    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![RestingOrder {
            internal_order_id: child,
            side: Side::Buy,
            price: 99.25,
            price_slack: 0.0,
            remaining_quantity: 6.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: Some(parent),
            modify_group: None,
        }]
    );
}

/// A modify cancels the order it replaces, so a fill on that order while the
/// modify is unanswered counts as canceling. One on the new order does not,
/// even at the price of an earlier order in the chain.
#[test]
fn a_fill_on_an_order_being_modified_was_canceling() {
    let instrument = "HYPERLIQUID.BTCUSDCP";
    let [first, second, third] =
        [1, 2, 3].map(|i| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{i}")));
    // A confirmed bid at 99.5, modified to 101 and confirmed.
    let mut manager = live_bid_on(instrument);
    manager
        .apply_intents([modify_bid_on(instrument, 101.0)], 120)
        .unwrap();
    let replacement = Replacement {
        parent: first,
        child: second.clone(),
    };
    for event in replacement.accepted(130, VenueOrderId::from("venue-2"), None) {
        manager.apply_order_event(event).unwrap();
    }
    // Modified back to 99.5, with no answer yet.
    manager
        .apply_intents([modify_bid_on(instrument, 99.5)], 140)
        .unwrap();
    assert_eq!(status(&manager, &second), OrderStatus::PendingCancel);
    assert_eq!(
        manager.live_order(&third).unwrap().parent_internal_order_id,
        Some(second.clone())
    );

    for (order, price, expected) in [(second, 101.0, true), (third, 99.5, false)] {
        let fill = OrderEvent::Filled {
            timestamp: 150,
            internal_order_id: order.clone(),
            fill_id: format!("fill-{price}"),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price,
            quantity: 4.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        };
        manager.apply_order_event(fill).unwrap();
        assert_eq!(
            manager.live_order(&order).unwrap().filled_while_canceling,
            expected
        );
    }
}

/// Only a modify names a parent. A cancel and a submit sent together, as in
/// `cancel_and_submit`, are two unrelated orders to the venue, so the new
/// order must not claim to replace the old one.
#[test]
fn cancel_and_submit_does_not_name_a_parent() {
    let mut manager = manager_with_live_bid();
    let old = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let new = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");

    let requests = manager
        .apply_intents(
            [
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.25,
                    quantity: 6.0,
                    post_only: true,
                },
            ],
            120,
        )
        .unwrap();

    assert!(matches!(
        &requests[..],
        [OrderRequest::Cancel(cancel), OrderRequest::Submit(submit)]
            if cancel.internal_order_id == old && submit.internal_order_id == new
    ));
    assert_eq!(manager.live_order(&old).unwrap().replaced_by, None);
    assert_eq!(
        manager.live_order(&new).unwrap().parent_internal_order_id,
        None
    );
}

#[test]
fn rejected_modify_leaves_the_parent_resting() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    for event in replacement.rejected(
        130,
        RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned()),
        None,
    ) {
        assert!(manager.apply_order_event(event).unwrap().is_some());
    }

    assert_eq!(status(&manager, &parent), OrderStatus::Resting);
    assert_eq!(manager.live_order(&parent).unwrap().price, 99.5);
    assert_eq!(status(&manager, &child), OrderStatus::Rejected);
    // The failed modify is over: the parent is nobody's replacement target.
    assert_eq!(manager.live_order(&parent).unwrap().replaced_by, None);
}

#[test]
fn modify_of_an_order_that_fills_first_rejects_only_the_new_order() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 125,
            internal_order_id: parent.clone(),
            fill_id: "fill-1".into(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    manager
        .apply_order_event(replacement.parent_gone(130, None))
        .unwrap();

    assert_eq!(status(&manager, &parent), OrderStatus::Filled);
    assert_eq!(status(&manager, &child), OrderStatus::Rejected);
}

/// A crash seen live with a Quoter in `modify` mode: a cancel while a modify
/// was in flight, then the modify's confirmation. The orders of a modify cannot
/// be canceled or modified again until the venue answers, and the answer never
/// conflicts with them.
#[test]
fn modify_in_flight_waits_for_the_venue_before_the_next_action() {
    let mut manager = manager_with_live_bid().with_cancel_identifier_for_instrument(
        "KURU1.MONUSDC",
        CancelOrderIdentifier::VenueOrderId,
    );
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    let requests = manager
        .apply_intents([cancel_bid(), modify_bid(99.0, 6.0)], 121)
        .unwrap();
    assert!(requests.is_empty());

    let replacement = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    };
    for event in replacement.accepted(130, VenueOrderId::from("venue-1"), None) {
        manager.apply_order_event(event).unwrap();
    }
    let requests = manager.apply_intents([cancel_bid()], 131).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].internal_order_id(), &child);
    assert_eq!(status(&manager, &child), OrderStatus::PendingCancel);
}

fn live_bid_on(instrument: &str) -> OrderManager {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents([submit_bid_on(instrument)], 100)
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 110,
            internal_order_id: requests[0].internal_order_id().clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    manager
}

fn submit_bid_on(instrument: &str) -> OrderIntent {
    OrderIntent::SubmitLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        price: 99.5,
        quantity: 10.0,
        post_only: true,
    }
}

fn modify_bid_on(instrument: &str, price: f64) -> OrderIntent {
    OrderIntent::ModifyLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        price,
        quantity: 10.0,
    }
}

#[test]
fn simulated_modify_total_counts_fills_on_either_side_of_the_ack() {
    for (instrument, before_ack, expected) in [
        ("KALSHI.TEST", true, 7.),
        ("KALSHI.TEST", false, 7.),
        ("BINANCE.BTCUSDTP", true, 7.),
        ("BINANCE.BTCUSDTP", false, 7.),
        ("OKX.BTCUSDTP", true, 7.),
        ("BASED.BTCUSDP", true, 7.),
        ("BINANCE.BTCUSDT", true, 10.),
    ] {
        let mut manager = live_bid_on(instrument).with_modify_total_fixed_at_intent(true);
        let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
        let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
        manager
            .apply_intents([modify_bid_on(instrument, 99.5)], 120)
            .unwrap();
        if before_ack {
            manager
                .apply_order_event(bid_fill(125, &parent, "parent-fill", 3.))
                .unwrap();
        }
        let replacement = Replacement {
            parent: parent.clone(),
            child: child.clone(),
        };
        for event in replacement.accepted(130, VenueOrderId::from("venue-1"), None) {
            manager.apply_order_event(event).unwrap();
        }
        if !before_ack {
            manager
                .apply_order_event(bid_fill(135, &parent, "parent-fill", 3.))
                .unwrap();
        }
        assert_eq!(
            manager.live_order(&child).unwrap().remaining_quantity,
            expected,
            "{instrument} before_ack={before_ack}"
        );
        manager
            .apply_order_event(bid_fill(140, &child, "child-fill", expected))
            .unwrap();
        assert_eq!(status(&manager, &child), OrderStatus::Filled);
    }
}

/// Hyperliquid applies a modify to whichever order holds the client order ID
/// when it arrives, so the new order of an unanswered modify can be modified
/// again; the chain resolves to the last one.
#[test]
fn pipelined_modifies_chain_on_a_venue_that_allows_them() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument);
    let [parent, first, second, third] =
        [1, 2, 3, 4].map(|n| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{n}")));

    manager
        .apply_intents([modify_bid_on(instrument, 99.4)], 120)
        .unwrap();
    let requests = manager
        .apply_intents([modify_bid_on(instrument, 99.3)], 121)
        .unwrap();
    let [OrderRequest::Replace(replace)] = requests.as_slice() else {
        panic!("expected one replace, got {requests:?}");
    };
    assert_eq!(replace.cancel.internal_order_id, first);
    assert_eq!(replace.cancel.venue_order_id, None);
    assert_eq!(replace.submit.internal_order_id, second);
    assert_eq!(
        status(&manager, &first),
        OrderStatus::PendingSubmitAndCancel
    );

    let venue = || VenueOrderId::from("venue-1");
    for event in (Replacement {
        parent: parent.clone(),
        child: first.clone(),
    })
    .accepted(130, venue(), None)
    {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(status(&manager, &first), OrderStatus::PendingCancel);
    for event in (Replacement {
        parent: first.clone(),
        child: second.clone(),
    })
    .accepted(131, venue(), None)
    {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(status(&manager, &parent), OrderStatus::Canceled);
    assert_eq!(status(&manager, &first), OrderStatus::Canceled);
    assert_eq!(status(&manager, &second), OrderStatus::Resting);

    // A replacement that would cross cancels the order it replaces.
    manager
        .apply_intents([modify_bid_on(instrument, 99.6)], 140)
        .unwrap();
    for event in (Replacement {
        parent: second.clone(),
        child: third.clone(),
    })
    .canceled_without_child(
        150,
        RejectReason::PostOnlyWouldCross("crosses".to_owned()),
        None,
    ) {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(status(&manager, &second), OrderStatus::Canceled);
    assert_eq!(status(&manager, &third), OrderStatus::Rejected);
    assert!(
        manager
            .resting_orders_for(&ActorId::from("Quoter:q1"), &InstrumentId::from(instrument))
            .is_empty()
    );
}

#[test]
fn a_canceled_parent_can_finish_after_a_delayed_partial_fill() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument);
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let requests = manager
        .apply_intents([modify_bid_on(instrument, 99.4)], 120)
        .unwrap();
    let child = requests[0].internal_order_id();
    manager
        .apply_order_event(cancel_rejected(
            130,
            &parent,
            RejectReason::ModifyFillPending,
        ))
        .unwrap();
    manager.apply_intents([], 130_000_000_000).unwrap();
    assert_eq!(status(&manager, &parent), OrderStatus::PendingFill);
    let orders =
        manager.resting_orders_for(&ActorId::from("Quoter:q1"), &InstrumentId::from(instrument));
    assert!(orders.iter().any(|order| {
        &order.internal_order_id == child && order.status == ActorOrderStatus::PendingSubmit
    }));
    manager
        .apply_order_event(bid_fill(130_000_000_001, &parent, "fill-1", 4.0))
        .unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 130,
            internal_order_id: parent.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let order = manager.live_order(&parent).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.filled_quantity, 4.0);
    assert_eq!(order.remaining_quantity, 0.0);
}

/// Once the order a chain of pipelined modifies started from fills, every
/// modify in the chain is bound to fail: the first names a filled order, and
/// each later one names an order that never rests. The chain is not extended,
/// and once its rejects arrive the side is empty for a fresh submit.
#[test]
fn a_pipelined_chain_on_a_filled_order_is_not_extended() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument);
    let [parent, first, second, third] =
        [1, 2, 3, 4].map(|n| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{n}")));
    manager
        .apply_intents([modify_bid_on(instrument, 99.4)], 120)
        .unwrap();
    manager
        .apply_intents([modify_bid_on(instrument, 99.3)], 121)
        .unwrap();
    assert_eq!(status(&manager, &second), OrderStatus::PendingSubmit);

    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 125,
            internal_order_id: parent.clone(),
            fill_id: "fill-1".into(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(status(&manager, &parent), OrderStatus::Filled);
    assert!(
        manager
            .apply_intents([modify_bid_on(instrument, 99.2)], 126)
            .unwrap()
            .is_empty(),
        "a modify chained on a filled order was sent"
    );
    assert!(!manager.orders().contains_key(&third));

    for (child, of) in [(&first, &parent), (&second, &first)] {
        manager
            .apply_order_event(
                Replacement {
                    parent: of.clone(),
                    child: child.clone(),
                }
                .parent_gone(130, None),
            )
            .unwrap();
    }
    assert!(
        manager
            .resting_orders_for(&ActorId::from("Quoter:q1"), &InstrumentId::from(instrument))
            .is_empty()
    );
}

/// A chain whose modify was refused is not extended either: the refused
/// order never rests, so a modify naming it fails too.
#[test]
fn a_pipelined_chain_on_a_rejected_order_is_not_extended() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument);
    let [parent, first, second] =
        [1, 2, 3].map(|n| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{n}")));
    manager
        .apply_intents([modify_bid_on(instrument, 99.4)], 120)
        .unwrap();
    manager
        .apply_intents([modify_bid_on(instrument, 99.3)], 121)
        .unwrap();

    // The first modify fails after cancelling the parent: neither rests.
    for event in (Replacement {
        parent: parent.clone(),
        child: first.clone(),
    })
    .canceled_without_child(
        130,
        RejectReason::PostOnlyWouldCross("crosses".to_owned()),
        None,
    ) {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(status(&manager, &second), OrderStatus::PendingSubmit);
    assert!(
        manager
            .apply_intents([modify_bid_on(instrument, 99.2)], 131)
            .unwrap()
            .is_empty(),
        "a modify chained on a rejected order was sent"
    );
}

#[test]
fn a_pending_modify_is_cancelable_after_its_predecessor_is_rejected() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument);
    let [b, c] = [2, 3].map(|n| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{n}")));
    manager
        .apply_intents([modify_bid_on(instrument, 99.4)], 120)
        .unwrap();
    manager
        .apply_intents([modify_bid_on(instrument, 99.3)], 121)
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Rejected {
            timestamp: 122,
            internal_order_id: b,
            reason: RejectReason::RateLimited("busy".into()),
            transaction_hash: None,
        })
        .unwrap();
    let requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from(instrument),
                side: Side::Buy,
            }],
            123,
        )
        .unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].internal_order_id(), &c);
}

/// Pipelined modify chains stop once `MAX_PIPELINED_MODIFY_DEPTH` unanswered
/// modifies are in flight, preventing unbounded cascades during volatile moves,
/// and resume as soon as an earlier modify is acknowledged.
#[test]
fn pipelined_modify_chain_stops_at_max_depth() {
    use crate::manager::MAX_PIPELINED_MODIFY_DEPTH;
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument);
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");

    // Chain MAX_PIPELINED_MODIFY_DEPTH modifies without any acks.
    let mut first_child = None;
    for step in 0..MAX_PIPELINED_MODIFY_DEPTH {
        let price = 99.4 - step as f64 * 0.01;
        let reqs = manager
            .apply_intents([modify_bid_on(instrument, price)], 120 + step as u64)
            .unwrap();
        assert_eq!(reqs.len(), 1, "step {step} should pipeline");
        if first_child.is_none() {
            first_child = Some(reqs[0].internal_order_id().clone());
        }
    }

    // One more modify exceeds MAX_PIPELINED_MODIFY_DEPTH and is held back.
    assert!(
        manager
            .apply_intents([modify_bid_on(instrument, 98.0)], 200)
            .unwrap()
            .is_empty(),
        "must not exceed MAX_PIPELINED_MODIFY_DEPTH"
    );

    // Once the first modify is acknowledged, chain depth drops by 1 and another
    // modify can be pipelined.
    let first_child = first_child.unwrap();
    for event in (Replacement {
        parent,
        child: first_child,
    })
    .accepted(205, VenueOrderId::from("venue-2"), None)
    {
        manager.apply_order_event(event).unwrap();
    }
    let reqs = manager
        .apply_intents([modify_bid_on(instrument, 98.0)], 206)
        .unwrap();
    assert_eq!(reqs.len(), 1, "should resume pipelining after ack");
}

#[test]
fn an_early_ack_for_the_latest_modify_frees_only_one_slot() {
    use crate::manager::MAX_PIPELINED_MODIFY_DEPTH;
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut manager = live_bid_on(instrument);
    let mut latest = None;
    for step in 0..MAX_PIPELINED_MODIFY_DEPTH {
        let requests = manager
            .apply_intents(
                [modify_bid_on(instrument, 99.4 - step as f64 * 0.01)],
                120 + step as u64,
            )
            .unwrap();
        latest = Some(requests[0].internal_order_id().clone());
    }
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 200,
            internal_order_id: latest.unwrap(),
            venue_order_id: VenueOrderId::from("latest"),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(
        manager
            .apply_intents([modify_bid_on(instrument, 98.0)], 201)
            .unwrap()
            .len(),
        1
    );
    assert!(
        manager
            .apply_intents([modify_bid_on(instrument, 97.0)], 202)
            .unwrap()
            .is_empty()
    );
}

/// Elsewhere a modify waits for its answer, even where a pending order could
/// be cancelled, and nowhere does a modify name a fresh unacknowledged submit.
#[test]
fn modifies_wait_for_their_answer_unless_the_venue_pipelines_them() {
    let mut crystal = live_bid_on("CRYSTAL.MONUSDC");
    crystal
        .apply_intents([modify_bid_on("CRYSTAL.MONUSDC", 99.4)], 120)
        .unwrap();
    assert!(
        crystal
            .apply_intents([modify_bid_on("CRYSTAL.MONUSDC", 99.3)], 121)
            .unwrap()
            .is_empty()
    );

    let mut hyperliquid = OrderManager::new("Strategy:test");
    hyperliquid
        .apply_intents([submit_bid_on("HYPERLIQUID.MONUSDCP")], 100)
        .unwrap();
    assert!(
        hyperliquid
            .apply_intents([modify_bid_on("HYPERLIQUID.MONUSDCP", 99.4)], 101)
            .unwrap()
            .is_empty()
    );
}

/// A fill can arrive before the ack. Until the ack brings the venue order ID,
/// a venue that cancels by it cannot cancel the order, so it cannot replace it
/// either.
#[test]
fn modify_waits_for_the_venue_order_id_the_cancel_needs() {
    let mut manager = OrderManager::new("Strategy:test").with_cancel_identifier_for_instrument(
        "KURU1.MONUSDC",
        CancelOrderIdentifier::VenueOrderId,
    );
    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let parent = requests[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 105,
            internal_order_id: parent.clone(),
            fill_id: "fill-1".into(),
            liquidity: FillLiquidity::Aggressive,
            side: Side::Buy,
            price: 99.5,
            quantity: 4.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(status(&manager, &parent), OrderStatus::Resting);
    assert!(
        manager
            .apply_intents([modify_bid(99.25, 6.0)], 110)
            .unwrap()
            .is_empty()
    );

    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 111,
            internal_order_id: parent.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    let requests = manager
        .apply_intents([modify_bid(99.25, 6.0)], 112)
        .unwrap();
    assert!(matches!(requests.as_slice(), [OrderRequest::Replace(_)]));
}

#[test]
fn a_cancel_ack_after_expiry_changes_nothing() {
    let mut manager = manager_with_live_bid();
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 121,
            internal_order_id: parent.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let applied = manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 122,
            internal_order_id: parent.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert!(applied.is_none());
    assert_eq!(status(&manager, &parent), OrderStatus::Expired);
}

#[test]
fn a_new_order_canceled_before_its_ack_returns_to_pending_submit_if_the_cancel_fails() {
    let mut manager = manager_with_live_bid();
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    manager
        .apply_intents([modify_bid(99.25, 6.0)], 120)
        .unwrap();

    let requests = manager.apply_intents([cancel_bid()], 121).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].internal_order_id(), &child);
    assert_eq!(
        status(&manager, &child),
        OrderStatus::PendingSubmitAndCancel
    );

    manager
        .apply_order_event(OrderEvent::CancelRejected {
            timestamp: 122,
            internal_order_id: child.clone(),
            reason: RejectReason::OrderNotLive("unknown order".to_owned()),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(status(&manager, &child), OrderStatus::PendingSubmit);
}

#[test]
fn default_internal_order_id_cancel_policy_can_cancel_before_submit_acceptance() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            101,
        )
        .unwrap();
    assert_eq!(
        cancel_requests,
        vec![OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: None,
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
        })]
    );
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingSubmitAndCancel
    );

    let applied = manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();

    assert!(applied.is_some());
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::PendingCancel);
    assert_eq!(order.venue_order_id, Some(VenueOrderId::from("venue-1")));
    assert_eq!(order.updated_timestamp, 102);

    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 103,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::Canceled
    );
}

#[test]
fn venue_order_id_cancel_policy_waits_for_submit_acceptance() {
    let mut manager = OrderManager::new("Strategy:test").with_cancel_identifier_for_instrument(
        "KURU1.MONUSDC",
        CancelOrderIdentifier::VenueOrderId,
    );
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            101,
        )
        .unwrap();
    assert!(cancel_requests.is_empty());
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingSubmit
    );

    let applied = manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();

    assert!(applied.is_some());
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Resting);
    assert_eq!(order.venue_order_id, Some(VenueOrderId::from("venue-1")));
    assert_eq!(order.updated_timestamp, 102);

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            103,
        )
        .unwrap();
    assert_eq!(
        cancel_requests,
        vec![OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 103,
            internal_order_id,
            venue_order_id: Some(VenueOrderId::from("venue-1")),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
        })]
    );
}

#[test]
fn pending_cancel_remains_cancelable_after_partial_fill() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            102,
        )
        .unwrap();
    assert_eq!(cancel_requests.len(), 1);

    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 103,
            internal_order_id: internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Sell,
            price: 101.0,
            quantity: 3.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::PendingCancel);
    assert_eq!(order.remaining_quantity, 4.0);

    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 104,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.remaining_quantity, 0.0);
    assert_eq!(order.filled_quantity, 3.0);
}

/// The venue can fill part of an order and then cancel the rest, while
/// telling us about the cancel first (on KURU2, a cancel's receipt beats the
/// market data carrying the trade a block earlier). The late fill still
/// counts, up to what the order never filled, and the order stays canceled.
#[test]
fn a_fill_after_the_cancel_is_acknowledged_still_counts() {
    let mut manager = OrderManager::new("Strategy:test");
    let internal_order_id = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: true,
            }],
            100,
        )
        .unwrap()[0]
        .internal_order_id()
        .clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            102,
        )
        .unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 104,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let fill = |fill_id: &str, side: Side, quantity: f64| OrderEvent::Filled {
        timestamp: 105,
        internal_order_id: internal_order_id.clone(),
        fill_id: fill_id.to_owned(),
        liquidity: FillLiquidity::Passive,
        side,
        price: 101.0,
        quantity,
        fee_quote: 0.01,
        transaction_hash: None,
        left_book: false,
    };

    assert!(
        manager
            .apply_order_event(fill("late-1", Side::Sell, 3.0))
            .unwrap()
            .is_some()
    );
    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.remaining_quantity, 0.0);
    assert_eq!(order.filled_quantity, 3.0);
    assert_eq!(order.fee_quote, 0.01);
    assert!(!order.is_open());

    // Seen again, it changes nothing.
    assert!(
        manager
            .apply_order_event(fill("late-1", Side::Sell, 3.0))
            .unwrap()
            .is_none()
    );
    // It cannot be for more than the 4 the order never filled, nor the wrong side.
    assert!(
        manager
            .apply_order_event(fill("late-2", Side::Sell, 4.5))
            .is_err()
    );
    assert!(
        manager
            .apply_order_event(fill("late-3", Side::Buy, 1.0))
            .is_err()
    );
    assert!(
        manager
            .apply_order_event(fill("late-4", Side::Sell, 4.0))
            .unwrap()
            .is_some()
    );
    assert_eq!(
        manager
            .live_order(&internal_order_id)
            .unwrap()
            .filled_quantity,
        7.0
    );
}

#[test]
fn submit_rejection_after_pending_submit_cancel_marks_order_rejected() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit_requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = submit_requests[0].internal_order_id().clone();

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            }],
            101,
        )
        .unwrap();
    assert_eq!(cancel_requests.len(), 1);
    assert_eq!(
        manager.live_order(&internal_order_id).unwrap().status,
        OrderStatus::PendingSubmitAndCancel
    );

    manager
        .apply_order_event(OrderEvent::Rejected {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            reason: RejectReason::PostOnlyWouldCross(
                "post-only simulated order would cross resting liquidity".to_owned(),
            ),
            transaction_hash: None,
        })
        .unwrap();

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Rejected);
    assert_eq!(order.remaining_quantity, 0.0);
}

/// A fill that reaches us after we sent a cancel is marked, whether the cancel
/// is unanswered, accepted, or refused because the order had already filled.
/// Once the venue refuses it for another reason, the order rests again.
#[test]
fn a_fill_records_whether_we_were_canceling_its_order() {
    enum Cancel {
        None,
        Unanswered,
        Accepted,
        Refused(RejectReason),
    }
    for (cancel, quantity, expected) in [
        (Cancel::None, 1.0, false),
        (Cancel::None, 7.0, false),
        (Cancel::Unanswered, 1.0, true),
        (Cancel::Unanswered, 7.0, true),
        (Cancel::Accepted, 1.0, true),
        (Cancel::Refused(RejectReason::OrderAlreadyFilled), 7.0, true),
        (
            Cancel::Refused(RejectReason::RateLimited("busy".to_owned())),
            7.0,
            false,
        ),
    ] {
        let mut manager = OrderManager::new("Strategy:test");
        let actor_id = ActorId::from("Quoter:q1");
        let instrument = InstrumentId::from("KURU1.MONUSDC");
        let submit = OrderIntent::SubmitLimit {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
            side: Side::Sell,
            price: 101.0,
            quantity: 7.0,
            post_only: true,
        };
        let internal_order_id = manager.apply_intents([submit], 100).unwrap()[0]
            .internal_order_id()
            .clone();
        let accepted = OrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        };
        manager.apply_order_event(accepted).unwrap();
        if !matches!(cancel, Cancel::None) {
            let intent = OrderIntent::Cancel {
                actor_id,
                instrument,
                side: Side::Sell,
            };
            manager.apply_intents([intent], 102).unwrap();
        }
        let answer = match cancel {
            Cancel::None | Cancel::Unanswered => None,
            Cancel::Accepted => Some(OrderEvent::CancelAccepted {
                timestamp: 103,
                internal_order_id: internal_order_id.clone(),
                transaction_hash: None,
            }),
            Cancel::Refused(reason) => Some(OrderEvent::CancelRejected {
                timestamp: 103,
                internal_order_id: internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }),
        };
        if let Some(answer) = answer {
            manager.apply_order_event(answer).unwrap();
        }
        let fill = OrderEvent::Filled {
            timestamp: 104,
            internal_order_id: internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 101.0,
            quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        };
        manager.apply_order_event(fill).unwrap();
        let order = manager.live_order(&internal_order_id).unwrap();
        assert_eq!(order.filled_while_canceling, expected);
    }
}

#[test]
fn late_cancel_responses_after_full_fill_are_idempotent() {
    for cancel_response_accepted in [true, false] {
        let mut manager = OrderManager::new("Strategy:test");
        let submit_requests = manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 7.0,
                    post_only: false,
                }],
                100,
            )
            .unwrap();
        let internal_order_id = submit_requests[0].internal_order_id().clone();

        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 101,
                internal_order_id: internal_order_id.clone(),
                venue_order_id: VenueOrderId::from("venue-1"),
                transaction_hash: None,
            })
            .unwrap();
        manager
            .apply_intents(
                [OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                }],
                102,
            )
            .unwrap();
        manager
            .apply_order_event(OrderEvent::Filled {
                timestamp: 103,
                internal_order_id: internal_order_id.clone(),
                fill_id: "fill-1".to_owned(),
                liquidity: FillLiquidity::Unknown,
                side: Side::Sell,
                price: 101.0,
                quantity: 7.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            })
            .unwrap();
        assert_eq!(
            manager.live_order(&internal_order_id).unwrap().status,
            OrderStatus::Filled,
        );

        let applied = if cancel_response_accepted {
            manager.apply_order_event(OrderEvent::CancelAccepted {
                timestamp: 104,
                internal_order_id: internal_order_id.clone(),
                transaction_hash: None,
            })
        } else {
            manager.apply_order_event(OrderEvent::CancelRejected {
                timestamp: 104,
                internal_order_id: internal_order_id.clone(),
                reason: RejectReason::OrderAlreadyFilled,
                transaction_hash: None,
            })
        }
        .unwrap();

        assert!(applied.is_none());
        let order = manager.live_order(&internal_order_id).unwrap();
        assert_eq!(order.status, OrderStatus::Filled);
        assert_eq!(order.remaining_quantity, 0.0);
        assert_eq!(order.filled_quantity, 7.0);
    }
}

fn cancel_rejected(
    timestamp: u64,
    internal_order_id: &InternalOrderId,
    reason: RejectReason,
) -> OrderEvent {
    OrderEvent::CancelRejected {
        timestamp,
        internal_order_id: internal_order_id.clone(),
        reason,
        transaction_hash: None,
    }
}

fn bid_fill(
    timestamp: u64,
    internal_order_id: &InternalOrderId,
    fill_id: &str,
    quantity: f64,
) -> OrderEvent {
    OrderEvent::Filled {
        timestamp,
        internal_order_id: internal_order_id.clone(),
        fill_id: fill_id.to_owned(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: 99.5,
        quantity,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    }
}

/// A cancel refused because the order already filled takes it off the book
/// until that fill arrives: it is not cancelled or modified again, and its
/// fills still land. Any other cancel reject leaves it resting.
#[test]
fn cancel_rejected_as_already_filled_waits_for_the_fill() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let quoter = ActorId::from("Quoter:q1");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    let applied = manager
        .apply_order_event(cancel_rejected(130, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    assert!(applied.is_some());
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert_eq!(
        manager.resting_orders_for(&quoter, &instrument),
        vec![RestingOrder {
            internal_order_id: bid.clone(),
            side: Side::Buy,
            price: 99.5,
            price_slack: 0.0,
            remaining_quantity: 10.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::PendingCancel,
            parent_internal_order_id: None,
            modify_group: None,
        }]
    );

    // Nothing more goes to the venue for it, however often it is asked.
    let requests = manager
        .apply_intents(
            [
                cancel_bid(),
                OrderIntent::CancelOrder {
                    actor_id: quoter.clone(),
                    instrument: instrument.clone(),
                    internal_order_id: bid.clone(),
                },
                modify_bid(99.25, 10.0),
                OrderIntent::CancelAllForActor {
                    actor_id: quoter.clone(),
                    instrument: instrument.clone(),
                },
            ],
            140,
        )
        .unwrap();
    assert!(requests.is_empty());
    assert!(
        manager
            .apply_order_event(cancel_rejected(141, &bid, RejectReason::OrderAlreadyFilled))
            .unwrap()
            .is_none()
    );

    // Its fill lands, in parts if need be.
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-1", 4.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert_eq!(manager.live_order(&bid).unwrap().remaining_quantity, 6.0);
    manager
        .apply_order_event(bid_fill(151, &bid, "fill-2", 6.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    assert!(manager.resting_orders_for(&quoter, &instrument).is_empty());

    // Any other reason, such as a rate limit, says nothing about a fill.
    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    manager
        .apply_order_event(cancel_rejected(
            130,
            &bid,
            RejectReason::VenueError("rate limited".to_owned()),
        ))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Resting);
}

/// A venue can close an order with a fill that leaves a remainder: KURU2 can
/// fill an order one raw size unit short and report it gone, dropping that
/// unit as dust. Subtracting the fills then leaves about 1e-10, so without
/// the venue's word the order waits in `PendingFill` for a fill that never
/// comes. A fill that left the book fills the order, whether the
/// already-filled cancel reject arrives before the last fill or after it.
#[test]
fn fill_that_left_the_book_fills_the_order_despite_a_remainder() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let last_fill = |left_book| {
        let mut fill = bid_fill(150, &bid, "fill-2", 0.000_876_543_2);
        if let OrderEvent::Filled {
            left_book: flag, ..
        } = &mut fill
        {
            *flag = left_book;
        }
        fill
    };
    let live = || {
        let mut manager = manager_with_live_bid_of(0.004);
        manager
            .apply_order_event(bid_fill(140, &bid, "fill-1", 0.003_123_456_7))
            .unwrap();
        manager.apply_intents([cancel_bid()], 145).unwrap();
        manager
    };

    // Without the venue's word, the remainder keeps it waiting.
    let mut manager = live();
    manager.apply_order_event(last_fill(false)).unwrap();
    manager
        .apply_order_event(cancel_rejected(160, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert!(manager.live_order(&bid).unwrap().remaining_quantity > 0.0);

    // The fill lands first; the reject that follows changes nothing.
    let mut manager = live();
    assert!(
        manager
            .apply_order_event(last_fill(true))
            .unwrap()
            .is_some()
    );
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    assert!(
        manager
            .apply_order_event(cancel_rejected(160, &bid, RejectReason::OrderAlreadyFilled))
            .unwrap()
            .is_none()
    );
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);

    // The reject lands first and the order waits; the fill ends the wait.
    let mut manager = live();
    manager
        .apply_order_event(cancel_rejected(148, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    manager.apply_order_event(last_fill(true)).unwrap();
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.remaining_quantity, 0.0);
    assert!((order.filled_quantity - 0.003_999_999_9).abs() < 1e-15);
}

/// What is left of an order is a running f64 difference, so after a partial
/// fill it can sit an ulp below the venue's figure for the last fill: a 1,000
/// order filled 376.7138423393 leaves 623.2861576606999, and the venue fills
/// 623.2861576607. That last fill fills the order rather than being refused,
/// whether it arrives while the order rests, after an already-filled cancel
/// reject, or after the cancel was acknowledged.
#[test]
fn last_fill_an_ulp_above_the_remainder_fills_the_order() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let (first, last) = (376.713_842_339_3, 623.286_157_660_7);
    let partly_filled = || {
        let mut manager = manager_with_live_bid_of(1000.0);
        manager
            .apply_order_event(bid_fill(140, &bid, "fill-1", first))
            .unwrap();
        assert!(manager.live_order(&bid).unwrap().remaining_quantity < last);
        manager
    };

    let mut manager = partly_filled();
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-2", last))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    assert_eq!(manager.live_order(&bid).unwrap().remaining_quantity, 0.0);

    let mut manager = partly_filled();
    manager.apply_intents([cancel_bid()], 145).unwrap();
    manager
        .apply_order_event(cancel_rejected(148, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-2", last))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);

    let mut manager = manager_with_live_bid_of(1000.0);
    manager
        .apply_order_event(bid_fill(140, &bid, "fill-1", first))
        .unwrap();
    manager.apply_intents([cancel_bid()], 145).unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 148,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert!(
        manager
            .apply_order_event(bid_fill(150, &bid, "fill-2", last))
            .unwrap()
            .is_some()
    );
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert!((order.filled_quantity - 1000.0).abs() < 1e-9);

    // A fill really larger than what is left is still refused.
    let mut manager = partly_filled();
    assert!(
        manager
            .apply_order_event(bid_fill(150, &bid, "fill-2", last + 1e-6))
            .is_err()
    );
}

/// The other side of the same rounding: fills that add up to the order can
/// leave an f64 remainder a few ulps above zero. A 4,000 order filled 2,817.2
/// leaves 1,182.8000000000002, and the venue's last fill of 1,182.8 leaves
/// 2.3e-13, which must fill the order rather than leave it resting, where
/// its cancels are refused as not open.
#[test]
fn fills_that_add_up_to_the_order_fill_it_despite_rounding() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid_of(4000.0);
    manager
        .apply_order_event(bid_fill(140, &bid, "fill-1", 2817.2))
        .unwrap();
    assert!(manager.live_order(&bid).unwrap().remaining_quantity > 1182.8);
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-2", 1182.8))
        .unwrap();
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.remaining_quantity, 0.0);

    // A fill really short of what is left leaves the order resting.
    let mut manager = manager_with_live_bid_of(4000.0);
    manager
        .apply_order_event(bid_fill(140, &bid, "fill-1", 2817.2))
        .unwrap();
    manager
        .apply_order_event(bid_fill(150, &bid, "fill-2", 1182.7))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Resting);
}

/// An order waiting in `PendingFill` (its cancel was refused because it left
/// the book) can end with its remainder expired rather than filled: the venue
/// matched part of it as it was placed and would not rest the rest.
#[test]
fn an_order_waiting_for_its_fill_can_expire_after_a_partial_fill() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    manager
        .apply_order_event(cancel_rejected(130, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    manager
        .apply_order_event(bid_fill(140, &bid, "fill-1", 4.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::PendingFill);
    assert!(
        manager
            .apply_order_event(OrderEvent::Expired {
                timestamp: 150,
                internal_order_id: bid.clone(),
                transaction_hash: None,
            })
            .unwrap()
            .is_some()
    );
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.filled_quantity, 4.0);
    assert_eq!(order.remaining_quantity, 0.0);
}

/// A fill that arrives after its order expired still happened, so it counts,
/// as after a cancel: a cancel refused as filled promised it, and the expiry
/// of the remainder overtook it. The order stays expired.
#[test]
fn a_fill_after_its_order_expired_still_counts() {
    // Without a cancel, that fill is an ordinary one.
    let resting = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    for event in [
        OrderEvent::Expired {
            timestamp: 140,
            internal_order_id: resting.clone(),
            transaction_hash: None,
        },
        bid_fill(150, &resting, "fill-1", 4.0),
    ] {
        manager.apply_order_event(event).unwrap();
    }
    assert!(!manager.live_order(&resting).unwrap().filled_while_canceling);

    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager.apply_intents([cancel_bid()], 120).unwrap();
    manager
        .apply_order_event(cancel_rejected(130, &bid, RejectReason::OrderAlreadyFilled))
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 140,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    // An order in PendingFill can expire before any fill reaches us.
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.filled_quantity, 0.0);

    manager
        .apply_order_event(bid_fill(150, &bid, "fill-1", 4.0))
        .unwrap();
    let order = manager.live_order(&bid).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.filled_quantity, 4.0);
    assert!(order.filled_while_canceling);
}

/// A cancel refused as already filled that arrives after the order ended (its
/// fills or its expiry came first) changes nothing.
#[test]
fn a_late_cancel_reject_leaves_an_ended_order_alone() {
    for end in ["filled", "expired"] {
        let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
        let mut manager = manager_with_live_bid();
        manager.apply_intents([cancel_bid()], 120).unwrap();
        let quantity = manager.live_order(&bid).unwrap().quantity;
        let ended = match end {
            "filled" => bid_fill(130, &bid, "fill-1", quantity),
            _ => OrderEvent::Expired {
                timestamp: 130,
                internal_order_id: bid.clone(),
                transaction_hash: None,
            },
        };
        manager.apply_order_event(ended).unwrap();
        let before = status(&manager, &bid);
        assert!(
            manager
                .apply_order_event(cancel_rejected(140, &bid, RejectReason::OrderAlreadyFilled))
                .unwrap()
                .is_none(),
            "{end}"
        );
        assert_eq!(status(&manager, &bid), before, "{end}");
    }
}

/// A modify sent as a cancel and a separate submit, of a bid that had just
/// filled, is answered with the parent's cancel refused as already filled and
/// the new order resting. The parent must not rest again, or the next modify
/// replaces it once more and stacks another bid.
#[test]
fn modify_of_an_already_filled_order_moves_on_to_the_new_order() {
    let parent = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let child = InternalOrderId::from("Strategy:test|Quoter:q1|buy|2");
    let mut manager = manager_with_live_bid();
    manager
        .apply_intents([modify_bid(99.25, 10.0)], 120)
        .unwrap();
    manager
        .apply_order_event(cancel_rejected(
            130,
            &parent,
            RejectReason::OrderAlreadyFilled,
        ))
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 130,
            internal_order_id: child.clone(),
            venue_order_id: VenueOrderId::from("venue-2"),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(status(&manager, &parent), OrderStatus::PendingFill);
    assert_eq!(manager.live_order(&parent).unwrap().replaced_by, None);
    assert_eq!(status(&manager, &child), OrderStatus::Resting);

    let requests = manager
        .apply_intents([modify_bid(99.0, 10.0)], 140)
        .unwrap();
    assert!(matches!(
        &requests[..],
        [OrderRequest::Replace(replace)] if replace.cancel.internal_order_id == child
    ));
}

#[test]
fn cancel_all_for_actor_only_cancels_matching_open_resting_orders() {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 5.0,
                    post_only: false,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 7.0,
                    post_only: false,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q2"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 102.0,
                    quantity: 11.0,
                    post_only: false,
                },
            ],
            100,
        )
        .unwrap();
    for request in requests {
        let internal_order_id = request.internal_order_id().clone();
        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 101,
                internal_order_id,
                venue_order_id: VenueOrderId::from("venue"),
                transaction_hash: None,
            })
            .unwrap();
    }

    let cancel_requests = manager
        .apply_intents(
            [OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }],
            200,
        )
        .unwrap();

    assert_eq!(cancel_requests.len(), 2);
    assert!(matches!(cancel_requests[0], OrderRequest::Cancel(_)));
    assert!(matches!(cancel_requests[1], OrderRequest::Cancel(_)));
    assert_eq!(
        manager
            .resting_orders_for(
                &ActorId::from("Quoter:q2"),
                &InstrumentId::from("KURU1.MONUSDC")
            )
            .len(),
        1
    );
}

#[test]
fn ioc_submit_can_fill_partially_and_expire_remaining_quantity() {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.5,
                quantity: 12.0,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = requests[0].internal_order_id().clone();

    assert_eq!(
        manager
            .live_order(&internal_order_id)
            .unwrap()
            .time_in_force,
        TimeInForce::Ioc
    );
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-ioc"),
            transaction_hash: None,
        })
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 102,
            internal_order_id: internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Sell,
            price: 100.6,
            quantity: 5.0,
            fee_quote: 0.02,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Resting);
    assert_eq!(order.filled_quantity, 5.0);
    assert_eq!(order.remaining_quantity, 7.0);

    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 103,
            internal_order_id: internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
    assert_eq!(order.remaining_quantity, 0.0);
}

#[test]
fn a_refused_polymarket_fill_leaves_the_order_as_it_was() {
    let mut manager = OrderManager::new("Strategy:test");
    let ioc = OrderIntent::SubmitIoc {
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from("POLYMARKET.TEST"),
        side: Side::Buy,
        limit_price: 0.8,
        quantity: 10.66,
    };
    let id = manager.apply_intents([ioc], 100).unwrap()[0]
        .internal_order_id()
        .clone();
    // Both cost more than the 8.528 USDC the order spends.
    for (fill_id, price, quantity) in [("fill-1", 0.4, 30.0), ("fill-2", 0.79, 20.0)] {
        let mut fill = bid_fill(110, &id, fill_id, quantity);
        if let OrderEvent::Filled { price: at, .. } = &mut fill {
            *at = price;
        }
        assert!(manager.apply_order_event(fill).is_err(), "{fill_id}");
        assert_eq!(manager.live_order(&id).unwrap().remaining_quantity, 10.66);
    }
}

#[test]
fn a_polymarket_ioc_buy_fills_past_its_quantity_only_within_its_usdc() {
    let fill = |instrument: &str, simulated: bool, price: f64, quantity: f64| {
        let mut manager =
            OrderManager::new("Strategy:test").with_modify_total_fixed_at_intent(simulated);
        let ioc = OrderIntent::SubmitIoc {
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            limit_price: 0.8,
            quantity: 10.66,
        };
        let id = manager.apply_intents([ioc], 100).unwrap()[0]
            .internal_order_id()
            .clone();
        let mut fill = bid_fill(110, &id, "fill-1", quantity);
        if let OrderEvent::Filled { price: at, .. } = &mut fill {
            *at = price;
        }
        manager
            .apply_order_event(fill)
            .map(|_| manager.live_order(&id).unwrap().clone())
    };

    let order = fill("POLYMARKET.TEST", false, 0.75, 11.370667).unwrap();
    assert_eq!(order.filled_quantity, 11.370667);
    assert!(order.remaining_quantity < 0.001);

    let order = fill("POLYMARKET.TEST", true, 0.75, 10.66).unwrap();
    assert_eq!(order.status, OrderStatus::Filled);

    assert!(fill("POLYMARKET.TEST", false, 0.75, 11.38).is_err());
    assert!(fill("KALSHI.TEST", false, 0.75, 11.370667).is_err());
}

#[test]
fn in_flight_ioc_counts_unanswered_ioc_quantity_per_side() {
    let mut manager = OrderManager::new("Strategy:test");
    let actor = ActorId::from("Aggressor:a1");
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let ioc = |side, quantity| OrderIntent::SubmitIoc {
        actor_id: actor.clone(),
        instrument: instrument.clone(),
        side,
        limit_price: 100.5,
        quantity,
    };
    let sell = manager.apply_intents([ioc(Side::Sell, 12.0)], 100).unwrap()[0]
        .internal_order_id()
        .clone();
    manager.apply_intents([ioc(Side::Buy, 3.0)], 100).unwrap();
    assert_eq!(
        manager.in_flight_ioc_for(&actor, &instrument),
        InFlightIoc {
            buy: 3.0,
            sell: 12.0,
            buy_limit: Some(100.5),
            sell_limit: Some(100.5),
        }
    );

    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 102,
            internal_order_id: sell.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Sell,
            price: 100.6,
            quantity: 5.0,
            fee_quote: 0.02,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(manager.in_flight_ioc_for(&actor, &instrument).sell, 7.0);

    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 103,
            internal_order_id: sell,
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(
        manager.in_flight_ioc_for(&actor, &instrument),
        InFlightIoc {
            buy: 3.0,
            sell: 0.0,
            buy_limit: Some(100.5),
            sell_limit: None,
        }
    );
    assert!(manager.resting_orders_for(&actor, &instrument).is_empty());
}

#[test]
fn duplicate_events_are_idempotent() {
    let mut manager = manager_with_live_bid();
    let internal_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let fill = OrderEvent::Filled {
        timestamp: 120,
        internal_order_id: internal_order_id.clone(),
        fill_id: "fill-1".to_owned(),
        liquidity: FillLiquidity::Unknown,
        side: Side::Buy,
        price: 99.0,
        quantity: 4.0,
        fee_quote: 0.01,
        transaction_hash: None,
        left_book: false,
    };

    assert!(manager.apply_order_event(fill.clone()).unwrap().is_some());
    assert!(manager.apply_order_event(fill).unwrap().is_none());

    let order = manager.live_order(&internal_order_id).unwrap();
    assert_eq!(order.filled_quantity, 4.0);
    assert_eq!(order.remaining_quantity, 6.0);
    assert_eq!(order.fee_quote, 0.01);
}

#[test]
fn resting_orders_follow_creation_order_across_nonce_digits() {
    let mut manager = OrderManager::new("Strategy:test");
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let actor = ActorId::from("Quoter:q1");
    let requests = manager
        .apply_intents((0..10).map(|_| submit_bid_on(instrument.as_str())), 100)
        .unwrap();
    manager.revert_unsent_requests(&requests[..8]);

    // Both bids have the same timestamp and the newer one is acknowledged first.
    let older = InternalOrderId::from("Strategy:test|Quoter:q1|buy|9");
    let newer = InternalOrderId::from("Strategy:test|Quoter:q1|buy|10");
    for id in [&newer, &older] {
        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 110,
                internal_order_id: id.clone(),
                venue_order_id: VenueOrderId::from(id.as_str()),
                transaction_hash: None,
            })
            .unwrap();
    }
    let resting = manager.resting_orders_for(&actor, &instrument);
    assert_eq!(
        resting
            .iter()
            .map(|order| &order.internal_order_id)
            .collect::<Vec<_>>(),
        [&older, &newer]
    );
    assert_eq!(
        manager
            .orders_on_venue_book(&instrument)
            .map(|order| &order.internal_order_id)
            .collect::<Vec<_>>(),
        [&older, &newer]
    );
    let cancels = manager.apply_intents([cancel_bid()], 120).unwrap();
    assert_eq!(cancels[0].internal_order_id(), &older);
    manager.revert_unsent_requests(&cancels);
    let modifies = manager
        .apply_intents([modify_bid(99.25, 6.0)], 130)
        .unwrap();
    let [OrderRequest::Replace(replace)] = modifies.as_slice() else {
        panic!("expected a modify");
    };
    assert_eq!(replace.cancel.internal_order_id, older);
}

#[test]
fn resting_orders_exclude_iocs_and_completed_orders() {
    let mut manager = manager_with_live_bid();
    manager
        .apply_intents(
            [OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 101.0,
                quantity: 2.0,
            }],
            150,
        )
        .unwrap();

    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![RestingOrder {
            internal_order_id: InternalOrderId::from("Strategy:test|Quoter:q1|buy|1"),
            side: Side::Buy,
            price: 99.5,
            price_slack: 0.0,
            remaining_quantity: 10.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }]
    );
}

#[test]
fn terminal_gtc_orders_are_removed_from_resting_lookups() {
    let mut manager = manager_with_live_bid();
    let filled_order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 120,
            internal_order_id: filled_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        Vec::<RestingOrder>::new()
    );

    manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.0,
                quantity: 4.0,
                post_only: false,
            }],
            130,
        )
        .unwrap();

    assert_eq!(
        manager.resting_orders_for(
            &ActorId::from("Quoter:q1"),
            &InstrumentId::from("KURU1.MONUSDC")
        ),
        vec![RestingOrder {
            internal_order_id: InternalOrderId::from("Strategy:test|Quoter:q1|buy|2"),
            side: Side::Buy,
            price: 99.0,
            price_slack: 0.0,
            remaining_quantity: 4.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::PendingSubmit,
            parent_internal_order_id: None,
            modify_group: None,
        }]
    );
}

#[test]
fn resting_order_reports_cumulative_filled_and_remaining_quantity() {
    let mut manager = manager_with_live_bid();
    let actor = ActorId::from("Quoter:q1");
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");

    let quantities = |manager: &OrderManager| {
        let orders = manager.resting_orders_for(&actor, &instrument);
        assert_eq!(orders.len(), 1);
        (orders[0].remaining_quantity, orders[0].filled_quantity)
    };
    assert_eq!(quantities(&manager), (10.0, 0.0));

    manager
        .apply_order_event(bid_fill(120, &bid, "fill-1", 3.0))
        .unwrap();
    assert_eq!(quantities(&manager), (7.0, 3.0));

    manager
        .apply_order_event(bid_fill(130, &bid, "fill-2", 2.5))
        .unwrap();
    assert_eq!(quantities(&manager), (4.5, 5.5));
}

fn manager_with_live_bid() -> OrderManager {
    manager_with_live_bid_of(10.0)
}

fn manager_with_live_bid_of(quantity: f64) -> OrderManager {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let internal_order_id = requests[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 110,
            internal_order_id,
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        })
        .unwrap();
    manager
}

fn canceled_bid(canceled_at: u64) -> (OrderManager, InternalOrderId) {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager
        .apply_intents([cancel_bid()], canceled_at - 1)
        .unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: canceled_at,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    (manager, bid)
}

/// A canceled order is kept for [`PRUNED_ORDER_RETENTION_NS`], so a fill
/// that arrives after its cancel still counts, then pruned the next time
/// intents are applied, so a long run does not keep every order it placed.
#[test]
fn canceled_order_is_pruned_after_its_retention() {
    let canceled_at = 1_000;
    let (mut manager, bid) = canceled_bid(canceled_at);

    let just_before = canceled_at + PRUNED_ORDER_RETENTION_NS - 1;
    manager.apply_intents([], just_before).unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Canceled);
    // A fill after the cancel still lands within the retention.
    manager
        .apply_order_event(bid_fill(just_before, &bid, "late-fill", 4.0))
        .unwrap();
    assert_eq!(manager.live_order(&bid).unwrap().filled_quantity, 4.0);

    manager
        .apply_intents([], canceled_at + PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert!(manager.live_order(&bid).is_none());
    assert!(manager.orders().is_empty());
}

/// An order that filled, or is still open, is kept however long ago it
/// last changed.
#[test]
fn filled_and_open_orders_are_kept() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid();
    manager
        .apply_order_event(bid_fill(120, &bid, "fill", 10.0))
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    manager
        .apply_intents([], 120 + 10 * PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);

    let mut manager = manager_with_live_bid();
    manager
        .apply_intents([], 110 + 10 * PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Resting);
}

/// A simulation prunes a filled order on the same schedule as a canceled one,
/// without waking an idle case for it. A partly filled order is still open.
#[test]
fn filled_orders_are_pruned_when_enabled() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let mut manager = manager_with_live_bid().with_filled_order_pruning(true);
    manager
        .apply_order_event(bid_fill(120, &bid, "part", 4.0))
        .unwrap();
    manager
        .apply_intents([], 120 + PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Resting);

    let filled_at = 130 + PRUNED_ORDER_RETENTION_NS;
    manager
        .apply_order_event(bid_fill(filled_at, &bid, "rest", 6.0))
        .unwrap();
    assert_eq!(manager.next_unfilled_prune_ns(), None);
    let due = filled_at + PRUNED_ORDER_RETENTION_NS;
    manager.apply_intents([], due - 1).unwrap();
    assert_eq!(status(&manager, &bid), OrderStatus::Filled);
    manager.apply_intents([], due).unwrap();
    assert!(manager.live_order(&bid).is_none());
    assert!(manager.orders().is_empty());
}

/// A rejected or expired order is pruned on the same schedule as a canceled
/// one, from when it was rejected or expired.
#[test]
fn rejected_and_expired_orders_are_pruned_after_their_retention() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let ended_at = 1_000;

    let mut rejected = OrderManager::new("Strategy:test");
    rejected
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: true,
            }],
            ended_at - 1,
        )
        .unwrap();
    rejected
        .apply_order_event(OrderEvent::Rejected {
            timestamp: ended_at,
            internal_order_id: bid.clone(),
            reason: RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned()),
            transaction_hash: None,
        })
        .unwrap();

    let mut expired = manager_with_live_bid();
    expired
        .apply_order_event(OrderEvent::Expired {
            timestamp: ended_at,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();

    for (mut manager, ended_status) in [
        (rejected, OrderStatus::Rejected),
        (expired, OrderStatus::Expired),
    ] {
        manager
            .apply_intents([], ended_at + PRUNED_ORDER_RETENTION_NS - 1)
            .unwrap();
        assert_eq!(status(&manager, &bid), ended_status);
        manager
            .apply_intents([], ended_at + PRUNED_ORDER_RETENTION_NS)
            .unwrap();
        assert!(manager.live_order(&bid).is_none(), "{ended_status:?}");
        // A late event for it is ignored.
        assert_eq!(
            manager
                .apply_order_event(OrderEvent::Expired {
                    timestamp: ended_at + PRUNED_ORDER_RETENTION_NS + 1,
                    internal_order_id: bid.clone(),
                    transaction_hash: None,
                })
                .unwrap(),
            None
        );
    }
}

/// Late non-fill events for an order already pruned are ignored, not errors
/// that would stop the strategy. Late fills for pruned orders fail explicitly
/// so position changes are never dropped, and an id this manager never issued
/// still fails with `UnknownOrder`.
#[test]
fn late_non_fill_events_for_pruned_order_are_ignored_and_fills_error() {
    let canceled_at = 1_000;
    let (mut manager, bid) = canceled_bid(canceled_at);
    let after = canceled_at + PRUNED_ORDER_RETENTION_NS;
    manager.apply_intents([], after).unwrap();
    assert!(manager.live_order(&bid).is_none());

    for event in [
        OrderEvent::Accepted {
            timestamp: after + 1,
            internal_order_id: bid.clone(),
            venue_order_id: VenueOrderId::from("late-venue-id"),
            transaction_hash: None,
        },
        OrderEvent::Rejected {
            timestamp: after + 2,
            internal_order_id: bid.clone(),
            reason: RejectReason::VenueError("late reject".to_owned()),
            transaction_hash: None,
        },
        OrderEvent::CancelAccepted {
            timestamp: after + 3,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        },
        cancel_rejected(
            after + 4,
            &bid,
            RejectReason::VenueError("rate limited".to_owned()),
        ),
        OrderEvent::Expired {
            timestamp: after + 5,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        },
    ] {
        assert_eq!(manager.apply_order_event(event).unwrap(), None);
    }

    let pruned_fill_err = manager
        .apply_order_event(bid_fill(after + 6, &bid, "very-late-fill", 1.0))
        .unwrap_err();
    assert!(matches!(
        pruned_fill_err,
        OrderManagerError::PrunedOrderFill {
            ref internal_order_id,
            ref fill_id,
            side: Side::Buy,
            price,
            quantity,
        } if internal_order_id == &bid
            && fill_id == "very-late-fill"
            && (price - 99.5).abs() < 1e-12
            && (quantity - 1.0).abs() < 1e-12
    ));
    assert!(
        pruned_fill_err
            .to_string()
            .contains("fill_id=very-late-fill, Buy 1 @ 99.5"),
        "{pruned_fill_err}"
    );

    // Pruned Rejected, Expired, and partially-filled Canceled orders also fail closed on late fills.
    let mut rejected = OrderManager::new("Strategy:test");
    let rej_reqs = rejected
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();
    let rej_id = rej_reqs[0].internal_order_id().clone();
    rejected
        .apply_order_event(OrderEvent::Rejected {
            timestamp: 110,
            internal_order_id: rej_id.clone(),
            reason: RejectReason::PostOnlyWouldCross("cross".to_owned()),
            transaction_hash: None,
        })
        .unwrap();
    rejected
        .apply_intents([], 110 + PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert!(matches!(
        rejected
            .apply_order_event(bid_fill(
                111 + PRUNED_ORDER_RETENTION_NS,
                &rej_id,
                "late-rej-fill",
                1.0
            ))
            .unwrap_err(),
        OrderManagerError::PrunedOrderFill { .. }
    ));

    let mut expired = manager_with_live_bid();
    expired
        .apply_order_event(OrderEvent::Expired {
            timestamp: 200,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    expired
        .apply_intents([], 200 + PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert!(matches!(
        expired
            .apply_order_event(bid_fill(
                201 + PRUNED_ORDER_RETENTION_NS,
                &bid,
                "late-exp-fill",
                1.0
            ))
            .unwrap_err(),
        OrderManagerError::PrunedOrderFill { .. }
    ));

    let mut partial_canceled = manager_with_live_bid();
    partial_canceled
        .apply_order_event(bid_fill(120, &bid, "partial-1", 4.0))
        .unwrap();
    partial_canceled
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                internal_order_id: bid.clone(),
            }],
            125,
        )
        .unwrap();
    partial_canceled
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 130,
            internal_order_id: bid.clone(),
            transaction_hash: None,
        })
        .unwrap();
    partial_canceled
        .apply_intents([], 130 + PRUNED_ORDER_RETENTION_NS)
        .unwrap();
    assert!(matches!(
        partial_canceled
            .apply_order_event(bid_fill(
                131 + PRUNED_ORDER_RETENTION_NS,
                &bid,
                "late-partial-fill",
                2.0
            ))
            .unwrap_err(),
        OrderManagerError::PrunedOrderFill { .. }
    ));

    for unknown in [
        "Strategy:test|Quoter:q1|buy|2",
        "Strategy:other|Quoter:q1|buy|1",
        "not-an-order",
    ] {
        let error = manager
            .apply_order_event(bid_fill(after, &InternalOrderId::from(unknown), "x", 1.0))
            .unwrap_err();
        assert!(
            matches!(error, OrderManagerError::UnknownOrder(_)),
            "{unknown}"
        );
    }
}

/// Records what reaches it as cancel-alls and what as a batch.
#[derive(Default)]
struct CancelAllVenue {
    cancel_alls: Vec<Vec<InternalOrderId>>,
    batched: Vec<InternalOrderId>,
}

impl ExecutionVenue for CancelAllVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.batched.push(request.internal_order_id);
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.batched.push(request.internal_order_id);
        Ok(())
    }

    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        self.cancel_alls.push(
            cancels
                .into_iter()
                .map(|cancel| cancel.internal_order_id)
                .collect(),
        );
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
}

fn shutdown_cancel(id: &str, instrument: &str) -> OrderRequest {
    OrderRequest::Cancel(CancelOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
    })
}

/// A shutdown's cancels go as one cancel-all per instrument whose venue has
/// one, and as ordinary cancels elsewhere.
#[test]
fn shutdown_cancels_use_the_venue_cancel_all_where_it_has_one() {
    let mut venue = CancelAllVenue::default();
    venue
        .send_shutdown_cancels(&[
            shutdown_cancel("h1", "HELLOTRADE.BTCUSDCP"),
            shutdown_cancel("k1", "KURU2.MONUSDC"),
            shutdown_cancel("h2", "HELLOTRADE.BTCUSDCP"),
            shutdown_cancel("e1", "HELLOTRADE.ETHUSDCP"),
            shutdown_cancel("y1", "HYPERLIQUID.MONUSDCP"),
        ])
        .unwrap();
    let ids = |names: &[&str]| -> Vec<InternalOrderId> {
        names
            .iter()
            .map(|name| InternalOrderId::from(*name))
            .collect()
    };
    assert_eq!(venue.cancel_alls, vec![ids(&["h1", "h2"]), ids(&["e1"])]);
    assert_eq!(venue.batched, ids(&["k1", "y1"]));

    // Without an override, a cancel-all is a cancel per order.
    let mut venue = RecordingExecutionVenue::new();
    venue
        .send_shutdown_cancels(&[
            shutdown_cancel("h1", "HELLOTRADE.BTCUSDCP"),
            shutdown_cancel("h2", "HELLOTRADE.BTCUSDCP"),
        ])
        .unwrap();
    assert_eq!(venue.requests().len(), 2);
}

#[test]
fn apply_intents_rolls_back_earlier_mutations_when_later_intent_fails() {
    let mut manager = OrderManager::new("Strategy:test");
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let actor = ActorId::from("Quoter:q1");

    // Seed one Resting buy and one PendingSubmit sell.
    let initial = manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 100.0,
                    quantity: 5.0,
                    post_only: true,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 5.0,
                    post_only: true,
                },
            ],
            100,
        )
        .unwrap();
    let buy_id = initial[0].internal_order_id().clone();
    let sell_id = initial[1].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 105,
            internal_order_id: buy_id.clone(),
            venue_order_id: "v-buy".into(),
            transaction_hash: None,
        })
        .unwrap();

    // A batch that cancels both, submits a valid GTC + IOC, and then fails
    // validation on a zero-price SubmitLimit must leave no partial state.
    let err = manager
        .apply_intents(
            [
                OrderIntent::Cancel {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                },
                OrderIntent::Cancel {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 102.0,
                    quantity: 3.0,
                    post_only: true,
                },
                OrderIntent::SubmitIoc {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    limit_price: 101.5,
                    quantity: 2.0,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 0.0,
                    quantity: 5.0,
                    post_only: true,
                },
            ],
            200,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        OrderManagerError::InvalidOrder { field: "price", .. }
    ));

    assert_eq!(manager.orders().len(), 2);
    let buy = manager.live_order(&buy_id).unwrap();
    assert_eq!(buy.status, OrderStatus::Resting);
    assert_eq!(buy.updated_timestamp, 105);
    assert!(buy.is_cancelable());

    let sell = manager.live_order(&sell_id).unwrap();
    assert_eq!(sell.status, OrderStatus::PendingSubmit);
    assert_eq!(sell.updated_timestamp, 100);
    assert!(sell.is_cancelable());

    assert_eq!(manager.resting_orders_for(&actor, &instrument).len(), 2);
    assert_eq!(manager.in_flight_ioc_for(&actor, &instrument).buy, 0.0);
}

#[test]
fn apply_intents_rolls_back_replace_when_later_intent_fails() {
    let mut manager = OrderManager::new("Strategy:test");
    let instrument = InstrumentId::from("HYPERLIQUID.MONUSDCP");
    let actor = ActorId::from("Quoter:q1");

    let initial = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 100.0,
                quantity: 5.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();
    let parent_id = initial[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 105,
            internal_order_id: parent_id.clone(),
            venue_order_id: "v-1".into(),
            transaction_hash: None,
        })
        .unwrap();

    let err = manager
        .apply_intents(
            [
                OrderIntent::ModifyLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 5.0,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 0.0,
                    quantity: 5.0,
                    post_only: true,
                },
            ],
            200,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        OrderManagerError::InvalidOrder { field: "price", .. }
    ));

    assert_eq!(manager.orders().len(), 1);
    let parent = manager.live_order(&parent_id).unwrap();
    assert_eq!(parent.status, OrderStatus::Resting);
    assert_eq!(parent.updated_timestamp, 105);
    assert_eq!(parent.replaced_by, None);
    assert_eq!(manager.resting_orders_for(&actor, &instrument).len(), 1);
}

#[test]
fn revert_unsent_requests_unwinds_submit_cancel_and_replace() {
    let mut manager = OrderManager::new("Strategy:test");
    let instrument = InstrumentId::from("HYPERLIQUID.MONUSDCP");
    let actor = ActorId::from("Quoter:q1");

    // Seed a resting buy and a pending-submit sell.
    let seeded = manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 100.0,
                    quantity: 5.0,
                    post_only: true,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 5.0,
                    post_only: true,
                },
            ],
            100,
        )
        .unwrap();
    let buy_id = seeded[0].internal_order_id().clone();
    let sell_id = seeded[1].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 105,
            internal_order_id: buy_id.clone(),
            venue_order_id: "v-buy".into(),
            transaction_hash: None,
        })
        .unwrap();

    // Apply a replace on buy, cancel on sell, plus a new IOC order.
    let requests = manager
        .apply_intents(
            [
                OrderIntent::ModifyLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 6.0,
                },
                OrderIntent::Cancel {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                },
                OrderIntent::SubmitIoc {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    limit_price: 101.0,
                    quantity: 2.0,
                },
            ],
            200,
        )
        .unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        manager.live_order(&buy_id).unwrap().status,
        OrderStatus::PendingCancel
    );
    assert!(manager.live_order(&buy_id).unwrap().replaced_by.is_some());
    assert_eq!(
        manager.live_order(&sell_id).unwrap().status,
        OrderStatus::PendingSubmitAndCancel
    );
    assert_eq!(manager.in_flight_ioc_for(&actor, &instrument).buy, 2.0);

    // Reverting all three requests restores every order and index.
    manager.revert_unsent_requests(&requests);

    assert_eq!(manager.orders().len(), 2);
    let buy = manager.live_order(&buy_id).unwrap();
    assert_eq!(buy.status, OrderStatus::Resting);
    assert_eq!(buy.replaced_by, None);
    let sell = manager.live_order(&sell_id).unwrap();
    assert_eq!(sell.status, OrderStatus::PendingSubmit);
    assert_eq!(manager.resting_orders_for(&actor, &instrument).len(), 2);
    assert_eq!(manager.in_flight_ioc_for(&actor, &instrument).buy, 0.0);

    // Reverting a same-batch Submit + Cancel on a fresh order removes it cleanly,
    // and reverting a standalone Cancel of a Resting order restores it to Resting.
    let fresh_requests = manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 98.0,
                    quantity: 1.0,
                    post_only: true,
                },
                OrderIntent::CancelOrder {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    internal_order_id: buy_id.clone(),
                },
            ],
            300,
        )
        .unwrap();
    let fresh_id = fresh_requests[0].internal_order_id().clone();
    let cancel_fresh = manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                internal_order_id: fresh_id.clone(),
            }],
            301,
        )
        .unwrap();
    let combined = vec![
        fresh_requests[0].clone(),
        fresh_requests[1].clone(),
        cancel_fresh[0].clone(),
    ];
    manager.revert_unsent_requests(&combined);
    assert!(manager.live_order(&fresh_id).is_none());
    assert_eq!(
        manager.live_order(&buy_id).unwrap().status,
        OrderStatus::Resting
    );
    assert_eq!(manager.resting_orders_for(&actor, &instrument).len(), 2);
    assert!(manager.has_open_orders());
    assert_eq!(manager.orders_on_venue_book(&instrument).count(), 1);
}

#[test]
fn rolled_back_and_reverted_orders_are_not_treated_as_pruned() {
    let mut manager = OrderManager::new("Strategy:test");
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let actor = ActorId::from("Quoter:q1");

    // Aborted apply_intents restores next_nonce so the rolled-back ID is not pruned.
    let err = manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 100.0,
                    quantity: 5.0,
                    post_only: true,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 0.0,
                    quantity: 5.0,
                    post_only: true,
                },
            ],
            100,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        OrderManagerError::InvalidOrder { field: "price", .. }
    ));
    assert!(!manager.has_open_orders());

    let rolled_back_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    let event_err = manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 101,
            internal_order_id: rolled_back_id.clone(),
            fill_id: "f-1".into(),
            side: Side::Buy,
            price: 100.0,
            quantity: 5.0,
            fee_quote: 0.0,
            liquidity: FillLiquidity::Passive,
            left_book: false,
            transaction_hash: None,
        })
        .unwrap_err();
    assert!(matches!(event_err, OrderManagerError::UnknownOrder(_)));

    // A reverted unsent Submit must also fail with UnknownOrder (never silently
    // dropped as pruned) if an unexpected venue event arrives for it.
    let sent = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 100.0,
                quantity: 5.0,
                post_only: true,
            }],
            102,
        )
        .unwrap();
    let reverted_id = sent[0].internal_order_id().clone();
    assert_eq!(reverted_id, rolled_back_id);
    manager.revert_unsent_requests(&sent);
    assert!(!manager.has_open_orders());

    let late_fill = manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 103,
            internal_order_id: reverted_id,
            fill_id: "f-2".into(),
            side: Side::Buy,
            price: 100.0,
            quantity: 5.0,
            fee_quote: 0.0,
            liquidity: FillLiquidity::Passive,
            left_book: false,
            transaction_hash: None,
        })
        .unwrap_err();
    assert!(matches!(late_fill, OrderManagerError::UnknownOrder(_)));
}

#[test]
fn revert_unsent_replace_does_not_revert_parent_if_child_already_advanced() {
    let mut manager = OrderManager::new("Strategy:test");
    let instrument = InstrumentId::from("HYPERLIQUID.MONUSDCP");
    let actor = ActorId::from("Quoter:q1");

    let initial = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 100.0,
                quantity: 5.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();
    let parent_id = initial[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 105,
            internal_order_id: parent_id.clone(),
            venue_order_id: "v-1".into(),
            transaction_hash: None,
        })
        .unwrap();

    let replace = manager
        .apply_intents(
            [OrderIntent::ModifyLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.5,
                quantity: 5.0,
            }],
            110,
        )
        .unwrap();
    let child_id = replace[0].internal_order_id().clone();
    // Child was already accepted by the venue.
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 115,
            internal_order_id: child_id.clone(),
            venue_order_id: "v-2".into(),
            transaction_hash: None,
        })
        .unwrap();

    // Reverting the Replace now must be a no-op for both child and parent.
    manager.revert_unsent_requests(&replace);
    assert_eq!(
        manager.live_order(&child_id).unwrap().status,
        OrderStatus::Resting
    );
    let parent = manager.live_order(&parent_id).unwrap();
    assert_eq!(parent.status, OrderStatus::PendingCancel);
    assert_eq!(parent.replaced_by.as_ref(), Some(&child_id));
}

/// A resting `PENDLELOB` order keeps its rate, whose price rises with time for
/// `PT` and falls for `YT`. Only a `PT` bid and a `YT` ask can fill past their
/// submitted price, and only while resting.
#[test]
fn pendle_lob_passive_fill_can_pass_the_limit_only_as_its_rate_drifts() {
    use crate::transitions::apply_fill;
    let accepts_at = |token: &str, side, liquidity, price| {
        let id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
        let mut order = manager_with_live_bid().live_order(&id).unwrap().clone();
        order.instrument = InstrumentId::from(token);
        order.side = side;
        order.price = 0.5;
        apply_fill(&mut order, 120, "f1", liquidity, side, price, 1.0, 0.0).is_ok()
    };
    let accepts = |token, side, liquidity| {
        let worse = if side == Side::Buy { 0.51 } else { 0.49 };
        accepts_at(token, side, liquidity, worse)
    };
    let pt = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let yt = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    assert!(accepts(pt, Side::Buy, FillLiquidity::Passive));
    assert!(accepts(yt, Side::Sell, FillLiquidity::Passive));
    assert!(!accepts(pt, Side::Sell, FillLiquidity::Passive));
    assert!(!accepts(yt, Side::Buy, FillLiquidity::Passive));
    for liquidity in [FillLiquidity::Aggressive, FillLiquidity::Unknown] {
        assert!(!accepts(pt, Side::Buy, liquidity));
        assert!(!accepts(yt, Side::Sell, liquidity));
    }
    let amm = "PENDLE.143.PT_USDAT_14JAN2027_88C5D8";
    assert!(!accepts(amm, Side::Buy, FillLiquidity::Passive));
    // No rate is worth a full unit before maturity.
    assert!(accepts_at(pt, Side::Buy, FillLiquidity::Passive, 0.999));
    for price in [1.0, 50.0] {
        assert!(!accepts_at(pt, Side::Buy, FillLiquidity::Passive, price));
    }
}

/// `PENDLELOB` settles 6-decimal markets in whole units of 0.000001, rounded
/// against the maker. On a few `YT` that is more than the price slack.
#[test]
fn pendle_lob_small_passive_fill_can_pay_the_rounded_unit() {
    use crate::transitions::apply_fill;
    let accepts = |instrument: &str, side, limit: f64, price: f64, quantity| {
        let id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
        let mut order = manager_with_live_bid().live_order(&id).unwrap().clone();
        order.instrument = InstrumentId::from(instrument);
        order.side = side;
        order.price = limit;
        let liquidity = FillLiquidity::Passive;
        apply_fill(&mut order, 120, "f1", liquidity, side, price, quantity, 0.0).is_ok()
    };
    let pt = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let yt = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    // 5 YT at 0.0036579 are worth 18289.5 units, so the bid pays 18290.
    assert!(accepts(yt, Side::Buy, 0.003_657_9, 0.018_290 / 5.0, 5.0));
    assert!(accepts(pt, Side::Sell, 0.996_342_1, 0.049_817 / 0.05, 0.05));
    // Two units more are not a rounding.
    assert!(!accepts(yt, Side::Buy, 0.003_657_9, 0.018_292 / 5.0, 5.0));
    assert!(!accepts(
        "KURU2.MONUSDC",
        Side::Buy,
        0.003_657_9,
        0.018_290 / 5.0,
        5.0
    ));
}

#[test]
fn passive_fill_worse_than_limit_is_rejected_for_open_canceled_and_expired_orders() {
    let mut manager = manager_with_live_bid();
    let order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");

    // Passive Buy fill above limit is rejected on an open order.
    for bad_price in [99.6, 1_000_000.0] {
        let error = manager
            .apply_order_event(OrderEvent::Filled {
                timestamp: 120,
                internal_order_id: order_id.clone(),
                fill_id: format!("bad-{bad_price}"),
                liquidity: FillLiquidity::Passive,
                side: Side::Buy,
                price: bad_price,
                quantity: 1.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            })
            .unwrap_err();
        assert!(
            matches!(
                error,
                OrderManagerError::InvalidOrder { field: "price", .. }
            ),
            "expected price error for {bad_price}, got {error:?}"
        );
    }
    assert_eq!(manager.live_order(&order_id).unwrap().filled_quantity, 0.0);

    // Passive Buy fill strictly better than limit (e.g. CLMM LP range) is accepted.
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 121,
            internal_order_id: order_id.clone(),
            fill_id: "clmm-improved".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.4,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(manager.live_order(&order_id).unwrap().filled_quantity, 1.0);

    // Cancel the order, then verify apply_fill_after_cancel rejects worse-than-limit prices.
    manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                internal_order_id: order_id.clone(),
            }],
            130,
        )
        .unwrap();
    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 135,
            internal_order_id: order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let error = manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 140,
            internal_order_id: order_id.clone(),
            fill_id: "bad-after-cancel".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 105.0,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap_err();
    assert!(matches!(
        error,
        OrderManagerError::InvalidOrder { field: "price", .. }
    ));

    // A passive fill within KURU2/HelloTrade rounding slack still counts after cancel.
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 145,
            internal_order_id: order_id.clone(),
            fill_id: "good-after-cancel".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.5 * (1.0 + 5e-6),
            quantity: 2.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(manager.live_order(&order_id).unwrap().filled_quantity, 3.0);

    // Expired order also enforces fill price validation via apply_fill_after_cancel.
    let mut exp_manager = manager_with_live_bid();
    let exp_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    exp_manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 120,
            internal_order_id: exp_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert!(matches!(
        exp_manager.apply_order_event(OrderEvent::Filled {
            timestamp: 125,
            internal_order_id: exp_id,
            fill_id: "bad-after-expire".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Buy,
            price: 105.0,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }),
        Err(OrderManagerError::InvalidOrder { field: "price", .. })
    ));
}

#[test]
fn duplicate_fill_id_with_left_book_is_ignored_without_closing_order() {
    let mut manager = manager_with_live_bid();
    let order_id = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 120,
            internal_order_id: order_id.clone(),
            fill_id: "kuru2:42".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.5,
            quantity: 2.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    // Replay the same fill_id with forged price/qty/side and left_book=true.
    let result = manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 125,
            internal_order_id: order_id.clone(),
            fill_id: "kuru2:42".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 1_000_000.0,
            quantity: 1_000_000.0,
            fee_quote: 1_000_000.0,
            transaction_hash: None,
            left_book: true,
        })
        .unwrap();
    assert_eq!(result, None);
    let order = manager.live_order(&order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Resting);
    assert_eq!(order.filled_quantity, 2.0);
    assert_eq!(order.remaining_quantity, 8.0);
}

#[test]
fn aggressive_fill_allows_price_improvement_and_fee_inclusive_ioc_but_rejects_worse_than_limit() {
    let mut manager = OrderManager::new("Strategy:test");
    let buy = manager
        .apply_intents(
            [OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Taker:t1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                limit_price: 100.0,
                quantity: 5.0,
            }],
            100,
        )
        .unwrap()[0]
        .internal_order_id()
        .clone();
    let sell = manager
        .apply_intents(
            [OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Taker:t1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.0,
                quantity: 5.0,
            }],
            101,
        )
        .unwrap()[0]
        .internal_order_id()
        .clone();

    // Worse than limit (beyond 20 bps fee tolerance) is rejected for both sides.
    assert!(matches!(
        manager.apply_order_event(OrderEvent::Filled {
            timestamp: 110,
            internal_order_id: buy.clone(),
            fill_id: "buy-worse".to_owned(),
            liquidity: FillLiquidity::Aggressive,
            side: Side::Buy,
            price: 100.5,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }),
        Err(OrderManagerError::InvalidOrder { field: "price", .. })
    ));
    assert!(matches!(
        manager.apply_order_event(OrderEvent::Filled {
            timestamp: 111,
            internal_order_id: sell.clone(),
            fill_id: "sell-worse".to_owned(),
            liquidity: FillLiquidity::Aggressive,
            side: Side::Sell,
            price: 99.5,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }),
        Err(OrderManagerError::InvalidOrder { field: "price", .. })
    ));

    // Fee-inclusive Crystal-style IOC fill (~3.3 bps above limit) is accepted.
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 111,
            internal_order_id: buy.clone(),
            fill_id: "buy-crystal-fee".to_owned(),
            liquidity: FillLiquidity::Aggressive,
            side: Side::Buy,
            price: 100.033,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    // Price improvement is accepted for both sides.
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 112,
            internal_order_id: buy.clone(),
            fill_id: "buy-better".to_owned(),
            liquidity: FillLiquidity::Aggressive,
            side: Side::Buy,
            price: 99.0,
            quantity: 2.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 113,
            internal_order_id: sell.clone(),
            fill_id: "sell-better".to_owned(),
            liquidity: FillLiquidity::Aggressive,
            side: Side::Sell,
            price: 101.0,
            quantity: 2.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();
    assert_eq!(manager.live_order(&buy).unwrap().filled_quantity, 3.0);
    assert_eq!(manager.live_order(&sell).unwrap().filled_quantity, 2.0);
}

#[test]
fn duplicate_rejected_and_expired_events_are_idempotent() {
    let bid = InternalOrderId::from("Strategy:test|Quoter:q1|buy|1");

    let mut rejected = OrderManager::new("Strategy:test");
    rejected
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
                post_only: true,
            }],
            100,
        )
        .unwrap();
    let reject_event = |timestamp| OrderEvent::Rejected {
        timestamp,
        internal_order_id: bid.clone(),
        reason: RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned()),
        transaction_hash: None,
    };
    assert!(
        rejected
            .apply_order_event(reject_event(110))
            .unwrap()
            .is_some()
    );
    assert_eq!(status(&rejected, &bid), OrderStatus::Rejected);
    assert_eq!(rejected.apply_order_event(reject_event(111)).unwrap(), None);
    assert_eq!(status(&rejected, &bid), OrderStatus::Rejected);

    let mut expired = manager_with_live_bid();
    let expire_event = |timestamp| OrderEvent::Expired {
        timestamp,
        internal_order_id: bid.clone(),
        transaction_hash: None,
    };
    assert!(
        expired
            .apply_order_event(expire_event(120))
            .unwrap()
            .is_some()
    );
    assert_eq!(status(&expired, &bid), OrderStatus::Expired);
    assert_eq!(expired.apply_order_event(expire_event(121)).unwrap(), None);
    assert_eq!(status(&expired, &bid), OrderStatus::Expired);
}

#[test]
fn cancel_rejected_as_already_filled_moves_pending_submit_and_cancel_to_pending_fill() {
    let mut manager = OrderManager::new("Strategy:test");
    let actor = ActorId::from("Quoter:q1");
    let instrument = InstrumentId::from("ATLAS.MONUSDC");

    let reqs = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 100.0,
                quantity: 1.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let order_id = reqs[0].internal_order_id().clone();

    manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                internal_order_id: order_id.clone(),
            }],
            101,
        )
        .unwrap();
    assert_eq!(
        status(&manager, &order_id),
        OrderStatus::PendingSubmitAndCancel
    );

    // Other cancel rejections on PendingSubmitAndCancel still revert to PendingSubmit.
    manager
        .apply_order_event(cancel_rejected(
            102,
            &order_id,
            RejectReason::RateLimited("slow down".to_owned()),
        ))
        .unwrap();
    assert_eq!(status(&manager, &order_id), OrderStatus::PendingSubmit);

    // Cancel again, then reject with OrderAlreadyFilled -> PendingFill.
    manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                internal_order_id: order_id.clone(),
            }],
            103,
        )
        .unwrap();
    assert_eq!(
        status(&manager, &order_id),
        OrderStatus::PendingSubmitAndCancel
    );

    manager
        .apply_order_event(cancel_rejected(
            104,
            &order_id,
            RejectReason::OrderAlreadyFilled,
        ))
        .unwrap();
    assert_eq!(status(&manager, &order_id), OrderStatus::PendingFill);
    assert!(manager.orders_on_venue_book(&instrument).next().is_none());

    // While PendingFill (even with venue_order_id == None), further cancels/modifies emit no requests.
    let follow_up = manager
        .apply_intents(
            [
                OrderIntent::CancelOrder {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    internal_order_id: order_id.clone(),
                },
                OrderIntent::ModifyLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 1.0,
                },
                OrderIntent::CancelAllForActor {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                },
            ],
            105,
        )
        .unwrap();
    assert!(follow_up.is_empty());

    // A late ack records the venue order ID without returning the order to Resting
    // or adding it to orders_on_venue_book.
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 106,
            internal_order_id: order_id.clone(),
            venue_order_id: VenueOrderId::from("v-1"),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(status(&manager, &order_id), OrderStatus::PendingFill);
    assert_eq!(
        manager.live_order(&order_id).unwrap().venue_order_id,
        Some(VenueOrderId::from("v-1"))
    );
    assert!(manager.orders_on_venue_book(&instrument).next().is_none());

    // The matching fill closes the order cleanly.
    manager
        .apply_order_event(OrderEvent::Filled {
            timestamp: 107,
            internal_order_id: order_id.clone(),
            fill_id: "f-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 100.0,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: true,
        })
        .unwrap();
    assert_eq!(status(&manager, &order_id), OrderStatus::Filled);
    assert!(!manager.has_open_orders());
    assert!(manager.resting_orders_for(&actor, &instrument).is_empty());
}

#[test]
fn grouped_fill_is_accounted_once_without_assigning_a_modify() {
    let instrument = "HYPERLIQUID.BTCUSDCP";
    let mut manager = live_bid_on(instrument);
    let [parent, a, c] =
        [1, 2, 4].map(|i| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{i}")));
    // Both outer quantities encode as 41 lots in the Hyperliquid adapter.
    // Their original floats differ by more than eight relative epsilons.
    for (price, size) in [
        (99.4, 0.0004099999999999996),
        (99.3, 0.00041),
        (99.4_f64.next_up(), 0.00041000000000000037),
    ] {
        let mut intent = modify_bid_on(instrument, price);
        let OrderIntent::ModifyLimit { quantity, .. } = &mut intent else {
            unreachable!()
        };
        *quantity = size;
        manager.apply_intents([intent], 120).unwrap();
    }
    let mut trade = GroupFill {
        candidates: vec![a.clone(), c.clone()],
        venue_order_id: "88".into(),
        fill_id: "tid".into(),
        liquidity: FillLiquidity::Passive,
        price: 99.4,
        side: Side::Buy,
        quantity: 0.0002,
        fee_quote: -0.01,
        transaction_hash: None,
    };
    let mut invalid = trade.clone();
    // A numeric suffix could collide with a future individual order.
    invalid.venue_order_id = "88|buy|5".into();
    assert!(manager.apply_order_event(invalid.into_event(125)).is_err());
    let mut invalid = trade.clone();
    // Acknowledged orders still cannot be candidates.
    invalid.candidates[1] = parent;
    assert!(manager.apply_order_event(invalid.into_event(125)).is_err());
    let applied = manager
        .apply_order_event(trade.clone().into_event(126))
        .unwrap()
        .unwrap();
    assert!(matches!(applied, OrderEvent::Filled { .. }));
    assert_eq!(
        manager
            .apply_order_event(trade.clone().into_event(126))
            .unwrap(),
        None
    );
    trade.fill_id = "tid2".into();
    manager.apply_order_event(trade.into_event(127)).unwrap();
    let record = manager.live_order(applied.internal_order_id()).unwrap();
    assert!(!record.is_open());
    assert_eq!(record.filled_quantity, 0.0004);
    assert_eq!(record.fee_quote, -0.02);
    assert_eq!(record.venue_order_id.as_ref().unwrap().as_str(), "88");
    for id in [a, c] {
        assert_eq!(manager.live_order(&id).unwrap().filled_quantity, 0.);
        manager
            .apply_order_event(OrderEvent::Expired {
                internal_order_id: id,
                timestamp: 128,
                transaction_hash: None,
            })
            .unwrap();
    }
}

/// A fill that matches several modifies counts as canceling only if we were
/// canceling every one of them. The newest one of a chain is still wanted.
#[test]
fn grouped_fill_was_canceling_only_if_every_candidate_was() {
    let instrument = "HYPERLIQUID.BTCUSDCP";
    for (candidates, expected) in [([2, 3], true), ([2, 4], false)] {
        let mut manager = live_bid_on(instrument);
        // Orders 2, 3 and 4, at prices the venue cannot tell apart.
        for price in [99.4, 99.4_f64.next_up(), 99.4] {
            manager
                .apply_intents([modify_bid_on(instrument, price)], 120)
                .unwrap();
        }
        let candidates =
            candidates.map(|i| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{i}")));
        let quantity = manager.live_order(&candidates[0]).unwrap().quantity / 4.0;
        let trade = |fill_id: &str| GroupFill {
            candidates: candidates.to_vec(),
            venue_order_id: "88".into(),
            fill_id: fill_id.into(),
            liquidity: FillLiquidity::Passive,
            price: 99.4,
            side: Side::Buy,
            quantity,
            fee_quote: 0.0,
            transaction_hash: None,
        };
        let first = trade("first").into_event(126);
        let record = first.internal_order_id().clone();
        manager.apply_order_event(first).unwrap().unwrap();
        assert_eq!(
            manager.live_order(&record).unwrap().filled_while_canceling,
            expected
        );

        // Canceling the newest one too does not change the answer.
        let cancel = OrderIntent::Cancel {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
        };
        manager.apply_intents([cancel], 127).unwrap();
        let newest = InternalOrderId::from("Strategy:test|Quoter:q1|buy|4");
        assert_eq!(
            status(&manager, &newest),
            OrderStatus::PendingSubmitAndCancel
        );
        manager
            .apply_order_event(trade("second").into_event(128))
            .unwrap()
            .unwrap();
        let record = manager.live_order(&record).unwrap();
        assert_eq!(record.filled_quantity, quantity * 2.0);
        assert_eq!(record.filled_while_canceling, expected);
    }
}

#[test]
fn late_ack_after_pre_ack_cancel_was_accepted_changes_nothing() {
    let mut manager = OrderManager::new("Strategy:test");
    let requests = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.5,
                quantity: 5.0,
                post_only: false,
            }],
            100,
        )
        .unwrap();
    let order_id = requests[0].internal_order_id().clone();

    manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                internal_order_id: order_id.clone(),
            }],
            101,
        )
        .unwrap();
    assert_eq!(
        status(&manager, &order_id),
        OrderStatus::PendingSubmitAndCancel
    );

    manager
        .apply_order_event(OrderEvent::CancelAccepted {
            timestamp: 102,
            internal_order_id: order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(status(&manager, &order_id), OrderStatus::Canceled);

    let applied = manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 103,
            internal_order_id: order_id.clone(),
            venue_order_id: VenueOrderId::from("late-v1"),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(applied, None);
    let order = manager.live_order(&order_id).unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    assert_eq!(order.venue_order_id, None);
    assert_eq!(order.updated_timestamp, 102);
    assert!(!manager.has_open_orders());
}

#[test]
fn late_ack_after_terminal_fill_or_expiry_changes_nothing_while_rejected_errors() {
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let submit = |manager: &mut OrderManager, ts: monte_core::Timestamp| {
        manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 5.0,
                    post_only: false,
                }],
                ts,
            )
            .unwrap()[0]
            .internal_order_id()
            .clone()
    };

    // Filled before Accepted
    let mut filled_mgr = OrderManager::new("Strategy:test");
    let filled_id = submit(&mut filled_mgr, 100);
    filled_mgr
        .apply_order_event(OrderEvent::Filled {
            timestamp: 101,
            internal_order_id: filled_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.5,
            quantity: 5.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: true,
        })
        .unwrap();
    assert_eq!(
        filled_mgr
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 102,
                internal_order_id: filled_id.clone(),
                venue_order_id: VenueOrderId::from("v-filled"),
                transaction_hash: None,
            })
            .unwrap(),
        None
    );
    assert_eq!(status(&filled_mgr, &filled_id), OrderStatus::Filled);

    // Expired before Accepted
    let mut expired_mgr = OrderManager::new("Strategy:test");
    let expired_id = submit(&mut expired_mgr, 200);
    expired_mgr
        .apply_order_event(OrderEvent::Expired {
            timestamp: 201,
            internal_order_id: expired_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    assert_eq!(
        expired_mgr
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 202,
                internal_order_id: expired_id.clone(),
                venue_order_id: VenueOrderId::from("v-expired"),
                transaction_hash: None,
            })
            .unwrap(),
        None
    );
    assert_eq!(status(&expired_mgr, &expired_id), OrderStatus::Expired);

    // Rejected never reached the book, so Accepted remains an invalid transition.
    let mut rejected_mgr = OrderManager::new("Strategy:test");
    let rejected_id = submit(&mut rejected_mgr, 300);
    rejected_mgr
        .apply_order_event(OrderEvent::Rejected {
            timestamp: 301,
            internal_order_id: rejected_id.clone(),
            reason: RejectReason::VenueError("post-only".to_owned()),
            transaction_hash: None,
        })
        .unwrap();
    let err = rejected_mgr
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 302,
            internal_order_id: rejected_id,
            venue_order_id: VenueOrderId::from("v-rejected"),
            transaction_hash: None,
        })
        .unwrap_err();
    assert!(matches!(
        err,
        OrderManagerError::InvalidTransition {
            status: OrderStatus::Rejected,
            event: "accepted",
            ..
        }
    ));
}

#[test]
fn inline_order_batch_spills_and_rolls_back_in_reverse_order() {
    let mut manager = OrderManager::new("Strategy:test");
    let submit = || submit_bid_on("KURU1.MONUSDC");
    let pair = manager
        .apply_intents_inline([submit(), submit()], 1)
        .unwrap();
    assert!(!pair.spilled());
    let mut invalid = submit();
    if let OrderIntent::SubmitLimit { quantity, .. } = &mut invalid {
        *quantity = 0.0;
    }
    assert!(
        manager
            .apply_intents_inline([cancel_bid(), cancel_bid(), submit(), invalid], 2)
            .is_err()
    );
    assert_eq!(manager.orders().len(), 2);
    let batch = manager
        .apply_intents_inline([cancel_bid(), cancel_bid(), submit()], 3)
        .unwrap();
    assert!(batch.spilled());
    assert_eq!(batch[0].internal_order_id(), pair[0].internal_order_id());
    assert_eq!(batch[1].internal_order_id(), pair[1].internal_order_id());
    assert_eq!(
        batch[2].internal_order_id().as_str(),
        "Strategy:test|Quoter:q1|buy|3"
    );
}

#[test]
fn numeric_handles_verify_wire_ids_and_survive_wrap_and_revert() {
    let mut manager = OrderManager::new("Strategy:test");
    let batch = manager
        .apply_intents((0..130).map(|_| submit_bid_on("KURU1.MONUSDC")), 100)
        .unwrap();
    let id = |n| InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{n}"));
    assert_eq!(manager.orders().len(), 130);
    assert_eq!(
        manager.ordered_values().nth(70),
        manager.orders().values().nth(70)
    );
    {
        let mut orders = manager.ordered_values();
        for (remaining, expected) in (1..=130).rev().zip(manager.orders().values()) {
            assert_eq!(orders.size_hint(), (remaining, Some(remaining)));
            assert_eq!(orders.next(), Some(expected));
        }
        assert_eq!(orders.size_hint(), (0, Some(0)));
        assert_eq!(orders.next(), None);
    }
    for n in 1..=130 {
        assert_eq!(manager.live_order(&id(n)).unwrap().nonce, n);
    }
    for wrong in [
        "Strategy:other|Quoter:q1|buy|1",
        "Strategy:test|Quoter:q1|sell|65",
        "Strategy:test|Quoter:q1|buy|01",
    ] {
        assert!(manager.live_order(&InternalOrderId::from(wrong)).is_none());
    }
    manager.revert_unsent_requests(&batch[..1]);
    assert!(manager.live_order(&id(1)).is_none());
    assert_eq!(manager.orders().len(), 129);
    for n in [65, 129] {
        assert_eq!(manager.live_order(&id(n)).unwrap().nonce, n);
    }
    manager.revert_unsent_requests(&batch[1..]);
    assert!(manager.orders().is_empty());
    assert!(!manager.has_open_orders());
}

#[test]
fn archived_fills_keep_wire_identity_after_slot_reuse() {
    let mut manager = OrderManager::new("Strategy:test");
    for i in 1..=130 {
        let requests = manager
            .apply_intents([submit_bid_on("KURU1.MONUSDC")], 100)
            .unwrap();
        assert_eq!(manager.direct_order_count(), 1);
        let id = InternalOrderId::from(requests[0].internal_order_id().as_str());
        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 101,
                internal_order_id: id.clone(),
                venue_order_id: VenueOrderId::from(format!("v{i}")),
                transaction_hash: None,
            })
            .unwrap();
        manager
            .apply_order_event(bid_fill(102, &id, "fill", 10.0))
            .unwrap();
        assert_eq!(manager.direct_order_count(), 0);
    }
    manager
        .apply_intents([submit_bid_on("KURU1.MONUSDC")], 103)
        .unwrap();
    assert_eq!(manager.ordered_values().count(), 131);
    assert!(manager.ordered_values().eq(manager.orders().values()));
    for i in 1..=130 {
        let id = InternalOrderId::from(format!("Strategy:test|Quoter:q1|buy|{i}"));
        assert_eq!(manager.live_order(&id).unwrap().status, OrderStatus::Filled);
        assert!(
            manager
                .apply_order_event(bid_fill(104, &id, "fill", 10.0))
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn spilled_resting_orders_cancel_oldest_first_across_slot_wraps() {
    let mut manager = OrderManager::new("Strategy:test");
    let batch = manager
        .apply_intents((0..130).map(|_| submit_bid_on("KURU1.MONUSDC")), 100)
        .unwrap();
    for submit in batch {
        let cancel = manager.apply_intents([cancel_bid()], 101).unwrap();
        assert_eq!(cancel[0].internal_order_id(), submit.internal_order_id());
        manager
            .apply_order_event(OrderEvent::CancelAccepted {
                timestamp: 102,
                internal_order_id: submit.internal_order_id().clone(),
                transaction_hash: None,
            })
            .unwrap();
    }
    assert!(!manager.has_open_orders());
    assert_eq!(manager.unordered_values().count(), 130);
    manager.prune_ended(102 + PRUNED_ORDER_RETENTION_NS);
    assert_eq!(manager.unordered_values().count(), 0);
}
