use super::*;
use monte_core::{InternalOrderId, Side};
use monte_execution::{FillLiquidity, RejectReason};

fn engine() -> StrategyEngine {
    let mut engine = crate::tests::runner_engine();
    // Give the PnL mark a valid two-sided book so order events do not pause
    // the strategy and cancel the orders under test.
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(0, Side::Buy, 99.0, 0.0, 100.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(0, Side::Sell, 101.0, 0.0, 100.0),
        )
        .unwrap();
    engine.take_mode_changes();
    engine
}

fn submit(side: Side, price: f64) -> OrderIntent {
    OrderIntent::SubmitLimit {
        actor_id: "Quoter:runner".into(),
        instrument: "KURU1.MONUSDC".into(),
        side,
        price,
        quantity: 10.0,
        post_only: true,
    }
}

fn start_recovery(engine: &mut StrategyEngine) -> InternalOrderId {
    let requests = engine
        .apply_order_intents(vec![submit(Side::Buy, 99.0)], 1)
        .unwrap();
    let id = requests[0].internal_order_id().clone();
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: id.clone(),
            venue_order_id: "42".into(),
            transaction_hash: None,
        })
        .unwrap();
    let requests = engine
        .apply_order_intents(
            vec![
                OrderIntent::CancelOrder {
                    actor_id: "Quoter:runner".into(),
                    instrument: "KURU1.MONUSDC".into(),
                    internal_order_id: id.clone(),
                },
                submit(Side::Buy, 100.0),
            ],
            3,
        )
        .unwrap();
    let replacement = requests
        .iter()
        .find(|r| matches!(r, OrderRequest::Submit(_)))
        .unwrap()
        .internal_order_id()
        .clone();
    let cycle = engine
        .on_order_event(OrderEvent::CancelRejected {
            timestamp: 4,
            internal_order_id: id.clone(),
            reason: RejectReason::BatchRolledBack,
            transaction_hash: Some("0xbatch".into()),
        })
        .unwrap();
    assert!(
        matches!(cycle.order_requests.as_slice(), [OrderRequest::Cancel(cancel)] if cancel.internal_order_id == id)
    );
    engine
        .on_order_event(OrderEvent::Rejected {
            timestamp: 4,
            internal_order_id: replacement,
            reason: RejectReason::Reverted("transaction reverted".to_owned()),
            transaction_hash: Some("0xbatch".into()),
        })
        .unwrap();
    id
}

#[test]
fn rollback_retries_cancels_without_replacements_until_acknowledged() {
    let mut engine = engine();
    let id = start_recovery(&mut engine);
    // Genuine cancel rejections continue to retry independently; no re-batching.
    for timestamp in 5..8 {
        let cycle = engine
            .on_order_event(OrderEvent::CancelRejected {
                timestamp,
                internal_order_id: id.clone(),
                reason: RejectReason::Reverted("transaction reverted".to_owned()),
                transaction_hash: None,
            })
            .unwrap();
        assert!(
            matches!(cycle.order_requests.as_slice(), [OrderRequest::Cancel(cancel)] if cancel.internal_order_id == id)
        );
        let requests = engine
            .apply_order_intents(vec![submit(Side::Buy, 101.0)], timestamp)
            .unwrap();
        assert!(requests.is_empty());
    }
    // Other side remains available.
    let requests = engine
        .apply_order_intents(vec![submit(Side::Sell, 110.0)], 8)
        .unwrap();
    assert!(matches!(requests.as_slice(), [OrderRequest::Submit(_)]));
    engine
        .on_order_event(OrderEvent::CancelAccepted {
            timestamp: 9,
            internal_order_id: id,
            transaction_hash: None,
        })
        .unwrap();
    let requests = engine
        .apply_order_intents(vec![submit(Side::Buy, 102.0)], 10)
        .unwrap();
    assert!(
        matches!(requests.as_slice(), [OrderRequest::Submit(request)] if request.price == 102.0)
    );
}

#[test]
fn fill_or_expiry_clears_recovery_but_partial_fill_does_not() {
    for expired in [false, true] {
        let mut engine = engine();
        let id = start_recovery(&mut engine);
        engine
            .on_order_event(OrderEvent::Filled {
                timestamp: 5,
                internal_order_id: id.clone(),
                fill_id: "partial".into(),
                liquidity: FillLiquidity::Passive,
                side: Side::Buy,
                price: 99.0,
                quantity: 4.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            })
            .unwrap();
        assert!(
            engine
                .apply_order_intents(vec![submit(Side::Buy, 101.0)], 6)
                .unwrap()
                .is_empty()
        );
        let terminal = if expired {
            OrderEvent::Expired {
                timestamp: 7,
                internal_order_id: id,
                transaction_hash: None,
            }
        } else {
            OrderEvent::Filled {
                timestamp: 7,
                internal_order_id: id,
                fill_id: "remaining".into(),
                liquidity: FillLiquidity::Passive,
                side: Side::Buy,
                price: 99.0,
                quantity: 6.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            }
        };
        engine.on_order_event(terminal).unwrap();
        let requests = engine
            .apply_order_intents(vec![submit(Side::Buy, 102.0)], 8)
            .unwrap();
        assert!(matches!(requests.as_slice(), [OrderRequest::Submit(_)]));
    }
}

fn modify_bid(price: f64) -> OrderIntent {
    OrderIntent::ModifyLimit {
        actor_id: "Quoter:runner".into(),
        instrument: "KURU1.MONUSDC".into(),
        side: Side::Buy,
        price,
        quantity: 10.0,
    }
}

/// A failed modify rejects the new order and rolls back the old one's cancel.
/// The strategy asked to move the old order, not to remove it, so it is left
/// resting for its actor to decide on, and the side can be quoted again.
#[test]
fn failed_modify_leaves_the_old_order_to_its_actor() {
    let mut engine = engine();
    let requests = engine
        .apply_order_intents(vec![submit(Side::Buy, 99.0)], 1)
        .unwrap();
    let parent = requests[0].internal_order_id().clone();
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: parent.clone(),
            venue_order_id: "42".into(),
            transaction_hash: None,
        })
        .unwrap();
    let requests = engine
        .apply_order_intents(vec![modify_bid(100.0)], 3)
        .unwrap();
    let [OrderRequest::Replace(replace)] = requests.as_slice() else {
        panic!("expected a replace, got {requests:?}");
    };

    for event in replace.replacement().rejected(
        4,
        RejectReason::Reverted("transaction reverted".to_owned()),
        Some("0xreplace".into()),
    ) {
        let cycle = engine.on_order_event(event).unwrap();
        assert!(cycle.order_requests.is_empty());
    }

    assert_eq!(
        engine.order_manager.live_order(&parent).unwrap().status,
        monte_execution::OrderStatus::Resting
    );
    let requests = engine
        .apply_order_intents(vec![modify_bid(101.0)], 5)
        .unwrap();
    assert!(
        matches!(requests.as_slice(), [OrderRequest::Replace(replace)] if replace.cancel.internal_order_id == parent)
    );
}

/// The new order of a failed modify stays in the order manager for good, so it
/// must not shield the old order from recovery once the modify is done: a
/// later rollback of a standalone cancel still gets its own retry.
#[test]
fn a_rollback_after_a_failed_modify_still_recovers_the_old_order() {
    let mut engine = engine();
    let requests = engine
        .apply_order_intents(vec![submit(Side::Buy, 99.0)], 1)
        .unwrap();
    let parent = requests[0].internal_order_id().clone();
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: parent.clone(),
            venue_order_id: "42".into(),
            transaction_hash: None,
        })
        .unwrap();
    let requests = engine
        .apply_order_intents(vec![modify_bid(100.0)], 3)
        .unwrap();
    let [OrderRequest::Replace(replace)] = requests.as_slice() else {
        panic!("expected a replace, got {requests:?}");
    };
    for event in replace.replacement().rejected(
        4,
        RejectReason::Reverted("transaction reverted".to_owned()),
        Some("0xreplace".into()),
    ) {
        engine.on_order_event(event).unwrap();
    }

    let requests = engine
        .apply_order_intents(
            vec![OrderIntent::CancelOrder {
                actor_id: "Quoter:runner".into(),
                instrument: "KURU1.MONUSDC".into(),
                internal_order_id: parent.clone(),
            }],
            5,
        )
        .unwrap();
    assert!(matches!(requests.as_slice(), [OrderRequest::Cancel(_)]));
    let cycle = engine
        .on_order_event(OrderEvent::CancelRejected {
            timestamp: 6,
            internal_order_id: parent.clone(),
            reason: RejectReason::BatchRolledBack,
            transaction_hash: Some("0xbatch".into()),
        })
        .unwrap();

    assert!(
        matches!(cycle.order_requests.as_slice(), [OrderRequest::Cancel(cancel)] if cancel.internal_order_id == parent)
    );
    // The side stays quiet until that cancel is acknowledged.
    assert!(
        engine
            .apply_order_intents(vec![submit(Side::Buy, 101.0)], 7)
            .unwrap()
            .is_empty()
    );
}
