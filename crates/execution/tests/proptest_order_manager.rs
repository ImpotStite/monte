//! Stateful property tests for `OrderManager` transitions and index coherence:
//! - `0.0 <= filled_quantity <= quantity + fill_slack(quantity)` and `remaining_quantity >= 0.0`
//! - Terminal orders (`Filled`, `Canceled`, `Rejected`, `Expired`) always have `remaining_quantity == 0.0`
//! - Secondary indices (`resting_orders_for`, `has_open_orders`) exactly match `orders()`
//! - Re-delivering any `fill_id` is always idempotent (`Ok(None)`)

use monte_actors::OrderIntent;
use monte_core::{ActorId, InstrumentId, InternalOrderId, Side, VenueOrderId};
use monte_execution::{FillLiquidity, OrderEvent, OrderManager, OrderStatus, RejectReason};
use proptest::prelude::*;
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
enum Step {
    SubmitLimit {
        side: Side,
        price_ticks: u16,
        qty_tenths: u16,
    },
    SubmitIoc {
        side: Side,
        price_ticks: u16,
        qty_tenths: u16,
    },
    Modify {
        idx: usize,
        new_price_ticks: u16,
        new_qty_tenths: u16,
    },
    Cancel {
        idx: usize,
    },
    Accept {
        idx: usize,
    },
    Reject {
        idx: usize,
    },
    CancelAccept {
        idx: usize,
    },
    CancelReject {
        idx: usize,
        already_filled: bool,
    },
    Fill {
        idx: usize,
        qty_tenths: u16,
        left_book: bool,
        dup_last_fill: bool,
    },
    Expire {
        idx: usize,
    },
}

fn side_strategy() -> impl Strategy<Value = Side> {
    prop_oneof![Just(Side::Buy), Just(Side::Sell)]
}

fn step_strategy() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => (side_strategy(), 10u16..=30, 1u16..=20)
            .prop_map(|(side, price_ticks, qty_tenths)| Step::SubmitLimit { side, price_ticks, qty_tenths }),
        2 => (side_strategy(), 10u16..=30, 1u16..=20)
            .prop_map(|(side, price_ticks, qty_tenths)| Step::SubmitIoc { side, price_ticks, qty_tenths }),
        2 => (0usize..8, 10u16..=30, 1u16..=20)
            .prop_map(|(idx, new_price_ticks, new_qty_tenths)| Step::Modify { idx, new_price_ticks, new_qty_tenths }),
        2 => (0usize..8).prop_map(|idx| Step::Cancel { idx }),
        3 => (0usize..8).prop_map(|idx| Step::Accept { idx }),
        1 => (0usize..8).prop_map(|idx| Step::Reject { idx }),
        2 => (0usize..8).prop_map(|idx| Step::CancelAccept { idx }),
        2 => (0usize..8, any::<bool>()).prop_map(|(idx, already_filled)| Step::CancelReject { idx, already_filled }),
        4 => (0usize..8, 1u16..=25, any::<bool>(), any::<bool>())
            .prop_map(|(idx, qty_tenths, left_book, dup_last_fill)| Step::Fill { idx, qty_tenths, left_book, dup_last_fill }),
        1 => (0usize..8).prop_map(|idx| Step::Expire { idx }),
    ]
}

fn assert_manager_invariants(
    manager: &OrderManager,
    actor: &ActorId,
    instrument: &InstrumentId,
) -> Result<(), TestCaseError> {
    let mut expected_resting = BTreeSet::new();
    for (id, order) in manager.orders() {
        prop_assert!(
            order.filled_quantity >= 0.0,
            "negative filled_quantity on {id:?}"
        );
        prop_assert!(
            order.remaining_quantity >= 0.0,
            "negative remaining_quantity on {id:?}"
        );
        prop_assert!(order.filled_quantity.is_finite() && order.remaining_quantity.is_finite());
        let slack = 1e-6_f64.max(order.quantity * 1e-6);
        prop_assert!(
            order.filled_quantity <= order.quantity + slack,
            "overfill on {id:?}: filled={} > qty={}",
            order.filled_quantity,
            order.quantity
        );
        if matches!(
            order.status,
            OrderStatus::Filled
                | OrderStatus::Canceled
                | OrderStatus::Rejected
                | OrderStatus::Expired
        ) {
            prop_assert_eq!(
                order.remaining_quantity,
                0.0,
                "terminal order {:?} ({:?}) has non-zero remaining_quantity",
                id,
                order.status
            );
        }
        if order.is_resting() {
            expected_resting.insert(id.clone());
        }
    }

    let actual_resting: BTreeSet<InternalOrderId> = manager
        .resting_orders_for(actor, instrument)
        .into_iter()
        .map(|o| o.internal_order_id)
        .collect();
    prop_assert_eq!(actual_resting, expected_resting, "resting index drift");

    let expected_has_open = manager
        .orders()
        .values()
        .any(|o| o.is_resting() || o.is_open_ioc());
    prop_assert_eq!(
        manager.has_open_orders(),
        expected_has_open,
        "has_open_orders index drift"
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn order_manager_preserves_conservation_and_index_coherence(
        steps in prop::collection::vec(step_strategy(), 1..=60),
    ) {
        let mut manager = OrderManager::new("Strategy:prop");
        let actor = ActorId::from("Quoter:q");
        let instrument = InstrumentId::from("TEST.BTCUSD");
        let mut known_ids: Vec<InternalOrderId> = Vec::new();
        let mut fill_seq: u64 = 0;
        let mut last_fill_id: Option<(InternalOrderId, String, Side, f64, f64)> = None;

        for (step_num, step) in steps.into_iter().enumerate() {
            let ts = (step_num as u64 + 1) * 1_000_000;
            let pick = |idx: usize, ids: &[InternalOrderId]| -> Option<InternalOrderId> {
                if ids.is_empty() {
                    None
                } else {
                    Some(ids[idx % ids.len()].clone())
                }
            };

            match step {
                Step::SubmitLimit { side, price_ticks, qty_tenths } => {
                    let intent = OrderIntent::SubmitLimit {
                        actor_id: actor.clone(),
                        instrument: instrument.clone(),
                        side,
                        price: f64::from(price_ticks),
                        quantity: f64::from(qty_tenths) * 0.1,
                        post_only: true,
                    };
                    if let Ok(reqs) = manager.apply_intents([intent], ts) {
                        for req in reqs {
                            known_ids.push(req.internal_order_id().clone());
                        }
                    }
                }
                Step::SubmitIoc { side, price_ticks, qty_tenths } => {
                    let intent = OrderIntent::SubmitIoc {
                        actor_id: actor.clone(),
                        instrument: instrument.clone(),
                        side,
                        limit_price: f64::from(price_ticks),
                        quantity: f64::from(qty_tenths) * 0.1,
                    };
                    if let Ok(reqs) = manager.apply_intents([intent], ts) {
                        for req in reqs {
                            known_ids.push(req.internal_order_id().clone());
                        }
                    }
                }
                Step::Modify { idx, new_price_ticks, new_qty_tenths } => {
                    let side = if idx.is_multiple_of(2) {
                        Side::Buy
                    } else {
                        Side::Sell
                    };
                    let intent = OrderIntent::ModifyLimit {
                        actor_id: actor.clone(),
                        instrument: instrument.clone(),
                        side,
                        price: f64::from(new_price_ticks),
                        quantity: f64::from(new_qty_tenths) * 0.1,
                    };
                    if let Ok(reqs) = manager.apply_intents([intent], ts) {
                        for req in reqs {
                            let id = req.internal_order_id().clone();
                            if !known_ids.contains(&id) {
                                known_ids.push(id);
                            }
                        }
                    }
                }
                Step::Cancel { idx } => {
                    if let Some(target) = pick(idx, &known_ids) {
                        let intent = OrderIntent::CancelOrder {
                            actor_id: actor.clone(),
                            instrument: instrument.clone(),
                            internal_order_id: target,
                        };
                        let _ = manager.apply_intents([intent], ts);
                    }
                }
                Step::Accept { idx } => {
                    if let Some(id) = pick(idx, &known_ids) {
                        let _ = manager.apply_order_event(OrderEvent::Accepted {
                            timestamp: ts,
                            internal_order_id: id.clone(),
                            venue_order_id: VenueOrderId::from(format!("v-{step_num}")),
                            transaction_hash: None,
                        });
                    }
                }
                Step::Reject { idx } => {
                    if let Some(id) = pick(idx, &known_ids) {
                        let _ = manager.apply_order_event(OrderEvent::Rejected {
                            timestamp: ts,
                            internal_order_id: id,
                            reason: RejectReason::VenueError("rej".to_owned()),
                            transaction_hash: None,
                        });
                    }
                }
                Step::CancelAccept { idx } => {
                    if let Some(id) = pick(idx, &known_ids) {
                        let _ = manager.apply_order_event(OrderEvent::CancelAccepted {
                            timestamp: ts,
                            internal_order_id: id,
                            transaction_hash: None,
                        });
                    }
                }
                Step::CancelReject { idx, already_filled } => {
                    if let Some(id) = pick(idx, &known_ids) {
                        let reason = if already_filled {
                            RejectReason::OrderAlreadyFilled
                        } else {
                            RejectReason::VenueError("cancel-rej".to_owned())
                        };
                        let _ = manager.apply_order_event(OrderEvent::CancelRejected {
                            timestamp: ts,
                            internal_order_id: id,
                            reason,
                            transaction_hash: None,
                        });
                    }
                }
                Step::Fill { idx, qty_tenths, left_book, dup_last_fill } => {
                    if dup_last_fill {
                        if let Some((ref id, ref fid, side, price, qty)) = last_fill_id {
                            // Re-delivering an already-applied fill_id must be a no-op.
                            let res = manager.apply_order_event(OrderEvent::Filled {
                                timestamp: ts,
                                internal_order_id: id.clone(),
                                fill_id: fid.clone(),
                                side,
                                price,
                                quantity: qty,
                                fee_quote: 0.0,
                                liquidity: FillLiquidity::Passive,
                                left_book: false,
                                transaction_hash: None,
                            });
                            if let Ok(applied) = res {
                                prop_assert!(applied.is_none(), "duplicate fill_id must be idempotent");
                            }
                        }
                    } else if let Some(id) = pick(idx, &known_ids) {
                        if let Some(order) = manager.live_order(&id) {
                            let side = order.side;
                            let price = order.price;
                            let qty = (f64::from(qty_tenths) * 0.1).min(order.quantity);
                            fill_seq += 1;
                            let fid = format!("fill-{fill_seq}");
                            let res = manager.apply_order_event(OrderEvent::Filled {
                                timestamp: ts,
                                internal_order_id: id.clone(),
                                fill_id: fid.clone(),
                                side,
                                price,
                                quantity: qty,
                                fee_quote: 0.0,
                                liquidity: FillLiquidity::Passive,
                                left_book,
                                transaction_hash: None,
                            });
                            if matches!(res, Ok(Some(_))) {
                                last_fill_id = Some((id, fid, side, price, qty));
                            }
                        }
                    }
                }
                Step::Expire { idx } => {
                    if let Some(id) = pick(idx, &known_ids) {
                        let _ = manager.apply_order_event(OrderEvent::Expired {
                            timestamp: ts,
                            internal_order_id: id,
                            transaction_hash: None,
                        });
                    }
                }
            }

            assert_manager_invariants(&manager, &actor, &instrument)?;
        }
    }
}
