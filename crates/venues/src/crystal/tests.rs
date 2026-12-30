use super::abi::{address, read_uint, signature, uint};
use super::events::{FILL, ORDERS, TRADE};
use super::*;
use monte_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId,
};
use monte_execution::{
    CANCEL_BATCH_ROLLBACK_REASON, CancelOrderRequest, ExecutionVenue, OrderEvent,
    REPLACED_ORDER_GONE_REASON, RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};

pub(super) const OWNER: &str = "0x1111111111111111111111111111111111111111";
pub(super) const PRICE: u128 = 20_000_000;
const BASE: u128 = 300_000_000_000_000_000_000;
pub(super) const QUOTE: u128 = 6_000_000;

pub(super) use crate::evm::transport::mock::Mock;
pub(super) fn params() -> CrystalMarketParams {
    CrystalMarketParams {
        instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
        market_address: MON_USDC_MARKET.into(),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: 10u128.pow(21),
        tick_size: 1,
        max_price: 10u128.pow(15),
        min_size: 5_000_000,
        market_type: 1,
    }
}
fn venue() -> CrystalExecutionVenue<Mock> {
    CrystalExecutionVenue::new(
        Mock::default(),
        params(),
        DEFAULT_ROUTER.into(),
        OWNER.into(),
        false,
    )
    .unwrap()
}
pub(super) fn submit(side: Side) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from("test-order"),
        actor_id: ActorId::from("test"),
        instrument: params().instrument,
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 0.02,
        quantity: 300.0,
        post_only: true,
        reference_price: None,
    }
}
fn packed(kind: u8, price: u128, size: u128) -> [u8; 32] {
    let mut word = [0; 32];
    word[0] = kind << 4;
    word[1..11].copy_from_slice(&price.to_be_bytes()[6..]);
    word[11..18].copy_from_slice(&((1u64 << 41) | 42).to_be_bytes()[1..]);
    word[18..].copy_from_slice(&size.to_be_bytes()[2..]);
    word
}
fn log(name: &str, data: Vec<u8>, index: u64) -> ChainLog {
    ChainLog {
        address: DEFAULT_ROUTER.into(),
        topics: vec![
            format!("0x{}", hex::encode(signature(name))),
            format!("0x{}", hex::encode(address(MON_USDC_MARKET).unwrap())),
            format!("0x{}", hex::encode(address(OWNER).unwrap())),
        ],
        data: format!("0x{}", hex::encode(data)),
        log_index: format!("0x{index:x}"),
        removed: false,
    }
}
pub(super) fn order_log(kind: u8, price: u128, size: u128, index: u64) -> ChainLog {
    log(
        ORDERS,
        [
            uint(32).to_vec(),
            uint(32).to_vec(),
            packed(kind, price, size).to_vec(),
        ]
        .concat(),
        index,
    )
}
pub(super) fn receipt(hash: u64, logs: Vec<ChainLog>) -> ChainReceipt {
    ChainReceipt {
        transaction_hash: format!("0x{hash:064x}"),
        timestamp: hash + 10,
        success: true,
        out_of_gas: false,
        logs,
    }
}
const CHILD: &str = "test-order-2";
const CHILD_PRICE: u128 = 21_000_000;
const CHILD_QUOTE: u128 = 6_300_000;

pub(super) fn cancel(internal_order_id: &str) -> CancelOrderRequest {
    let request = submit(Side::Buy);
    CancelOrderRequest {
        timestamp: 2,
        internal_order_id: InternalOrderId::from(internal_order_id),
        venue_order_id: Some(VenueOrderId::from("1")),
        actor_id: request.actor_id,
        instrument: request.instrument,
        side: Side::Buy,
    }
}
/// Replace the accepted bid `test-order` with `test-order-2`.
pub(super) fn replace(price: f64, quantity: f64) -> ReplaceOrderRequest {
    ReplaceOrderRequest {
        cancel: cancel("test-order"),
        submit: SubmitOrderRequest {
            timestamp: 2,
            internal_order_id: InternalOrderId::from(CHILD),
            price,
            quantity,
            ..submit(Side::Buy)
        },
    }
}
/// A maker fill on our bid at `price`, paying `paid` quote of the collateral.
fn bid_fill(price: u128, remaining: u128, received: u128, paid: u128) -> ChainLog {
    let data = [
        packed(1, price, remaining).to_vec(),
        received.to_be_bytes().to_vec(),
        paid.to_be_bytes().to_vec(),
    ]
    .concat();
    log(FILL, data, 0)
}
/// Another trader's transaction that fills the whole accepted bid.
pub(super) fn full_fill() -> ChainReceipt {
    receipt(
        900,
        vec![bid_fill(PRICE, 0, 300_000_000_000_000_000_000, QUOTE)],
    )
}
fn ids(events: &[OrderEvent]) -> Vec<(&'static str, &str)> {
    events
        .iter()
        .map(|event| {
            let kind = match event {
                OrderEvent::Accepted { .. } => "accepted",
                OrderEvent::Rejected { .. } => "rejected",
                OrderEvent::CancelAccepted { .. } => "cancel_accepted",
                OrderEvent::CancelRejected { .. } => "cancel_rejected",
                OrderEvent::Filled { .. } => "filled",
                OrderEvent::Expired { .. } => "expired",
                OrderEvent::FillReversed { .. } => "fill_reversed",
                OrderEvent::GroupFill { .. } => "group_fill",
            };
            (kind, event.internal_order_id().as_str())
        })
        .collect()
}
fn accept(venue: &mut CrystalExecutionVenue<Mock>, side: Side) {
    venue.submit(submit(side)).unwrap();
    venue.transport_mut().receipts.push_back(receipt(
        1,
        vec![order_log(
            if side == Side::Buy { 2 } else { 3 },
            PRICE,
            if side == Side::Buy { QUOTE } else { BASE },
            0,
        )],
    ));
    assert!(matches!(
        venue.poll().as_slice(),
        [OrderEvent::Accepted { .. }]
    ));
}

#[test]
fn price_and_quantity_scaling_rejects_loss_and_overflow() {
    let p = params();
    assert_eq!(p.raw_price(0.02).unwrap(), PRICE);
    // 20,854 ticks of 0.000001, as `(price / tick).floor() * tick` computes it.
    assert_eq!(p.raw_price(0.020853999999999998).unwrap(), 20_854_000);
    assert_eq!(p.raw_base(300.0).unwrap(), BASE);
    assert_eq!(p.resting_size(Side::Buy, PRICE, BASE).unwrap(), QUOTE);
    assert_eq!(p.resting_size(Side::Sell, PRICE, BASE).unwrap(), BASE);
    for price in [0.0, -1.0, f64::NAN, f64::INFINITY, 0.0200001, 1_000_000.0] {
        assert!(p.raw_price(price).is_err(), "{price}");
    }
    assert!(p.raw_base(1e-19).is_err());
    assert!(p.raw_base(1e30).is_err());
    assert!(p.resting_size(Side::Buy, PRICE, 1).is_err());
    let mut btc = p;
    btc.base_decimals = 8;
    btc.scale_factor = 1000;
    btc.market_type = 0;
    assert_eq!(btc.raw_price(100_000.0).unwrap(), 1_000_000);
}

#[test]
fn limit_and_ioc_encode_side_specific_units_and_flags() {
    assert_eq!(
        hex::encode(&signature("limitOrder(address,bool,uint256,uint256,uint256,address)")[..4]),
        "464f873e"
    );
    assert_eq!(
        hex::encode(
            &signature(
                "marketOrder(address,bool,bool,uint256,uint256,uint256,uint256,address,address)"
            )[..4]
        ),
        "7ddfc620"
    );
    assert_eq!(
        hex::encode(&signature("cancelOrder(address,uint256,uint256,uint256,address)")[..4]),
        "04630032"
    );
    assert_eq!(
        hex::encode(
            &signature(
                "replaceOrder(address,uint256,uint256,uint256,uint256,uint256,address,address)"
            )[..4]
        ),
        "163318b4"
    );
    for side in [Side::Buy, Side::Sell] {
        let mut v = venue();
        v.submit(submit(side)).unwrap();
        let data = &v.transport().sent[0];
        assert_eq!(
            &data[..4],
            &signature("limitOrder(address,bool,uint256,uint256,uint256,address)")[..4]
        );
        assert_eq!(
            read_uint(&data[4 + 4 * 32..4 + 5 * 32]).unwrap(),
            if side == Side::Buy { QUOTE } else { BASE }
        );
        assert_eq!(read_uint(&data[4 + 2 * 32..4 + 3 * 32]).unwrap(), 1 << 44);
        let mut v = venue();
        let mut request = submit(side);
        request.order_type = OrderType::Ioc;
        request.time_in_force = TimeInForce::Ioc;
        request.post_only = false;
        v.submit(request).unwrap();
        let data = &v.transport().sent[0];
        assert_eq!(
            read_uint(&data[4 + 2 * 32..4 + 3 * 32]).unwrap(),
            u128::from(side == Side::Sell)
        );
        assert_eq!(read_uint(&data[4 + 5 * 32..4 + 6 * 32]).unwrap(), BASE);
        assert_eq!(read_uint(&data[4 + 3 * 32..4 + 4 * 32]).unwrap(), 2 << 56);
    }
    let data = CrystalCall::Cancel { cloid: 7 }
        .encode(MON_USDC_MARKET, true)
        .unwrap();
    assert_eq!(read_uint(&data[4 + 32..4 + 64]).unwrap(), 1 << 48);
    assert_eq!(read_uint(&data[4 + 96..4 + 128]).unwrap(), 7);
    assert!(
        CrystalCall::Cancel { cloid: 1024 }
            .encode(MON_USDC_MARKET, false)
            .is_err()
    );
}

#[test]
fn failed_preflight_does_not_reserve_id_and_no_accept_before_receipt() {
    let mut v = venue();
    v.transport_mut().fail_send = true;
    assert!(v.submit(submit(Side::Buy)).is_err());
    v.transport_mut().fail_send = false;
    v.submit(submit(Side::Buy)).unwrap();
    assert!(v.poll().is_empty());
    assert!(v.submit(submit(Side::Buy)).is_err());
    let mut reverted = receipt(1, vec![]);
    reverted.success = false;
    reverted.out_of_gas = true;
    v.transport_mut().receipts.push_back(reverted);
    assert!(matches!(
        v.poll().as_slice(),
        [OrderEvent::Rejected { reason: RejectReason::Reverted(reason), .. }]
            if reason == "Crystal transaction reverted: out of gas"
    ));
}

#[test]
fn replace_hands_the_cloid_to_the_new_order_when_it_confirms() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    // The parent still owns the cloid while the replace is pending, so a fill
    // confirmed before it is the parent's.
    v.transport_mut().receipts.extend([
        receipt(
            900,
            vec![bid_fill(
                PRICE,
                3_000_000,
                150_010_000_000_000_000_000,
                3_000_000,
            )],
        ),
        receipt(
            2,
            vec![
                order_log(0, PRICE, 3_000_000, 0),
                order_log(2, CHILD_PRICE, CHILD_QUOTE, 1),
            ],
        ),
        receipt(
            901,
            vec![bid_fill(
                CHILD_PRICE,
                3_150_000,
                150_000_000_000_000_000_000,
                3_150_000,
            )],
        ),
    ]);
    let events = v.poll();
    assert_eq!(
        ids(&events),
        [
            ("filled", "test-order"),
            ("cancel_accepted", "test-order"),
            ("accepted", CHILD),
            ("filled", CHILD),
        ]
    );
    assert!(matches!(
        &events[2],
        OrderEvent::Accepted { venue_order_id, .. } if venue_order_id == &VenueOrderId::from("1")
    ));
    assert!(
        matches!(events[3], OrderEvent::Filled { quantity, .. } if (quantity - 150.0).abs() < 1e-9)
    );

    // The new order cancels by the same cloid; the parent can no longer be
    // canceled.
    assert!(v.cancel(cancel("test-order")).is_err());
    v.cancel(cancel(CHILD)).unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(3, vec![order_log(0, CHILD_PRICE, 3_150_000, 0)]));
    assert_eq!(ids(&v.poll()), [("cancel_accepted", CHILD)]);
    assert!(v.check_health().is_ok());
}

#[test]
fn replace_requires_matching_events() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    v.transport_mut().receipts.push_back(receipt(
        2,
        vec![
            order_log(0, PRICE, QUOTE, 0),
            order_log(2, CHILD_PRICE, CHILD_QUOTE + 1, 1),
        ],
    ));
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
}

#[test]
fn reverted_replace_leaves_the_parent_for_a_standalone_cancel() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    let mut reverted = receipt(2, vec![]);
    reverted.success = false;
    v.transport_mut().receipts.push_back(reverted);
    let events = v.poll();
    assert_eq!(
        ids(&events),
        [("cancel_rejected", "test-order"), ("rejected", CHILD)]
    );
    assert!(matches!(
        &events[0],
        OrderEvent::CancelRejected { reason, .. } if reason == CANCEL_BATCH_ROLLBACK_REASON
    ));
    // The parent kept its cloid and can be canceled on its own.
    v.cancel(cancel("test-order")).unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(3, vec![order_log(0, PRICE, QUOTE, 0)]));
    assert_eq!(ids(&v.poll()), [("cancel_accepted", "test-order")]);
}

#[test]
fn replace_of_an_order_filled_first_rejects_only_the_new_order() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    v.transport_mut()
        .receipts
        .extend([full_fill(), receipt(2, vec![])]);
    let events = v.poll();
    assert_eq!(
        ids(&events),
        [("filled", "test-order"), ("rejected", CHILD)]
    );
    assert!(matches!(
        &events[1],
        OrderEvent::Rejected { reason, .. } if reason == REPLACED_ORDER_GONE_REASON
    ));
    assert!(v.check_health().is_ok());
}

#[test]
fn maker_fill_from_another_transaction_preserves_rebate_and_remaining_size() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    let data = [
        packed(1, PRICE, 3_000_000).to_vec(),
        (150_010_000_000_000_000_000u128).to_be_bytes().to_vec(),
        3_000_000u128.to_be_bytes().to_vec(),
    ]
    .concat();
    v.transport_mut()
        .receipts
        .push_back(receipt(900, vec![log(FILL, data, 0)]));
    let events = v.poll();
    assert!(v.check_health().is_ok());
    let [
        OrderEvent::Filled {
            quantity,
            fee_quote,
            transaction_hash,
            ..
        },
    ] = events.as_slice()
    else {
        panic!("{events:?}")
    };
    assert_eq!(*quantity, 150.0);
    assert!((*fee_quote + 0.0002).abs() < 1e-10);
    // The fill links to the maker's trade, not the transaction that rested it.
    assert_eq!(
        transaction_hash.as_deref(),
        Some(&*format!("0x{:064x}", 900))
    );
    let data = [
        packed(1, PRICE, 0).to_vec(),
        150_010_000_000_000_000_000u128.to_be_bytes().to_vec(),
        3_000_000u128.to_be_bytes().to_vec(),
    ]
    .concat();
    v.transport_mut()
        .receipts
        .push_back(receipt(901, vec![log(FILL, data, 0)]));
    assert!(matches!(
        v.poll().as_slice(),
        [OrderEvent::Filled {
            quantity: 150.0,
            ..
        }]
    ));
}

#[test]
fn ioc_partial_fill_expires_unfilled_remainder() {
    let mut v = venue();
    let mut r = submit(Side::Buy);
    r.order_type = OrderType::Ioc;
    r.time_in_force = TimeInForce::Ioc;
    r.post_only = false;
    v.submit(r).unwrap();
    let data = [
        uint(1),
        uint(3_001_000),
        uint(150_000_000_000_000_000_000),
        uint(PRICE),
        uint(PRICE),
    ]
    .concat();
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![log(TRADE, data, 0)]));
    assert!(matches!(
        v.poll().as_slice(),
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled {
                quantity: 150.0,
                ..
            },
            OrderEvent::Expired { .. }
        ]
    ));
}

#[test]
fn a_full_ioc_fill_ends_the_order_whatever_its_float_size() {
    // raw / 1e18 comes back above 19,000 and below 12,500.
    for (quantity, raw, paid) in [
        (19_000.0, 19_000_000_000_000_000_000_000, 380_000_000),
        (12_500.0, 12_500_000_000_000_000_000_000, 250_000_000),
    ] {
        let mut v = venue();
        let mut r = submit(Side::Buy);
        r.order_type = OrderType::Ioc;
        r.time_in_force = TimeInForce::Ioc;
        r.post_only = false;
        r.quantity = quantity;
        v.submit(r).unwrap();
        let data = [
            uint(1),
            uint(paid),
            uint(raw),
            uint(PRICE),
            uint(PRICE),
        ]
        .concat();
        v.transport_mut()
            .receipts
            .push_back(receipt(1, vec![log(TRADE, data, 0)]));
        let events = v.poll();
        assert!(
            matches!(events.as_slice(),
                [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity: filled, .. }]
                    if *filled == quantity),
            "{quantity}: {events:?} {:?}",
            v.check_health()
        );
        assert!(v.check_health().is_ok());
    }
}

#[test]
fn a_trade_after_a_full_ioc_fill_stops_the_venue() {
    let mut v = venue();
    let mut r = submit(Side::Buy);
    r.order_type = OrderType::Ioc;
    r.time_in_force = TimeInForce::Ioc;
    r.post_only = false;
    r.quantity = 150.0;
    v.submit(r).unwrap();
    let trade = |paid: u128, raw: u128, index| {
        let data = [uint(1), uint(paid), uint(raw), uint(PRICE), uint(PRICE)].concat();
        log(TRADE, data, index)
    };
    // As a float, one raw unit less than 150 is already all of it.
    let raw = 150_000_000_000_000_000_000;
    v.transport_mut().receipts.push_back(receipt(
        1,
        vec![trade(3_000_000, raw - 1, 0), trade(1, 1, 1)],
    ));
    let events = v.poll();
    assert!(events.is_empty(), "{events:?}");
    assert!(v.check_health().is_err());
}

#[test]
fn malformed_receipt_and_poll_failure_stop_the_venue() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    let mut bad = order_log(2, PRICE, QUOTE, 0);
    bad.data = "0x00".into();
    v.transport_mut().receipts.push_back(receipt(1, vec![bad]));
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
    let mut v = venue();
    v.transport_mut().fail_poll = true;
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
}

/// A transport failure seen through try_poll leaves the venue healthy and the
/// next poll still delivers what the failed one would have.
#[test]
fn try_poll_reports_transport_failure_without_stopping() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    v.transport_mut().fail_poll = true;
    assert!(v.try_poll().is_err());
    assert!(v.check_health().is_ok());
    v.transport_mut().fail_poll = false;
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]));
    let events = v.try_poll().unwrap();
    assert!(matches!(events.as_slice(), [OrderEvent::Accepted { .. }]));
    assert!(v.check_health().is_ok());
}

#[test]
fn wrong_owner_cannot_accept_our_order() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    let mut foreign = order_log(2, PRICE, QUOTE, 0);
    foreign.topics[2] = format!("0x{}", hex::encode(uint(999)));
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![foreign]));
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
}

#[test]
fn unrelated_router_events_do_not_break_receipt_decoding() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    let mut sync = log("Sync(address,uint112,uint112)", vec![], 0);
    sync.topics.truncate(2);
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![sync, order_log(2, PRICE, QUOTE, 1)]));
    assert!(matches!(v.poll().as_slice(), [OrderEvent::Accepted { .. }]));
    assert!(v.check_health().is_ok());
}

/// The chain removed the parent before the replace landed, and the replace
/// placed the new order anyway: the parent was already reported expired.
#[test]
fn replace_after_the_parent_expired_reports_only_the_new_order() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    v.transport_mut().receipts.extend([
        receipt(900, vec![order_log(0, PRICE, QUOTE, 0)]),
        receipt(2, vec![order_log(2, CHILD_PRICE, CHILD_QUOTE, 0)]),
    ]);
    assert_eq!(
        ids(&v.poll()),
        [("expired", "test-order"), ("accepted", CHILD)]
    );
    assert!(v.check_health().is_ok());
}

#[test]
fn replacement_that_only_cancels_rejects_the_new_order() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(2, vec![order_log(0, PRICE, QUOTE, 0)]));
    assert_eq!(
        ids(&v.poll()),
        [("cancel_accepted", "test-order"), ("rejected", CHILD)]
    );
    assert!(v.check_health().is_ok());
}

#[test]
fn in_place_decrease_rests_the_new_order() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    let mut request = replace(0.02, 250.0);
    request.cancel.venue_order_id = None;
    v.replace(request).unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(2, vec![order_log(4, PRICE, 1_000_000, 0)]));
    assert_eq!(
        ids(&v.poll()),
        [("cancel_accepted", "test-order"), ("accepted", CHILD)]
    );
    v.cancel(cancel(CHILD)).unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(3, vec![order_log(0, PRICE, 5_000_000, 0)]));
    assert_eq!(ids(&v.poll()), [("cancel_accepted", CHILD)]);
}

#[test]
fn client_ids_wrap_only_after_terminal_confirmation() {
    let mut v = venue();
    for i in 1..=1023 {
        let mut request = submit(Side::Buy);
        request.internal_order_id = InternalOrderId::from(format!("rejected-{i}"));
        v.submit(request).unwrap();
        let mut reverted = receipt(i, vec![]);
        reverted.success = false;
        v.transport_mut().receipts.push_back(reverted);
        assert!(matches!(v.poll().as_slice(), [OrderEvent::Rejected { .. }]));
    }
    v.submit(submit(Side::Buy)).unwrap();
    let data = v.transport().sent.last().unwrap();
    assert_eq!(read_uint(&data[4 + 2 * 32..4 + 3 * 32]).unwrap(), 1 << 44);
    v.transport_mut()
        .receipts
        .push_back(receipt(1024, vec![order_log(2, PRICE, QUOTE, 0)]));
    let events = v.poll();
    assert!(
        matches!(events.as_slice(),[OrderEvent::Accepted { internal_order_id,.. }] if internal_order_id.as_str()=="test-order")
    );
}

/// A cancel sent before its order is accepted, as the order manager sends
/// one: the venue order ID is not known yet.
fn cancel_before_ack(internal_order_id: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        venue_order_id: None,
        ..cancel(internal_order_id)
    }
}

#[test]
fn cancel_before_the_ack_cancels_the_order_once_it_rests() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    v.cancel(cancel_before_ack("test-order")).unwrap();
    // The cloid is ours from the submit, so the cancel names it at once.
    let data = v.transport().sent.last().unwrap();
    assert_eq!(read_uint(&data[4 + 3 * 32..4 + 4 * 32]).unwrap(), 1);
    // A second cancel waits for the first.
    assert!(v.cancel(cancel_before_ack("test-order")).is_err());
    v.transport_mut().receipts.extend([
        receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]),
        receipt(2, vec![order_log(0, PRICE, QUOTE, 0)]),
    ]);
    assert_eq!(
        ids(&v.poll()),
        [
            ("accepted", "test-order"),
            ("cancel_accepted", "test-order")
        ]
    );
    assert!(v.check_health().is_ok());
}

#[test]
fn cancel_before_a_failed_submit_reports_only_the_reject() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    v.cancel(cancel_before_ack("test-order")).unwrap();
    let mut reverted = receipt(1, vec![]);
    reverted.success = false;
    // Crystal's cancelOrder succeeds without an event when nothing rests
    // under the cloid.
    v.transport_mut()
        .receipts
        .extend([reverted, receipt(2, vec![])]);
    assert_eq!(ids(&v.poll()), [("rejected", "test-order")]);
    assert!(v.check_health().is_ok());
}

#[test]
fn cancel_before_a_replace_confirms_cancels_the_new_order() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    v.cancel(cancel_before_ack(CHILD)).unwrap();
    v.transport_mut().receipts.extend([
        receipt(
            2,
            vec![
                order_log(0, PRICE, QUOTE, 0),
                order_log(2, CHILD_PRICE, CHILD_QUOTE, 1),
            ],
        ),
        receipt(3, vec![order_log(0, CHILD_PRICE, CHILD_QUOTE, 0)]),
    ]);
    assert_eq!(
        ids(&v.poll()),
        [
            ("cancel_accepted", "test-order"),
            ("accepted", CHILD),
            ("cancel_accepted", CHILD),
        ]
    );
    assert!(v.check_health().is_ok());
}

#[test]
fn cancel_before_a_reverted_replace_removes_the_parent_it_left() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    v.cancel(cancel_before_ack(CHILD)).unwrap();
    let mut reverted = receipt(2, vec![]);
    reverted.success = false;
    // The cancel names the shared cloid, so with the replace reverted it
    // removes the parent. No cancel of the parent was sent, so the parent is
    // reported expired.
    v.transport_mut()
        .receipts
        .extend([reverted, receipt(3, vec![order_log(0, PRICE, QUOTE, 0)])]);
    assert_eq!(
        ids(&v.poll()),
        [
            ("cancel_rejected", "test-order"),
            ("rejected", CHILD),
            ("expired", "test-order"),
        ]
    );
    assert!(v.check_health().is_ok());
}

#[test]
fn the_parent_of_a_pending_replace_cannot_be_canceled() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    assert!(v.cancel(cancel("test-order")).is_err());
}

#[test]
fn successful_cancel_or_replace_of_live_order_with_no_events_is_fatal() {
    let check = |action: &str, send: fn(&mut CrystalExecutionVenue<Mock>)| {
        let mut v = venue();
        accept(&mut v, Side::Buy);
        send(&mut v);
        v.transport_mut().receipts.push_back(receipt(2, vec![]));
        assert!(v.poll().is_empty(), "{action}");
        let err = v.check_health().unwrap_err();
        assert!(
            err.to_string().contains("no matching order change"),
            "{action}: {err}"
        );
    };
    check("cancel", |v| v.cancel(cancel("test-order")).unwrap());
    check("replace", |v| v.replace(replace(0.021, 300.0)).unwrap());
}

#[test]
fn placement_only_replace_while_parent_is_live_is_fatal() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    // Missing cancel log while parent is still locally live would mask a missed fill.
    v.transport_mut()
        .receipts
        .push_back(receipt(2, vec![order_log(2, CHILD_PRICE, CHILD_QUOTE, 0)]));
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
}

#[test]
fn cancel_before_ack_after_reverted_replace_with_no_events_is_fatal() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.replace(replace(0.021, 300.0)).unwrap();
    v.cancel(cancel_before_ack(CHILD)).unwrap();
    let mut reverted = receipt(2, vec![]);
    reverted.success = false;
    // Replace reverts so parent stays live on cloid 1; cancel then succeeds
    // with no events, proving local state missed parent's removal.
    v.transport_mut()
        .receipts
        .extend([reverted, receipt(3, vec![])]);
    let events = v.poll();
    assert_eq!(
        ids(&events),
        [("cancel_rejected", "test-order"), ("rejected", CHILD)]
    );
    let err = v.check_health().unwrap_err();
    assert!(err.to_string().contains("no matching order change"), "{err}");
}

#[test]
fn cancel_after_full_fill_with_no_events_accepts_and_stays_healthy() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    v.cancel(cancel("test-order")).unwrap();
    v.transport_mut()
        .receipts
        .extend([full_fill(), receipt(2, vec![])]);
    let events = v.poll();
    assert_eq!(
        ids(&events),
        [("filled", "test-order"), ("cancel_accepted", "test-order")]
    );
    assert!(v.check_health().is_ok());
}

#[test]
fn each_call_has_its_configured_gas_limit() {
    let gas = CrystalGas {
        place: 1,
        replace: 2,
        cancel: 3,
        ioc: 4,
    };
    let (side, price, cloid) = (Side::Buy, PRICE, 1);
    let calls = [
        CrystalCall::Limit {
            side,
            price,
            size: QUOTE,
            cloid,
        },
        CrystalCall::Replace {
            cloid,
            price,
            size: QUOTE,
        },
        CrystalCall::Cancel { cloid },
        CrystalCall::Ioc {
            side,
            price,
            base_size: BASE,
        },
    ];
    assert_eq!(calls.map(|call| call.gas_limit(&gas)), [1, 2, 3, 4]);
}
