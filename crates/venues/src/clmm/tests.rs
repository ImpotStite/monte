//! Unit tests for `ClmmExecutionVenue` against a fake `ChainTransport`:
//! IOC swaps, GTC post-only LP range orders, atomic replace, auto-burn on
//! full crossing, cancelAll, and revert handling.

use super::abi::{
    ClmmTarget, LIMIT_CANCELED_SIG, LIMIT_PLACED_SIG, LIMIT_REPLACED_SIG, SWAP_EXECUTED_SIG,
    V3_POOL_SWAP_SIG,
};
use super::venue::{ClmmExecutionVenue, ClmmGas, ClmmPoolParams};
use crate::evm::abi::{Word, event_topic_hex, int_word, uint_word};
use crate::evm::hex::{address_hex, hex_data};
use crate::evm::transport::{ChainLog, ChainReceipt, ChainTransport};
use crate::univ4::PoolKey;
use monte_actors::OrderIntent;
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, LiveOrder, OrderEvent,
    OrderManager, OrderRequest, OrderStatus, RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};

const POOL: [u8; 20] = [0x11; 20];
const EXECUTOR: [u8; 20] = [0x22; 20];
const POOL_MANAGER: [u8; 20] = [0x33; 20];

#[derive(Default)]
struct FakeTransport {
    sent: Vec<(String, Vec<u8>, u64)>,
    receipts: Vec<ChainReceipt>,
    next_tx: u64,
}

impl FakeTransport {
    fn push_receipt(&mut self, receipt: ChainReceipt) {
        self.receipts.push(receipt);
    }
}

impl ChainTransport for FakeTransport {
    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String, ExecutionError> {
        self.next_tx += 1;
        let hash = format!("0x{:064x}", self.next_tx);
        self.sent.push((hash.clone(), data, gas_limit));
        Ok(hash)
    }

    fn poll(&mut self) -> Result<Vec<ChainReceipt>, ExecutionError> {
        Ok(std::mem::take(&mut self.receipts))
    }
}

fn v3_params() -> ClmmPoolParams {
    ClmmPoolParams {
        instrument: InstrumentId::from("UNIV3.143.MONUSDC_3000"),
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        target: ClmmTarget::V3 { pool: POOL },
        executor: EXECUTOR,
        base_decimals: 18,
        quote_decimals: 6,
        fee_pips: 3000,
        protocol_fee: 0,
        tick_spacing: 60,
        range_tick_spacings: 1,
        inverted: false,
    }
}

fn v4_params() -> ClmmPoolParams {
    ClmmPoolParams {
        instrument: InstrumentId::from("UNIV4.143.MONUSDC_500"),
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        target: ClmmTarget::V4 {
            pool_manager: POOL_MANAGER,
            key: PoolKey {
                currency0: [0; 20],
                currency1: [0x44; 20],
                fee: 500,
                tick_spacing: 10,
                hooks: [0; 20],
            },
        },
        executor: EXECUTOR,
        base_decimals: 18,
        quote_decimals: 6,
        fee_pips: 500,
        protocol_fee: 0,
        tick_spacing: 10,
        range_tick_spacings: 2,
        inverted: false,
    }
}

fn inverted_v4_params() -> ClmmPoolParams {
    // Inverted cbBTC/USDC: currency0 = USDC (6 dec), currency1 = cbBTC (8 dec)
    ClmmPoolParams {
        instrument: InstrumentId::from("UNIV4.143.CBBTCUSDC_500"),
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        target: ClmmTarget::V4 {
            pool_manager: POOL_MANAGER,
            key: PoolKey {
                currency0: [0x75; 20],
                currency1: [0xd1; 20],
                fee: 500,
                tick_spacing: 10,
                hooks: [0; 20],
            },
        },
        executor: EXECUTOR,
        base_decimals: 6,
        quote_decimals: 8,
        fee_pips: 500,
        protocol_fee: 0,
        tick_spacing: 10,
        range_tick_spacings: 1,
        inverted: true,
    }
}

fn words_hex(words: &[Word]) -> String {
    let mut bytes = Vec::with_capacity(words.len() * 32);
    for w in words {
        bytes.extend_from_slice(w);
    }
    hex_data(bytes)
}

fn topic_u64(v: u64) -> String {
    hex_data(uint_word(u128::from(v)))
}

fn submit_req(
    instrument: &InstrumentId,
    id: &str,
    side: Side,
    tif: TimeInForce,
    price: f64,
    quantity: f64,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("actor"),
        instrument: instrument.clone(),
        side,
        order_type: OrderType::Limit,
        time_in_force: tif,
        price,
        quantity,
        post_only,
        reference_price: None,
    }
}

#[test]
fn ioc_swap_fills_and_reports_pre_fee_price_and_positive_fee() {
    let mut params = v4_params();
    // The protocol fee was switched off after startup.
    params.protocol_fee = 125 << 12;
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "ioc-1",
            Side::Buy,
            TimeInForce::Ioc,
            0.026,
            100.0,
            false,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();

    // SwapExecuted: bought 100 MON (100e18), paid 2.5 USDC (2_500_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash.clone(),
        timestamp: 2_000,
        success: true,
        out_of_gas: false,
        logs: vec![
            ChainLog {
                address: address_hex(&POOL_MANAGER),
                topics: vec![
                    event_topic_hex(super::abi::V4_POOL_SWAP_SIG),
                    pool_hash_hex.clone(),
                ],
                data: words_hex(&[
                    int_word(100_000_000_000_000_000_000),
                    int_word(-2_500_000),
                    uint_word(0),
                    uint_word(1),
                    int_word(-323_200),
                    uint_word(500),
                ]),
                log_index: "0x0".to_owned(),
                removed: false,
            },
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(SWAP_EXECUTED_SIG),
                    pool_hash_hex,
                    topic_u64(1),
                ],
                data: words_hex(&[
                    int_word(100_000_000_000_000_000_000),
                    int_word(-2_500_000),
                    uint_word(0),
                    int_word(-323_200),
                ]),
                log_index: "0x0".to_owned(),
                removed: false,
            },
        ],
    });

    let events = venue.poll();
    assert_eq!(events.len(), 2);
    assert!(matches!(&events[0], OrderEvent::Accepted { .. }));
    match &events[1] {
        OrderEvent::Filled {
            liquidity,
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert_eq!(*side, Side::Buy);
            assert!((*quantity - 100.0).abs() < 1e-9);
            assert!(*left_book);
            // Gross price = 0.025; 5 bps fee => fee_quote ~ 0.00125 USDC
            assert!((*fee_quote - 0.00125).abs() < 1e-6, "fee={fee_quote}");
            assert!((*price * *quantity + *fee_quote - 2.5).abs() < 1e-6);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn ioc_swap_whose_limit_had_passed_expires() {
    for params in [v3_params(), v4_params()] {
        let pool_hash_hex = params.target.pool_key_hash_hex();
        let instrument = params.instrument.clone();
        let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
        venue
            .submit(submit_req(
                &instrument,
                "passed",
                Side::Sell,
                TimeInForce::Ioc,
                0.026,
                100.0,
                false,
            ))
            .unwrap();
        let transaction_hash = venue.transport().sent[0].0.clone();
        venue.transport_mut().push_receipt(ChainReceipt {
            transaction_hash,
            timestamp: 2_000,
            success: true,
            out_of_gas: false,
            logs: vec![ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(SWAP_EXECUTED_SIG),
                    pool_hash_hex,
                    topic_u64(1),
                ],
                data: words_hex(&[int_word(0), int_word(0), uint_word(1), int_word(-323_200)]),
                log_index: "0x0".to_owned(),
                removed: false,
            }],
        });

        let events = venue.poll();
        assert!(
            matches!(
                events.as_slice(),
                [OrderEvent::Accepted { .. }, OrderEvent::Expired { .. }]
            ),
            "{instrument}: {events:?}"
        );
    }
}

/// Send an IOC for `quantity`, settle it with `amounts`, and return the adapter's
/// events with the order as `OrderManager` leaves it.
fn settle_ioc(
    params: ClmmPoolParams,
    side: Side,
    limit_price: f64,
    quantity: f64,
    amounts: [i128; 2],
) -> (Vec<OrderEvent>, LiveOrder) {
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let actor_id = ActorId::from("Aggressor:a1");
    let mut manager = OrderManager::new("Strategy:test");
    let request = manager
        .apply_intents(
            [OrderIntent::SubmitIoc {
                actor_id: actor_id.clone(),
                instrument: instrument.clone(),
                side,
                limit_price,
                quantity,
            }],
            1_000,
        )
        .unwrap()
        .remove(0);
    let OrderRequest::Submit(request) = request else {
        panic!("expected a submit, got {request:?}");
    };
    let id = request.internal_order_id.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
    venue.submit(request).unwrap();
    let transaction_hash = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash,
        timestamp: 2_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(amounts[0]),
                int_word(amounts[1]),
                uint_word(1),
                int_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    for event in &events {
        manager.apply_order_event(event.clone()).unwrap();
    }
    let in_flight = manager.in_flight_ioc_for(&actor_id, &instrument);
    assert_eq!((in_flight.buy, in_flight.sell), (0.0, 0.0));
    let order = manager.live_order(&id).unwrap().clone();
    (events, order)
}

#[test]
fn ioc_swap_that_partly_fills_expires_its_remainder() {
    const MON: i128 = 1_000_000_000_000_000_000;
    // 40 of 100 on straight v3 and v4 pools, then on an inverted one whose
    // base is token1.
    for (params, side, limit_price, amounts) in [
        (v3_params(), Side::Sell, 0.024, [-40 * MON, 1_000_000]),
        (v4_params(), Side::Buy, 0.026, [40 * MON, -1_000_000]),
        (
            inverted_v4_params(),
            Side::Buy,
            101_000.0,
            [-4_000_000_000_000, 4_000_000_000],
        ),
    ] {
        let instrument = params.instrument.clone();
        let (events, order) = settle_ioc(params, side, limit_price, 100.0, amounts);
        assert!(
            matches!(
                events.as_slice(),
                [
                    OrderEvent::Accepted { .. },
                    OrderEvent::Filled { quantity, left_book: false, .. },
                    OrderEvent::Expired { .. },
                ] if (*quantity - 40.0).abs() < 1e-9
            ),
            "{instrument}: {events:?}"
        );
        assert_eq!(order.status, OrderStatus::Expired, "{instrument}");
        assert!((order.filled_quantity - 40.0).abs() < 1e-9, "{instrument}");
    }
}

#[test]
fn ioc_swap_short_only_by_rounding_is_filled() {
    const ORDER: i128 = 100_000_000_000_000_000_000;
    // Exact, short by one raw unit, and short by exactly the tolerance.
    for short in [0, 1, ORDER / 1_000_000_000] {
        let (events, order) = settle_ioc(
            v4_params(),
            Side::Buy,
            0.026,
            100.0,
            [ORDER - short, -2_500_000],
        );
        assert!(
            matches!(
                events.as_slice(),
                [
                    OrderEvent::Accepted { .. },
                    OrderEvent::Filled {
                        left_book: true,
                        ..
                    },
                ]
            ),
            "short by {short}: {events:?}"
        );
        assert_eq!(order.status, OrderStatus::Filled, "short by {short}");
    }
    // One raw unit past the tolerance is a partial fill.
    let short = ORDER / 1_000_000_000 + 1;
    let (_, order) = settle_ioc(
        v4_params(),
        Side::Buy,
        0.026,
        100.0,
        [ORDER - short, -2_500_000],
    );
    assert_eq!(order.status, OrderStatus::Expired);
}

/// For a tiny order, `OrderManager`'s absolute fill slack is wider than one
/// part in a billion, and it refuses to expire an order it counts as filled.
#[test]
fn tiny_ioc_swap_within_the_managers_fill_slack_is_filled() {
    // 1e-8 base is 1e10 raw units, and the slack is about 222 of them.
    const ORDER: i128 = 10_000_000_000;
    for (short, status) in [(100, OrderStatus::Filled), (1_000, OrderStatus::Expired)] {
        let (_, order) = settle_ioc(v4_params(), Side::Sell, 0.024, 1e-8, [short - ORDER, 1]);
        assert_eq!(order.status, status, "short by {short}");
    }
}

fn v4_swap(venue: &mut ClmmExecutionVenue<FakeTransport>, tx: &str, timestamp: u64, tick: i32) {
    let pool = venue.params().target.pool_key_hash_hex();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx.to_owned(),
        timestamp,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&POOL_MANAGER),
            topics: vec![event_topic_hex(super::abi::V4_POOL_SWAP_SIG), pool],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(tick)),
                uint_word(500),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
}

fn limit_receipt(
    venue: &mut ClmmExecutionVenue<FakeTransport>,
    transaction_hash: String,
    timestamp: u64,
    cloid: u64,
    signature: &str,
    words: &[Word],
) {
    let pool = venue.params().target.pool_key_hash_hex();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash,
        timestamp,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![event_topic_hex(signature), pool, topic_u64(cloid)],
            data: words_hex(words),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
}

fn limit_placed(
    venue: &mut ClmmExecutionVenue<FakeTransport>,
    tx: String,
    timestamp: u64,
    cloid: u64,
    ticks: (i32, i32),
    liquidity: u128,
    deposits: [u128; 2],
) {
    limit_receipt(
        venue,
        tx,
        timestamp,
        cloid,
        LIMIT_PLACED_SIG,
        &[
            int_word(i128::from(ticks.0)),
            int_word(i128::from(ticks.1)),
            uint_word(liquidity),
            uint_word(deposits[0]),
            uint_word(deposits[1]),
        ],
    );
}

fn limit_canceled(
    venue: &mut ClmmExecutionVenue<FakeTransport>,
    tx: String,
    timestamp: u64,
    cloid: u64,
    amounts_and_fees: [u128; 4],
) {
    limit_receipt(
        venue,
        tx,
        timestamp,
        cloid,
        LIMIT_CANCELED_SIG,
        &amounts_and_fees.map(uint_word),
    );
}

fn resting_v3_buy(id: &str) -> ClmmExecutionVenue<FakeTransport> {
    let params = v3_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Place a post-only GTC buy limit at 0.025 USDC/MON for 100 MON
    venue
        .submit(submit_req(
            &instrument,
            id,
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            100.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();

    // Confirm LimitPlaced: deposited 2.5 USDC (2_500_000)
    limit_placed(
        &mut venue,
        place_tx,
        2_000,
        1,
        (-323_280, -323_220),
        1_000_000,
        [0, 2_500_000],
    );
    let placed_events = venue.poll();
    assert_eq!(placed_events.len(), 1);
    assert!(matches!(&placed_events[0], OrderEvent::Accepted { .. }));
    venue
}

#[test]
fn limit_order_auto_burns_when_pool_swap_crosses_far_edge_and_credits_rebate() {
    let mut venue = resting_v3_buy("lim-1");

    // Another trader's Swap pushes the pool tick strictly below tick_lower (-330_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xother".to_owned(),
        timestamp: 3_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(1),
                int_word(-1),
                uint_word(1),
                uint_word(1),
                int_word(-330_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    // Auto-burn tx should have been dispatched automatically!
    assert_eq!(venue.transport().sent.len(), 2);
    let burn_tx = venue.transport().sent[1].0.clone();

    // Confirm LimitCanceled from auto-burn: received 100 MON + 0.0075 USDC LP fee
    limit_canceled(
        &mut venue,
        burn_tx,
        4_000,
        1,
        [100_000_000_000_000_000_000, 0, 0, 7_500],
    );
    let fill_events = venue.poll();
    assert_eq!(fill_events.len(), 1);
    match &fill_events[0] {
        OrderEvent::Filled {
            liquidity,
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert_eq!(*side, Side::Buy);
            assert!((*quantity - 100.0).abs() < 1e-9);
            assert!((*price - 0.025).abs() < 1e-9);
            assert!((*fee_quote - (-0.0075)).abs() < 1e-9, "fee={fee_quote}");
            assert!(*left_book);
        }
        other => panic!("expected passive Filled, got {other:?}"),
    }
    assert!(venue.has_left_book(&InternalOrderId::from("lim-1")));
}

fn pending_replace() -> ClmmExecutionVenue<FakeTransport> {
    let params = v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-1",
            Side::Sell,
            TimeInForce::Gtc,
            0.030,
            50.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    limit_placed(
        &mut venue,
        place_tx,
        2_000,
        1,
        (-320_000, -319_980),
        500_000,
        [50_000_000_000_000_000_000, 0],
    );
    let _ = venue.poll();

    venue
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 3_000,
                internal_order_id: InternalOrderId::from("lim-1"),
                venue_order_id: None,
                actor_id: ActorId::from("actor"),
                instrument: instrument.clone(),
                side: Side::Sell,
            },
            submit: submit_req(
                &instrument,
                "lim-2",
                Side::Sell,
                TimeInForce::Gtc,
                0.031,
                50.0,
                true,
            ),
        })
        .unwrap();
    venue
}

fn cancel_after_reverted_replace(base_remaining: u128, quote_received: u128) -> Vec<OrderEvent> {
    let mut venue = pending_replace();
    let params = v4_params();
    venue
        .cancel_all(vec![CancelOrderRequest {
            timestamp: 3_100,
            internal_order_id: InternalOrderId::from("lim-2"),
            venue_order_id: None,
            actor_id: ActorId::from("actor"),
            instrument: params.instrument,
            side: Side::Sell,
        }])
        .unwrap();
    let replace_tx = venue.transport().sent[1].0.clone();
    let cancel_tx = venue.transport().sent[2].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: replace_tx,
        timestamp: 4_000,
        success: false,
        out_of_gas: false,
        logs: vec![],
    });
    limit_canceled(
        &mut venue,
        cancel_tx,
        4_001,
        1,
        [base_remaining, quote_received, 0, 0],
    );
    venue.try_poll().unwrap()
}

#[test]
fn cancel_all_after_reverted_replace_expires_the_restored_parent() {
    let events = cancel_after_reverted_replace(50_000_000_000_000_000_000, 0);
    assert!(matches!(events.as_slice(), [
        OrderEvent::CancelRejected { reason: RejectReason::BatchRolledBack, .. },
        OrderEvent::Rejected { .. },
        OrderEvent::Expired { internal_order_id, .. }
    ] if internal_order_id.as_str() == "lim-1"));
}

#[test]
fn cancel_all_after_reverted_replace_expires_partially_filled_restored_parent() {
    // The restored parent filled 10 of 50 base for 0.30 USDC.
    let events = cancel_after_reverted_replace(40_000_000_000_000_000_000, 300_000);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::CancelRejected { reason: RejectReason::BatchRolledBack, .. },
                OrderEvent::Rejected { .. },
                OrderEvent::Filled {
                    internal_order_id: fill_id,
                    quantity,
                    left_book: false,
                    ..
                },
                OrderEvent::Expired { internal_order_id: exp_id, .. }
            ] if fill_id.as_str() == "lim-1"
                && exp_id.as_str() == "lim-1"
                && (*quantity - 10.0).abs() < 1e-9
        ),
        "unexpected events: {events:?}"
    );
}

#[test]
fn atomic_replace_accepts_the_child() {
    let mut venue = pending_replace();
    let pool_hash_hex = v4_params().target.pool_key_hash_hex();
    let rep_tx = venue.transport().sent[1].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_tx,
        timestamp: 4_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_REPLACED_SIG),
                pool_hash_hex,
                topic_u64(1),
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(-319_600),
                int_word(-319_580),
                uint_word(500_000),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
                uint_word(0),
                uint_word(0),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[0],
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "lim-1"
    ));
    assert!(matches!(
        &events[1],
        OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "lim-2"
    ));
}

#[test]
fn non_post_only_gtc_limit_is_rejected_locally() {
    let params = v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
    let err = venue
        .submit(submit_req(
            &instrument,
            "bad-1",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            false,
        ))
        .unwrap_err();
    assert!(matches!(err.reject_reason(), RejectReason::InvalidOrder(_)));
}

#[test]
fn limit_rejected_post_only_would_cross_maps_to_expected_reject() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-cross",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash,
        timestamp: 2_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(super::abi::LIMIT_REJECTED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[uint_word(u128::from(
                super::abi::REJECT_POST_ONLY_WOULD_CROSS,
            ))]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });

    let events = venue.poll();
    assert_eq!(events.len(), 1);
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
}

#[test]
fn burn_settlement_clamps_rounding_overfill_to_order_quantity() {
    let mut venue = resting_v3_buy("lim-over");
    let instrument = venue.params().instrument.clone();
    venue
        .cancel(CancelOrderRequest {
            timestamp: 3_000,
            internal_order_id: InternalOrderId::from("lim-over"),
            venue_order_id: None,
            actor_id: ActorId::from("actor"),
            instrument,
            side: Side::Buy,
        })
        .unwrap();
    let cancel_tx = venue.transport().sent[1].0.clone();
    // Simulate Uniswap mint ceil-rounding yielding 100.0001 MON > 100.0 order_qty
    limit_canceled(
        &mut venue,
        cancel_tx,
        4_000,
        1,
        [100_000_100_000_000_000_000, 0, 0, 0],
    );
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            quantity,
            left_book,
            ..
        } => {
            assert!(
                *quantity <= 100.0,
                "quantity must not exceed order_qty: {quantity}"
            );
            assert!(*left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn missing_expected_log_on_confirmed_receipt_latches_unhealthy() {
    let params = v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-missing",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash,
        timestamp: 2_000,
        success: true,
        out_of_gas: false,
        logs: vec![],
    });

    assert!(venue.try_poll().is_err());
    assert!(venue.check_health().is_err());
}

#[test]
fn inverted_v4_ioc_buy_and_sell_swaps_encode_and_reconcile_in_named_base() {
    let params = inverted_v4_params();
    let instrument = params.instrument.clone();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Buy 0.5 cbBTC at max 100,000 USDC/cbBTC -> zero_for_one = true (pay USDC, receive cbBTC),
    // v4 exactOutput => amount_specified = +50_000_000 (0.5 * 1e8).
    venue
        .submit(submit_req(
            &instrument,
            "inv-buy",
            Side::Buy,
            TimeInForce::Ioc,
            100_000.0,
            0.5,
            false,
        ))
        .unwrap();
    let (buy_tx, buy_data, _) = venue.transport().sent[0].clone();
    // v4Swap((5 words), zeroForOne [word 5], amountSpecified [word 6], sqrtLimit [word 7], cloid [word 8])
    let buy_args = &buy_data[4..];
    assert_eq!(&buy_args[5 * 32..6 * 32], uint_word(1)); // zero_for_one = true
    assert_eq!(&buy_args[6 * 32..7 * 32], int_word(50_000_000)); // +0.5 cbBTC exactOutput
    let expected_buy_sqrt =
        super::math::price_to_sqrt_price_x96_word(100_000.0, 6, 8, true).unwrap();
    assert_eq!(&buy_args[7 * 32..8 * 32], expected_buy_sqrt);

    // Executor paid 50,025 USDC (-50_025_000_000) and received 0.5 cbBTC (+50_000_000).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: buy_tx,
        timestamp: 2_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-50_025_000_000),
                int_word(50_000_000),
                uint_word(1),
                int_word(-69_080),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2);
    match &events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert!((*quantity - 0.5).abs() < 1e-12, "{quantity}");
            // gross = 50_025 / 0.5 = 100_050; pre_fee = 100_050 * (1 - 0.0005) = 99_999.975
            assert!((*price - 99_999.975).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 25.0125).abs() < 1e-4, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // Sell 0.25 cbBTC at min 99,000 USDC/cbBTC -> zero_for_one = false (pay cbBTC, receive USDC),
    // v4 exactInput => amount_specified = -25_000_000 (-0.25 * 1e8).
    venue
        .submit(submit_req(
            &instrument,
            "inv-sell",
            Side::Sell,
            TimeInForce::Ioc,
            99_000.0,
            0.25,
            false,
        ))
        .unwrap();
    let (sell_tx, sell_data, _) = venue.transport().sent[1].clone();
    let sell_args = &sell_data[4..];
    assert_eq!(&sell_args[5 * 32..6 * 32], uint_word(0)); // zero_for_one = false
    assert_eq!(&sell_args[6 * 32..7 * 32], int_word(-25_000_000)); // -0.25 cbBTC exactInput
    let expected_sell_sqrt =
        super::math::price_to_sqrt_price_x96_word(99_000.0, 6, 8, true).unwrap();
    assert_eq!(&sell_args[7 * 32..8 * 32], expected_sell_sqrt);

    // Executor received 24,987.5 USDC (+24_987_500_000) and paid 0.25 cbBTC (-25_000_000).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: sell_tx,
        timestamp: 3_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex,
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(24_987_500_000),
                int_word(-25_000_000),
                uint_word(1),
                int_word(-69_075),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2);
    match &events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!((*quantity - 0.25).abs() < 1e-12, "{quantity}");
            // gross = 24_987.5 / 0.25 = 99_950; pre_fee = 99_950 / 0.9995 = 100_000
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 12.5).abs() < 1e-4, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn v4_protocol_fee_changes_fill_accounting_but_never_the_limit() {
    // Pips: 125 paying currency0, 250 paying currency1. A sell pays the named
    // base, which is currency0 unless the pool is inverted. Each buy below pays
    // 2.5 of the quote for 100 of the base.
    for (mut params, sell_pips, buy_pips, buy_amounts) in [
        (
            v4_params(),
            625.0,
            750.0,
            [100_000_000_000_000_000_000, -2_500_000],
        ),
        (
            inverted_v4_params(),
            750.0,
            625.0,
            [-2_500_000, 10_000_000_000],
        ),
    ] {
        params.protocol_fee = 125 | (250 << 12);
        let buy_fee = (2.5_f64 * buy_pips).ceil() / 1_000_000.0;
        let (decimals0, decimals1) = (params.base_decimals, params.quote_decimals);
        let inverted = params.inverted;
        let instrument = params.instrument.clone();
        let pool_hash_hex = params.target.pool_key_hash_hex();
        let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
        assert_eq!(
            f64::from(venue.params.taker_fee_pips(Side::Sell)),
            sell_pips
        );
        for (id, side) in [("sell", Side::Sell), ("buy", Side::Buy)] {
            venue
                .submit(submit_req(
                    &instrument,
                    id,
                    side,
                    TimeInForce::Ioc,
                    0.026,
                    100.0,
                    false,
                ))
                .unwrap();
            let args = &venue.transport().sent.last().unwrap().1[4..];
            let limit =
                super::math::price_to_sqrt_price_x96_word(0.026, decimals0, decimals1, inverted)
                    .unwrap();
            assert_eq!(&args[7 * 32..8 * 32], limit, "{instrument} {id}");
        }

        let buy_tx = venue.transport().sent[1].0.clone();
        venue.transport_mut().push_receipt(ChainReceipt {
            transaction_hash: buy_tx,
            timestamp: 2_000,
            success: true,
            out_of_gas: false,
            logs: vec![ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(SWAP_EXECUTED_SIG),
                    pool_hash_hex,
                    topic_u64(2),
                ],
                data: words_hex(&[
                    int_word(buy_amounts[0]),
                    int_word(buy_amounts[1]),
                    uint_word(1),
                    int_word(0),
                ]),
                log_index: "0x0".to_owned(),
                removed: false,
            }],
        });
        let events = venue.poll();
        let Some(OrderEvent::Filled {
            price, fee_quote, ..
        }) = events.last()
        else {
            panic!("expected a fill, got {events:?}");
        };
        assert!(
            (*fee_quote - buy_fee).abs() < 1e-9,
            "{instrument} {fee_quote}"
        );
        assert!(
            (*price - (2.5 - buy_fee) / 100.0).abs() < 1e-9,
            "{instrument} {price}"
        );
    }
}

#[test]
fn inverted_v4_limit_orders_auto_burn_and_settle_in_named_base() {
    let params = inverted_v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // 1) Inverted Buy limit (1.0 cbBTC at 100,000 USDC/cbBTC):
    // Rests ABOVE currentTick -> deposits 100% currency0 (USDC), executor isBuy = false.
    let (exp_buy_l, exp_buy_u) =
        super::math::snap_limit_range(Side::Buy, 100_000.0, 10, 1, 6, 8, true).unwrap();
    let exp_buy_liq =
        super::math::liquidity_for_base_quantity(1.0, exp_buy_l, exp_buy_u, 8, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-lim-buy",
            Side::Buy,
            TimeInForce::Gtc,
            100_000.0,
            1.0,
            true,
        ))
        .unwrap();
    let (place_tx, place_data, _) = venue.transport().sent[0].clone();
    // v4PlaceLimit((5 words), tickLower [5], tickUpper [6], liquidity [7], isBuy [8], cloid [9])
    let place_args = &place_data[4..];
    assert_eq!(&place_args[5 * 32..6 * 32], int_word(i128::from(exp_buy_l)));
    assert_eq!(&place_args[6 * 32..7 * 32], int_word(i128::from(exp_buy_u)));
    assert_eq!(&place_args[7 * 32..8 * 32], uint_word(exp_buy_liq));
    assert_eq!(&place_args[8 * 32..9 * 32], uint_word(0)); // rests above tick -> isBuy = false

    // Confirm LimitPlaced depositing 100,000 USDC (100_000_000_000) and 0 cbBTC.
    limit_placed(
        &mut venue,
        place_tx,
        2_000,
        1,
        (exp_buy_l, exp_buy_u),
        exp_buy_liq,
        [100_000_000_000, 0],
    );
    let _ = venue.poll();

    // Pool Swap at exp_buy_u - 1 does NOT cross inverted Buy; exp_buy_u (>= tick_upper) DOES.
    v4_swap(&mut venue, "0xother0", 2_500, exp_buy_u - 1);
    let _ = venue.poll();
    assert_eq!(
        venue.transport().sent.len(),
        1,
        "should not auto-burn before tick_upper"
    );

    v4_swap(&mut venue, "0xother1", 3_000, exp_buy_u);
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 2, "expected auto-burn tx");
    let burn_tx = venue.transport().sent[1].0.clone();

    // Burn returns 0 USDC, 1.0 cbBTC (100_000_000), plus 50 USDC (50_000_000) fee0 rebate.
    limit_canceled(
        &mut venue,
        burn_tx,
        4_000,
        1,
        [0, 100_000_000, 50_000_000, 0],
    );
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!(*left_book);
            assert!((*quantity - 1.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-50.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 2) Inverted Sell limit (0.5 cbBTC at 100,000 USDC/cbBTC):
    // Rests BELOW currentTick -> deposits 100% currency1 (cbBTC), executor isBuy = true.
    let (exp_sell_l, exp_sell_u) =
        super::math::snap_limit_range(Side::Sell, 100_000.0, 10, 1, 6, 8, true).unwrap();
    let exp_sell_liq =
        super::math::liquidity_for_base_quantity(0.5, exp_sell_l, exp_sell_u, 8, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-lim-sell",
            Side::Sell,
            TimeInForce::Gtc,
            100_000.0,
            0.5,
            true,
        ))
        .unwrap();
    let (sell_place_tx, sell_place_data, _) = venue.transport().sent[2].clone();
    let sell_place_args = &sell_place_data[4..];
    assert_eq!(
        &sell_place_args[5 * 32..6 * 32],
        int_word(i128::from(exp_sell_l))
    );
    assert_eq!(
        &sell_place_args[6 * 32..7 * 32],
        int_word(i128::from(exp_sell_u))
    );
    assert_eq!(&sell_place_args[7 * 32..8 * 32], uint_word(exp_sell_liq));
    assert_eq!(&sell_place_args[8 * 32..9 * 32], uint_word(1)); // rests below tick -> isBuy = true

    limit_placed(
        &mut venue,
        sell_place_tx,
        5_000,
        2,
        (exp_sell_l, exp_sell_u),
        exp_sell_liq,
        [0, 50_000_000],
    );
    let _ = venue.poll();

    // Cancel after partial fill: returns 25,000 USDC (25_000_000_000) and 0.25 cbBTC (25_000_000),
    // plus 0.00025 cbBTC (25_000) fee1 rebate (= $25 at $100,000/cbBTC).
    venue
        .cancel(CancelOrderRequest {
            timestamp: 6_000,
            internal_order_id: InternalOrderId::from("inv-lim-sell"),
            venue_order_id: None,
            actor_id: ActorId::from("actor"),
            instrument,
            side: Side::Sell,
        })
        .unwrap();
    let sell_cancel_tx = venue.transport().sent[3].0.clone();
    limit_canceled(
        &mut venue,
        sell_cancel_tx,
        7_000,
        2,
        [25_000_000_000, 25_000_000, 0, 25_000],
    );
    let events = venue.poll();
    assert_eq!(events.len(), 2); // partial Filled + CancelAccepted
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!(!*left_book);
            assert!((*quantity - 0.25).abs() < 1e-12, "{quantity}");
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-25.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }
    assert!(matches!(events[1], OrderEvent::CancelAccepted { .. }));
}

#[test]
fn inverted_v4_replace_and_sell_auto_burn_respect_boundaries() {
    let params = inverted_v4_params();
    let instrument = params.instrument.clone();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Place initial inverted Sell limit (0.5 cbBTC at 100,000).
    let (init_l, init_u) =
        super::math::snap_limit_range(Side::Sell, 100_000.0, 10, 1, 6, 8, true).unwrap();
    let init_liq = super::math::liquidity_for_base_quantity(0.5, init_l, init_u, 8, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-parent",
            Side::Sell,
            TimeInForce::Gtc,
            100_000.0,
            0.5,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    limit_placed(
        &mut venue,
        place_tx,
        1_000,
        1,
        (init_l, init_u),
        init_liq,
        [0, 50_000_000],
    );
    let _ = venue.poll();

    // Atomic replace to 0.4 cbBTC at 101,000 USDC/cbBTC.
    let (rep_l, rep_u) =
        super::math::snap_limit_range(Side::Sell, 101_000.0, 10, 1, 6, 8, true).unwrap();
    let rep_liq = super::math::liquidity_for_base_quantity(0.4, rep_l, rep_u, 8, true).unwrap();
    venue
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 2_000,
                internal_order_id: InternalOrderId::from("inv-parent"),
                venue_order_id: Some("1".into()),
                actor_id: ActorId::from("actor"),
                instrument: instrument.clone(),
                side: Side::Sell,
            },
            submit: submit_req(
                &instrument,
                "inv-child",
                Side::Sell,
                TimeInForce::Gtc,
                101_000.0,
                0.4,
                true,
            ),
        })
        .unwrap();
    let (rep_tx, rep_data, _) = venue.transport().sent[1].clone();
    // v4ReplaceLimit((5 words), oldCloid[5], newCloid[6], newTickLower[7], newTickUpper[8], newLiq[9], isBuy[10])
    let rep_args = &rep_data[4..];
    assert_eq!(&rep_args[5 * 32..6 * 32], uint_word(1));
    assert_eq!(&rep_args[6 * 32..7 * 32], uint_word(2));
    assert_eq!(&rep_args[7 * 32..8 * 32], int_word(i128::from(rep_l)));
    assert_eq!(&rep_args[8 * 32..9 * 32], int_word(i128::from(rep_u)));
    assert_eq!(&rep_args[9 * 32..10 * 32], uint_word(rep_liq));
    assert_eq!(&rep_args[10 * 32..11 * 32], uint_word(1)); // inverted Sell rests below tick

    // Confirm LimitReplaced: parent partially filled 0.1 cbBTC for 10,000 USDC + 10 USDC fee0 rebate;
    // child deposited 0.4 cbBTC (40_000_000).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_tx,
        timestamp: 3_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_REPLACED_SIG),
                pool_hash_hex,
                topic_u64(1),
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(i128::from(rep_l)),
                int_word(i128::from(rep_u)),
                uint_word(rep_liq),
                uint_word(10_000_000_000), // oldAmount0 = 10,000 USDC
                uint_word(40_000_000),     // oldAmount1 = 0.4 cbBTC returned -> 0.1 filled
                uint_word(10_000_000),     // oldFee0 = 10 USDC
                uint_word(0),              // oldFee1
                uint_word(0),              // newAmount0
                uint_word(40_000_000),     // newAmount1 = 0.4 cbBTC deposited
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 3); // parent partial Filled, parent CancelAccepted, child Accepted
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!((*quantity - 0.1).abs() < 1e-12, "{quantity}");
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-10.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected parent Filled, got {other:?}"),
    }
    assert!(matches!(events[1], OrderEvent::CancelAccepted { .. }));
    assert!(matches!(events[2], OrderEvent::Accepted { .. }));

    // Inverted Sell auto-burn boundary: tick == rep_l must NOT trigger auto-burn;
    // tick == rep_l - 1 MUST trigger auto-burn.
    v4_swap(&mut venue, "0xswap-at-lower", 4_000, rep_l);
    let _ = venue.poll();
    assert_eq!(
        venue.transport().sent.len(),
        2,
        "must not auto-burn at tick == tick_lower"
    );

    v4_swap(&mut venue, "0xswap-below-lower", 5_000, rep_l - 1);
    let _ = venue.poll();
    assert_eq!(
        venue.transport().sent.len(),
        3,
        "expected inverted Sell auto-burn tx"
    );
    let burn_tx = venue.transport().sent[2].0.clone();

    // Full fill on child: returns 40,400 USDC (40_400_000_000), 0 cbBTC, + 20 USDC fee0.
    limit_canceled(
        &mut venue,
        burn_tx,
        6_000,
        2,
        [40_400_000_000, 0, 20_000_000, 0],
    );
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!(*left_book);
            assert!((*quantity - 0.4).abs() < 1e-12, "{quantity}");
            assert!((*price - 101_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-20.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected child Filled, got {other:?}"),
    }
}

#[test]
fn inverted_v3_ioc_swaps_and_limit_auto_burn_settle_in_named_base() {
    let params = ClmmPoolParams {
        instrument: InstrumentId::from("UNIV3.99901.HYPEUSDC_500"),
        chain_id: crate::clmm::ELYSIUM_CHAIN_ID,
        target: ClmmTarget::V3 { pool: POOL },
        executor: EXECUTOR,
        base_decimals: 6,
        quote_decimals: 18,
        fee_pips: 500,
        protocol_fee: 0,
        tick_spacing: 10,
        range_tick_spacings: 1,
        inverted: true,
    };
    let instrument = params.instrument.clone();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // 1) Inverted V3 IOC Buy 2.0 HYPE at max 25 USDC/HYPE:
    // zero_for_one = true (pay USDC, receive HYPE); v3 exactOutput => amountSpecified < 0.
    venue
        .submit(submit_req(
            &instrument,
            "inv-v3-buy",
            Side::Buy,
            TimeInForce::Ioc,
            25.0,
            2.0,
            false,
        ))
        .unwrap();
    let (buy_tx, buy_data, _) = venue.transport().sent[0].clone();
    let buy_args = &buy_data[4..];
    assert_eq!(&buy_args[0..32], crate::evm::abi::address_word(&POOL));
    assert_eq!(&buy_args[32..64], uint_word(1)); // zero_for_one = true
    assert_eq!(&buy_args[64..96], int_word(-2_000_000_000_000_000_000)); // v3 exactOutput = negative
    let expected_buy_sqrt = super::math::price_to_sqrt_price_x96_word(25.0, 6, 18, true).unwrap();
    assert_eq!(&buy_args[96..128], expected_buy_sqrt);

    // Executor paid 50.025 USDC (-50_025_000) and received 2.0 HYPE (+2e18).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: buy_tx,
        timestamp: 2_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-50_025_000),
                int_word(2_000_000_000_000_000_000),
                uint_word(1),
                int_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let buy_events = venue.poll();
    assert_eq!(buy_events.len(), 2);
    match &buy_events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert!((*quantity - 2.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 25.0125 * 0.9995).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 0.0250125).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 2) Inverted V3 IOC Sell 4.0 HYPE at min 24 USDC/HYPE:
    // zero_for_one = false (pay HYPE, receive USDC); v3 exactInput => amountSpecified > 0.
    venue
        .submit(submit_req(
            &instrument,
            "inv-v3-sell",
            Side::Sell,
            TimeInForce::Ioc,
            24.0,
            4.0,
            false,
        ))
        .unwrap();
    let (sell_tx, sell_data, _) = venue.transport().sent[1].clone();
    let sell_args = &sell_data[4..];
    assert_eq!(&sell_args[0..32], crate::evm::abi::address_word(&POOL));
    assert_eq!(&sell_args[32..64], uint_word(0)); // zero_for_one = false
    assert_eq!(&sell_args[64..96], int_word(4_000_000_000_000_000_000)); // v3 exactInput = positive
    let expected_sell_sqrt = super::math::price_to_sqrt_price_x96_word(24.0, 6, 18, true).unwrap();
    assert_eq!(&sell_args[96..128], expected_sell_sqrt);

    // Executor received 99.95 USDC (+99_950_000) and paid 4.0 HYPE (-4e18).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: sell_tx,
        timestamp: 3_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex,
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(99_950_000),
                int_word(-4_000_000_000_000_000_000),
                uint_word(1),
                int_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let sell_events = venue.poll();
    assert_eq!(sell_events.len(), 2);
    match &sell_events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!((*quantity - 4.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 25.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 0.05).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 3) Inverted V3 GTC Buy limit (10.0 HYPE at 25.0 USDC/HYPE):
    // Rests ABOVE currentTick -> deposits token0 (USDC), v3PlaceLimit isBuy = 0.
    let (exp_l, exp_u) =
        super::math::snap_limit_range(Side::Buy, 25.0, 10, 1, 6, 18, true).unwrap();
    let exp_liq = super::math::liquidity_for_base_quantity(10.0, exp_l, exp_u, 18, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-v3-lim-buy",
            Side::Buy,
            TimeInForce::Gtc,
            25.0,
            10.0,
            true,
        ))
        .unwrap();
    let (place_tx, place_data, _) = venue.transport().sent[2].clone();
    // v3PlaceLimit(pool [0], tickLower [1], tickUpper [2], liquidity [3], isBuy [4], cloid [5])
    let place_args = &place_data[4..];
    assert_eq!(&place_args[0..32], crate::evm::abi::address_word(&POOL));
    assert_eq!(&place_args[32..64], int_word(i128::from(exp_l)));
    assert_eq!(&place_args[64..96], int_word(i128::from(exp_u)));
    assert_eq!(&place_args[96..128], uint_word(exp_liq));
    assert_eq!(&place_args[128..160], uint_word(0)); // rests above tick -> isBuy = false

    // Confirm LimitPlaced depositing 250 USDC (250_000_000) and 0 HYPE.
    limit_placed(
        &mut venue,
        place_tx,
        4_000,
        3,
        (exp_l, exp_u),
        exp_liq,
        [250_000_000, 0],
    );
    let _ = venue.poll();

    // V3 pool Swap at tick == exp_u - 1 does NOT auto-burn; tick == exp_u DOES.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xv3-below-upper".to_owned(),
        timestamp: 4_500,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(exp_u - 1)),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(
        venue.transport().sent.len(),
        3,
        "should not auto-burn before tick_upper"
    );

    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xv3-at-upper".to_owned(),
        timestamp: 5_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(exp_u)),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 4, "expected V3 auto-burn tx");
    let burn_tx = venue.transport().sent[3].0.clone();

    // Burn returns 0 USDC, 10.0 HYPE (10e18), plus 0.25 USDC (250_000) fee0 rebate.
    limit_canceled(
        &mut venue,
        burn_tx,
        6_000,
        3,
        [0, 10_000_000_000_000_000_000, 250_000, 0],
    );
    let fill_events = venue.poll();
    assert_eq!(fill_events.len(), 1);
    match &fill_events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!(*left_book);
            assert!((*quantity - 10.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 25.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-0.25)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected passive Filled, got {other:?}"),
    }
}

#[test]
fn duplicate_cancel_while_place_is_pending_is_rejected() {
    let params = v3_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-dup-cancel",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let cancel_req = CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from("lim-dup-cancel"),
        venue_order_id: None,
        actor_id: ActorId::from("actor"),
        instrument,
        side: Side::Buy,
    };
    venue.cancel(cancel_req.clone()).unwrap();
    let err = venue.cancel(cancel_req).unwrap_err();
    assert!(
        matches!(err.reject_reason(), RejectReason::InvalidOrder(_)),
        "expected InvalidOrder, got {err}"
    );
    assert_eq!(venue.transport().sent.len(), 2);
}

/// Each call is sent with its own limit from `ClmmGas`, and a cancel-all has
/// room for every order the executor rests, not only those asked for.
#[test]
fn each_call_is_sent_with_its_configured_gas_limit() {
    let params = v3_params();
    let instrument = params.instrument.clone();
    let gas = ClmmGas {
        place: 1,
        replace: 2,
        cancel: 3,
        ioc: 4,
        cancel_all_base: 100,
        cancel_all_per_order: 10,
    };
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params)
        .unwrap()
        .with_gas(gas);
    let submit = |venue: &mut ClmmExecutionVenue<FakeTransport>, id: &str, tif, post_only| {
        venue
            .submit(submit_req(
                &instrument,
                id,
                Side::Buy,
                tif,
                0.025,
                10.0,
                post_only,
            ))
            .unwrap();
    };
    let cancel = |id: &str| CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("actor"),
        instrument: instrument.clone(),
        side: Side::Buy,
    };
    submit(&mut venue, "ioc", TimeInForce::Ioc, false);
    submit(&mut venue, "a", TimeInForce::Gtc, true);
    submit(&mut venue, "b", TimeInForce::Gtc, true);
    submit(&mut venue, "c", TimeInForce::Gtc, true);
    venue.cancel(cancel("a")).unwrap();
    venue.cancel_all(vec![cancel("b")]).unwrap();
    let sent: Vec<u64> = venue
        .transport()
        .sent
        .iter()
        .map(|(_, _, gas)| *gas)
        .collect();
    assert_eq!(sent, [4, 1, 1, 1, 3, 130]);

    let defaults = ClmmGas::default();
    assert_eq!(defaults.cancel_all(1), 400_000);
    assert_eq!(defaults.cancel_all(12), 2_600_000);
}

#[test]
fn reverted_actions_emit_expected_rejections_and_clear_auto_burn() {
    let params = v3_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // 1. Reverted Swap -> Rejected(Reverted).
    venue
        .submit(submit_req(
            &instrument,
            "swap-rev",
            Side::Buy,
            TimeInForce::Ioc,
            0.026,
            10.0,
            false,
        ))
        .unwrap();
    let swap_tx = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: swap_tx,
        timestamp: 1_100,
        success: false,
        out_of_gas: false,
        logs: vec![],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::Reverted(_),
            ..
        }] if internal_order_id.as_str() == "swap-rev"
    ));

    // 2. Reverted PlaceLimit -> Rejected(Reverted).
    venue
        .submit(submit_req(
            &instrument,
            "place-rev",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let place_rev_tx = venue.transport().sent[1].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_rev_tx,
        timestamp: 1_200,
        success: false,
        out_of_gas: true,
        logs: vec![],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::Reverted(reason),
            ..
        }] if internal_order_id.as_str() == "place-rev"
            && reason == "transaction reverted: out of gas"
    ));

    // 3. Place live limit order (cloid 3), then revert CancelLimit, auto-burn,
    // ReplaceLimit (parent live), CancelAll, and ReplaceLimit (parent not live).
    venue
        .submit(submit_req(
            &instrument,
            "lim-live",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            100.0,
            true,
        ))
        .unwrap();
    let place_ok_tx = venue.transport().sent[2].0.clone();
    limit_placed(
        &mut venue,
        place_ok_tx,
        1_300,
        3,
        (-323_280, -323_220),
        1_000_000,
        [0, 2_500_000],
    );
    let _ = venue.poll();

    // Reverted explicit CancelLimit -> CancelRejected(Reverted).
    let cancel_live = CancelOrderRequest {
        timestamp: 1_400,
        internal_order_id: InternalOrderId::from("lim-live"),
        venue_order_id: None,
        actor_id: ActorId::from("actor"),
        instrument: instrument.clone(),
        side: Side::Buy,
    };
    venue.cancel(cancel_live.clone()).unwrap();
    let cancel_rev_tx = venue.transport().sent[3].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: cancel_rev_tx,
        timestamp: 1_500,
        success: false,
        out_of_gas: false,
        logs: vec![],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::CancelRejected {
            internal_order_id,
            reason: RejectReason::Reverted(_),
            ..
        }] if internal_order_id.as_str() == "lim-live"
    ));

    // Reverted auto-burn clears auto_burning without emitting CancelRejected.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xswap-cross".to_owned(),
        timestamp: 1_600,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(1),
                int_word(-1),
                uint_word(1),
                uint_word(1),
                int_word(-330_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    let auto_burn_tx = venue.transport().sent[4].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: auto_burn_tx,
        timestamp: 1_700,
        success: false,
        out_of_gas: false,
        logs: vec![],
    });
    assert!(venue.poll().is_empty());

    // Reverted ReplaceLimit while parent is still live -> BatchRolledBack + Reverted.
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_live.clone(),
            submit: submit_req(
                &instrument,
                "lim-child-1",
                Side::Buy,
                TimeInForce::Gtc,
                0.024,
                100.0,
                true,
            ),
        })
        .unwrap();
    let rep_rev_tx = venue.transport().sent[5].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_rev_tx,
        timestamp: 1_800,
        success: false,
        out_of_gas: false,
        logs: vec![],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [
            OrderEvent::CancelRejected {
                internal_order_id: parent,
                reason: RejectReason::BatchRolledBack,
                ..
            },
            OrderEvent::Rejected {
                internal_order_id: child,
                reason: RejectReason::Reverted(_),
                ..
            }
        ] if parent.as_str() == "lim-live" && child.as_str() == "lim-child-1"
    ));

    // Reverted CancelAll -> CancelRejected for every listed order.
    venue.cancel_all(vec![cancel_live.clone()]).unwrap();
    let cancel_all_rev_tx = venue.transport().sent[6].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: cancel_all_rev_tx,
        timestamp: 1_900,
        success: false,
        out_of_gas: false,
        logs: vec![],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::CancelRejected {
            internal_order_id,
            reason: RejectReason::Reverted(_),
            ..
        }] if internal_order_id.as_str() == "lim-live"
    ));

    // Reverted ReplaceLimit after parent already left the book via CancelAll ->
    // only Rejected(child, ReplacedOrderGone), no CancelRejected for parent.
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_live.clone(),
            submit: submit_req(
                &instrument,
                "lim-child-2",
                Side::Buy,
                TimeInForce::Gtc,
                0.024,
                100.0,
                true,
            ),
        })
        .unwrap();
    let rep_gone_tx = venue.transport().sent[7].0.clone();
    venue.cancel_all(vec![cancel_live]).unwrap();
    let cancel_all_ok_tx = venue.transport().sent[8].0.clone();
    limit_canceled(&mut venue, cancel_all_ok_tx, 2_000, 3, [0, 2_500_000, 0, 0]);
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_gone_tx,
        timestamp: 2_100,
        success: false,
        out_of_gas: false,
        logs: vec![],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [
            OrderEvent::CancelAccepted { internal_order_id: parent, .. },
            OrderEvent::Rejected {
                internal_order_id: child,
                reason: RejectReason::ReplacedOrderGone,
                ..
            }
        ] if parent.as_str() == "lim-live" && child.as_str() == "lim-child-2"
    ));
}

#[test]
fn replace_limit_rejected_distinguishes_order_not_live_from_post_only_cross() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "p1",
            Side::Sell,
            TimeInForce::Gtc,
            0.030,
            50.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    limit_placed(
        &mut venue,
        place_tx,
        1_000,
        1,
        (-320_000, -319_980),
        500_000,
        [50_000_000_000_000_000_000, 0],
    );
    let _ = venue.poll();

    let cancel_p1 = CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from("p1"),
        venue_order_id: None,
        actor_id: ActorId::from("actor"),
        instrument: instrument.clone(),
        side: Side::Sell,
    };

    // Case 1: REJECT_POST_ONLY_WOULD_CROSS -> parent BatchRolledBack + child PostOnlyWouldCross.
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_p1.clone(),
            submit: submit_req(
                &instrument,
                "c1",
                Side::Sell,
                TimeInForce::Gtc,
                0.031,
                50.0,
                true,
            ),
        })
        .unwrap();
    let rep_cross_tx = venue.transport().sent[1].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_cross_tx,
        timestamp: 2_100,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(super::abi::LIMIT_REJECTED_SIG),
                pool_hash_hex.clone(),
                topic_u64(2),
            ],
            data: words_hex(&[uint_word(u128::from(
                super::abi::REJECT_POST_ONLY_WOULD_CROSS,
            ))]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [
            OrderEvent::CancelRejected {
                internal_order_id: parent,
                reason: RejectReason::BatchRolledBack,
                ..
            },
            OrderEvent::Rejected {
                internal_order_id: child,
                reason: RejectReason::PostOnlyWouldCross(_),
                ..
            }
        ] if parent.as_str() == "p1" && child.as_str() == "c1"
    ));

    // Case 2: REJECT_ORDER_NOT_LIVE -> only child Rejected(ReplacedOrderGone).
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_p1,
            submit: submit_req(
                &instrument,
                "c2",
                Side::Sell,
                TimeInForce::Gtc,
                0.032,
                50.0,
                true,
            ),
        })
        .unwrap();
    let rep_not_live_tx = venue.transport().sent[2].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_not_live_tx,
        timestamp: 2_200,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(super::abi::LIMIT_REJECTED_SIG),
                pool_hash_hex,
                topic_u64(3),
            ],
            data: words_hex(&[uint_word(u128::from(super::abi::REJECT_ORDER_NOT_LIVE))]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Rejected {
            internal_order_id: child,
            reason: RejectReason::ReplacedOrderGone,
            ..
        }] if child.as_str() == "c2"
    ));
}

#[test]
fn reconcile_filters_by_cloid_guards_zero_base_swap_and_computes_straight_fee0_rebate() {
    let params = v3_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();

    // 1. A true no-op swap expires without a fill;
    // an unrelated cloid log before our cloid is ignored.
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params.clone()).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "zero-base-swap",
            Side::Buy,
            TimeInForce::Ioc,
            0.026,
            10.0,
            false,
        ))
        .unwrap();
    let swap_tx = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: swap_tx,
        timestamp: 1_000,
        success: true,
        out_of_gas: false,
        logs: vec![
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(SWAP_EXECUTED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(999),
                ],
                data: words_hex(&[
                    int_word(10_000_000_000_000_000_000),
                    int_word(-250_000),
                    uint_word(0),
                    int_word(-323_200),
                ]),
                log_index: "0x0".to_owned(),
                removed: false,
            },
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(SWAP_EXECUTED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(1),
                ],
                data: words_hex(&[int_word(0), int_word(0), uint_word(0), int_word(-323_200)]),
                log_index: "0x1".to_owned(),
                removed: false,
            },
        ],
    });
    let events = venue.poll();
    assert!(matches!(
        events.as_slice(),
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Expired { internal_order_id, .. }
        ] if internal_order_id.as_str() == "zero-base-swap"
    ));

    // 2. Mismatched cloids in LimitRejected, LimitPlaced, LimitCanceled are ignored;
    // straight-pool burn with both fee0 > 0 (base) and fee1 > 0 (quote) converts fee0 via fill_price;
    // zero quote_delta falls back to order.price.
    venue
        .submit(submit_req(
            &instrument,
            "straight-fee",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            100.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[1].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        out_of_gas: false,
        logs: vec![
            // Foreign cloid LimitRejected must NOT reject cloid 2.
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(super::abi::LIMIT_REJECTED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(888),
                ],
                data: words_hex(&[uint_word(u128::from(
                    super::abi::REJECT_POST_ONLY_WOULD_CROSS,
                ))]),
                log_index: "0x0".to_owned(),
                removed: false,
            },
            // Foreign cloid LimitPlaced with bogus deposit must be ignored.
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(LIMIT_PLACED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(888),
                ],
                data: words_hex(&[
                    int_word(-323_280),
                    int_word(-323_220),
                    uint_word(1_000_000),
                    uint_word(0),
                    uint_word(9_999_999),
                ]),
                log_index: "0x1".to_owned(),
                removed: false,
            },
            // Actual cloid 2 LimitPlaced depositing 0 quote (triggers fallback_price on burn).
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(LIMIT_PLACED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(2),
                ],
                data: words_hex(&[
                    int_word(-323_280),
                    int_word(-323_220),
                    uint_word(1_000_000),
                    uint_word(0),
                    uint_word(0),
                ]),
                log_index: "0x2".to_owned(),
                removed: false,
            },
        ],
    });
    let events = venue.poll();
    assert!(matches!(events.as_slice(), [OrderEvent::Accepted { .. }]));

    venue
        .cancel(CancelOrderRequest {
            timestamp: 3_000,
            internal_order_id: InternalOrderId::from("straight-fee"),
            venue_order_id: None,
            actor_id: ActorId::from("actor"),
            instrument: instrument.clone(),
            side: Side::Buy,
        })
        .unwrap();
    let cancel_tx = venue.transport().sent[2].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: cancel_tx,
        timestamp: 4_000,
        success: true,
        out_of_gas: false,
        logs: vec![
            // Foreign cloid LimitCanceled must be ignored.
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(LIMIT_CANCELED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(888),
                ],
                data: words_hex(&[uint_word(0), uint_word(0), uint_word(0), uint_word(0)]),
                log_index: "0x0".to_owned(),
                removed: false,
            },
            // Actual cloid 2: filled 100 MON (100e18), quote_delta = 0 -> fallback price 0.025,
            // fee0 = 2 MON (2e18 -> 0.05 USDC at 0.025), fee1 = 0.01 USDC (10_000) -> rebate = 0.06.
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(LIMIT_CANCELED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(2),
                ],
                data: words_hex(&[
                    uint_word(100_000_000_000_000_000_000),
                    uint_word(0),
                    uint_word(2_000_000_000_000_000_000),
                    uint_word(10_000),
                ]),
                log_index: "0x1".to_owned(),
                removed: false,
            },
        ],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            price,
            quantity,
            fee_quote,
            ..
        } => {
            assert!((*quantity - 100.0).abs() < 1e-9, "{quantity}");
            assert!((*price - 0.025).abs() < 1e-9, "{price}");
            assert!((*fee_quote - (-0.06)).abs() < 1e-9, "fee={fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 3. Mismatched old_cloid / new_cloid in LimitReplaced returns Err instead of matching.
    let mut venue2 = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
    venue2
        .submit(submit_req(
            &instrument,
            "rep-p",
            Side::Sell,
            TimeInForce::Gtc,
            0.030,
            50.0,
            true,
        ))
        .unwrap();
    let p_tx = venue2.transport().sent[0].0.clone();
    venue2.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: p_tx,
        timestamp: 5_000,
        success: true,
        out_of_gas: false,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-320_000),
                int_word(-319_980),
                uint_word(500_000),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue2.poll();
    venue2
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 5_100,
                internal_order_id: InternalOrderId::from("rep-p"),
                venue_order_id: None,
                actor_id: ActorId::from("actor"),
                instrument: instrument.clone(),
                side: Side::Sell,
            },
            submit: submit_req(
                &instrument,
                "rep-c",
                Side::Sell,
                TimeInForce::Gtc,
                0.031,
                50.0,
                true,
            ),
        })
        .unwrap();
    let r_tx = venue2.transport().sent[1].0.clone();
    venue2.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: r_tx,
        timestamp: 5_200,
        success: true,
        out_of_gas: false,
        logs: vec![
            // Wrong new_cloid (1 -> 99) and wrong old_cloid (99 -> 2).
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(LIMIT_REPLACED_SIG),
                    pool_hash_hex.clone(),
                    topic_u64(1),
                    topic_u64(99),
                ],
                data: words_hex(&[
                    int_word(-319_600),
                    int_word(-319_580),
                    uint_word(500_000),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                ]),
                log_index: "0x0".to_owned(),
                removed: false,
            },
            ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(LIMIT_REPLACED_SIG),
                    pool_hash_hex,
                    topic_u64(99),
                    topic_u64(2),
                ],
                data: words_hex(&[
                    int_word(-319_600),
                    int_word(-319_580),
                    uint_word(500_000),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                    uint_word(0),
                ]),
                log_index: "0x1".to_owned(),
                removed: false,
            },
        ],
    });
    assert!(venue2.try_poll().is_err());
}

#[test]
fn cancel_of_order_submitted_after_pending_cancel_all_is_allowed_while_earlier_orders_stay_blocked()
{
    let params = v3_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Order 1 placed before CancelAll (cloid 1 < before_cloid).
    venue
        .submit(submit_req(
            &instrument,
            "o1-before",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let cancel_o1 = CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from("o1-before"),
        venue_order_id: None,
        actor_id: ActorId::from("actor"),
        instrument: instrument.clone(),
        side: Side::Buy,
    };
    venue.cancel_all(vec![cancel_o1.clone()]).unwrap();

    // Canceling o1 again while CancelAll is pending must still be rejected.
    let err_o1 = venue.cancel(cancel_o1).unwrap_err();
    assert!(matches!(
        err_o1.reject_reason(),
        RejectReason::InvalidOrder(_)
    ));

    // Order 2 submitted AFTER CancelAll has a higher nonce and cloid (>= before_cloid),
    // so CancelAll cannot burn it; canceling o2 once must succeed, and a second cancel must fail.
    venue
        .submit(submit_req(
            &instrument,
            "o2-after",
            Side::Sell,
            TimeInForce::Gtc,
            0.026,
            10.0,
            true,
        ))
        .unwrap();
    let cancel_o2 = CancelOrderRequest {
        timestamp: 3_000,
        internal_order_id: InternalOrderId::from("o2-after"),
        venue_order_id: None,
        actor_id: ActorId::from("actor"),
        instrument,
        side: Side::Sell,
    };
    venue.cancel(cancel_o2.clone()).unwrap();
    let err_o2_dup = venue.cancel(cancel_o2).unwrap_err();
    assert!(matches!(
        err_o2_dup.reject_reason(),
        RejectReason::InvalidOrder(_)
    ));
}

#[test]
fn sell_rejects_zero_net_input_and_stops_on_unexpected_debits() {
    for mut params in [v4_params(), inverted_v4_params()] {
        let instrument = params.instrument.clone();
        let inverted = params.inverted;
        params.fee_pips = 999_999;
        params.protocol_fee = if inverted { 1 << 12 } else { 1 };
        let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
        let sell = || {
            submit_req(
                &instrument,
                "sell",
                Side::Sell,
                TimeInForce::Ioc,
                99.0,
                1.0,
                false,
            )
        };
        assert!(venue.submit(sell()).is_err());
        assert!(venue.transport().sent.is_empty());

        venue.params.protocol_fee = 0;
        venue.submit(sell()).unwrap();
        let transaction_hash = venue.transport().sent[0].0.clone();
        let pool = venue.params.target.pool_key_hash_hex();
        let (d0, d1) = if inverted {
            (0, -100_000_000)
        } else {
            (-1_000_000_000_000_000_000, 0)
        };
        venue.transport_mut().push_receipt(ChainReceipt {
            transaction_hash,
            timestamp: 2_000,
            success: true,
            out_of_gas: false,
            logs: vec![ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![event_topic_hex(SWAP_EXECUTED_SIG), pool, topic_u64(1)],
                data: words_hex(&[int_word(d0), int_word(d1), uint_word(1), int_word(0)]),
                log_index: "0x0".to_owned(),
                removed: false,
            }],
        });
        // The swap was accepted, so that event still goes out.
        assert!(matches!(
            venue.try_poll().unwrap().as_slice(),
            [OrderEvent::Accepted { .. }]
        ));
        let error = venue.check_health().unwrap_err();
        assert!(error.to_string().contains("debited input without output"));
        assert!(venue.try_poll().is_err());
    }
}

/// The transport hands over each receipt once, so a receipt that stops the
/// venue must not take the fills around it with it.
#[test]
fn a_failed_receipt_keeps_the_other_fills_in_its_poll_and_sends_nothing_more() {
    let mut venue = resting_v3_buy("resting");
    let instrument = venue.params.instrument.clone();
    let pool = venue.params.target.pool_key_hash_hex();
    // Cloid 1 rests. Swaps 2 and 4 fill, and swap 3 pays without output.
    for (cloid, id) in [(2, "before"), (3, "failed"), (4, "after")] {
        venue
            .submit(submit_req(
                &instrument,
                id,
                Side::Sell,
                TimeInForce::Ioc,
                0.02,
                100.0,
                false,
            ))
            .unwrap();
        let transaction_hash = venue.transport().sent.last().unwrap().0.clone();
        let received = if id == "failed" { 0 } else { 2_500_000 };
        // The last swap ends past the resting order's range, which would
        // send an auto-burn from a healthy venue.
        let tick = if id == "after" { -330_000 } else { -313_000 };
        venue.transport_mut().push_receipt(ChainReceipt {
            transaction_hash,
            timestamp: 3_000,
            success: true,
            out_of_gas: false,
            logs: vec![ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![
                    event_topic_hex(SWAP_EXECUTED_SIG),
                    pool.clone(),
                    topic_u64(cloid),
                ],
                data: words_hex(&[
                    int_word(-100_000_000_000_000_000_000),
                    int_word(received),
                    uint_word(1),
                    int_word(tick),
                ]),
                log_index: "0x0".to_owned(),
                removed: false,
            }],
        });
    }
    let sent = venue.transport().sent.len();

    let events = venue.try_poll().unwrap();
    let filled: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                internal_order_id, ..
            } => Some(internal_order_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(filled, ["before", "after"]);
    assert_eq!(venue.transport().sent.len(), sent);
    assert!(venue.check_health().is_err());
    assert!(venue.try_poll().is_err());
}

/// One raw unit of rounding is many basis points of a dust fill. The order
/// manager would refuse such a fill as worse than its limit.
#[test]
fn a_dust_fill_at_its_limit_reports_the_limit_and_keeps_the_cash() {
    // Raw amounts at a limit of 0.01 USDC/MON on the 0.3% pool, where 1e14 raw
    // MON is worth one raw USDC.
    let unit = 100_000_000_000_000_i128;
    for (side, amount0, amount1, clamped) in [
        // The curve owes 100.9 raw USDC and pays 100: 89 bps under the limit.
        (Side::Sell, -(unit * 1009 / 10 * 1000 / 997), 100, true),
        // Paying 98 is more than rounding explains.
        (Side::Sell, -(unit * 1009 / 10 * 1000 / 997), 98, false),
        // The curve asks 100.1 raw USDC and takes 101, plus a fee of 1.
        (Side::Buy, unit * 1001 / 10, -102, true),
        (Side::Buy, unit * 1001 / 10, -105, false),
    ] {
        let params = v3_params();
        let instrument = params.instrument.clone();
        let pool = params.target.pool_key_hash_hex();
        let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
        venue
            .submit(submit_req(
                &instrument,
                "dust",
                side,
                TimeInForce::Ioc,
                0.01,
                100.0,
                false,
            ))
            .unwrap();
        let transaction_hash = venue.transport().sent[0].0.clone();
        venue.transport_mut().push_receipt(ChainReceipt {
            transaction_hash,
            timestamp: 2_000,
            success: true,
            out_of_gas: false,
            logs: vec![ChainLog {
                address: address_hex(&EXECUTOR),
                topics: vec![event_topic_hex(SWAP_EXECUTED_SIG), pool, topic_u64(1)],
                data: words_hex(&[
                    int_word(amount0),
                    int_word(amount1),
                    uint_word(1),
                    int_word(-322_400),
                ]),
                log_index: "0x0".to_owned(),
                removed: false,
            }],
        });
        let events = venue.try_poll().unwrap();
        // The swap fills a sliver of the 100 ordered, so the rest expires.
        let [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled {
                price,
                quantity,
                fee_quote,
                left_book: false,
                ..
            },
            OrderEvent::Expired { .. },
        ] = events.as_slice()
        else {
            panic!("expected a partial fill, got {events:?}");
        };
        let label = format!("{side:?} {amount1}: {price}");
        assert_eq!(*price == 0.01, clamped, "{label}");
        // Price and fee still add up to the USDC that moved.
        let cash = match side {
            Side::Buy => price * quantity + fee_quote,
            Side::Sell => price * quantity - fee_quote,
        };
        assert!((cash - amount1.abs() as f64 / 1e6).abs() < 1e-15, "{label}");
        assert!(*fee_quote > 0.0, "{label}");
    }
}
