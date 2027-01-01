use super::*;
use crate::tests::runner_engine as engine;
use monte_core::{OrderType, Side, TimeInForce};
use monte_execution::{
    BatchSendError, CancelOrderRequest, SubmitOrderRequest, TimedActionLifecycle,
};
use monte_post_trade::{
    ActionType, BboRecord, DecisionContextRecord, InMemoryPostTradeSink, PostTradeRecord,
    RecordStrategyMode,
};

#[derive(Default)]
struct PartialVenue {
    received: Option<Instant>,
    return_timings: bool,
    separate_timestamps: bool,
    fail_on_poll: bool,
    batches: usize,
    queued: Vec<TimedOrderEvent>,
    timings: Vec<TimedActionLifecycle>,
    unhealthy: bool,
    /// Take every batch whole instead of failing its sell side.
    accepts: bool,
}

impl ExecutionVenue for PartialVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.unhealthy |= self.fail_on_poll;
        std::mem::take(&mut self.queued)
    }
    fn events_seen_at_their_timestamp(&self) -> bool {
        self.separate_timestamps
    }
    fn defers_action_records_until_timing(&self) -> bool {
        true
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        std::mem::take(&mut self.timings)
    }
    fn check_health(&mut self) -> Result<(), ExecutionError> {
        if self.unhealthy {
            return Err(ExecutionError::new("venue failed"));
        }
        Ok(())
    }
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        self.received = Some(Instant::now());
        if self.return_timings {
            self.timings.extend(requests.iter().map(|request| {
                TimedActionLifecycle::new(request.internal_order_id().clone(), Default::default())
            }));
        }
        self.batches += 1;
        if self.accepts {
            return Ok(());
        }
        // The buy-side transaction is queued; the sell-side transaction fails.
        Err(BatchSendError {
            error: ExecutionError::new("sell queue full"),
            sent_internal_order_ids: requests
                .iter()
                .filter(|r| r.side() == Side::Buy)
                .map(|r| r.internal_order_id().clone())
                .collect(),
        })
    }
}

#[path = "runner_handoff_bench.rs"]
mod handoff_bench;

/// The record a Quoter on `KURU1.MONUSDC` writes for `request`.
fn action_record(request: &OrderRequest) -> ActionRecord {
    ActionRecord::from_order_request(
        request,
        DecisionContextRecord {
            strategy_id: "Strategy:runner".into(),
            prod_strategy_id: 0,
            actor_type: "Quoter".into(),
            strategy_mode: RecordStrategyMode::Normal,
            position_instr: 0.0,
            fair_value_signal_id: "Midpoint:fair".into(),
            fair_value: 100.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: None,
                best_bid_quantity: None,
                best_ask_price: None,
                best_ask_quantity: None,
            },
            top_level_signals: Vec::new(),
        },
    )
}

#[test]
fn partial_batch_failure_preserves_both_legs_until_timing_arrives() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let mut requests = Vec::new();
    for (side, old, new) in [
        (Side::Buy, "buy-old", "buy-new"),
        (Side::Sell, "sell-old", "sell-new"),
    ] {
        requests.push(OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 1,
            internal_order_id: old.into(),
            venue_order_id: Some(old.into()),
            actor_id: "Quoter:runner".into(),
            instrument: "KURU1.MONUSDC".into(),
            side,
        }));
        requests.push(OrderRequest::Submit(SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: new.into(),
            actor_id: "Quoter:runner".into(),
            instrument: "KURU1.MONUSDC".into(),
            side,
            price: 100.0,
            quantity: 1.0,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
            reference_price: None,
        }));
    }
    // Successful IDs are not a prefix of the input.
    requests.swap(1, 2);
    let records: Vec<_> = requests.iter().map(action_record).collect();
    let error = runner
        .send_requests_and_write_action_records(&requests, &records)
        .unwrap_err();
    assert!(
        matches!(error, StrategyRunnerError::Venue(error) if error.message() == "sell queue full")
    );
    assert_eq!(runner.pending_action_records.len(), 2);
    for id in ["buy-old", "buy-new"] {
        assert!(
            runner
                .pending_action_records
                .contains_key(&InternalOrderId::from(id))
        );
    }
    assert!(runner.post_trade_sink.records().is_empty());
    // Even a stray timing for an unsent request must not resurrect its record.
    for id in ["buy-old", "buy-new", "sell-new"] {
        runner.venue.timings.push(TimedActionLifecycle::new(
            id.into(),
            ActionLifecycleTimestamps {
                send_start_ts: Some(10),
                send_done_ts: Some(20),
                ..Default::default()
            },
        ));
    }
    // The venue failing after it timed the sends must not lose their records.
    runner.venue.unhealthy = true;
    assert!(runner.poll_venue().is_err());
    assert!(runner.pending_action_records.is_empty());
    let written = runner.post_trade_sink.records();
    assert_eq!(written.len(), 2);
    for (record, id) in written.iter().zip(["buy-old", "buy-new"]) {
        let PostTradeRecord::Action(record) = record else {
            panic!("expected action")
        };
        assert_eq!(record.internal_order_id.as_ref().unwrap().as_str(), id);
        assert_eq!(record.lifecycle_timestamps.send_done_ts, Some(20));
    }
}

/// A cancel can wait for its timing beside the submit of the same order, as
/// when the order goes out behind a batch in flight and the strategy cancels
/// it before then. Each keeps its own record, and the venue's timings, which
/// come in the order it sent them, go to the submit first.
#[test]
fn a_submit_and_its_cancel_both_wait_for_timing() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..PartialVenue::default()
        },
        InMemoryPostTradeSink::new(),
    );
    let submit = OrderRequest::Submit(SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: "a".into(),
        actor_id: "Quoter:runner".into(),
        instrument: "KURU1.MONUSDC".into(),
        side: Side::Buy,
        price: 100.0,
        quantity: 1.0,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        post_only: true,
        reference_price: None,
    });
    let cancel = OrderRequest::Cancel(CancelOrderRequest {
        timestamp: 2,
        internal_order_id: "a".into(),
        venue_order_id: None,
        actor_id: "Quoter:runner".into(),
        instrument: "KURU1.MONUSDC".into(),
        side: Side::Buy,
    });
    for (request, seq) in [(&submit, 7), (&cancel, 8)] {
        let mut record = action_record(request);
        record.market_data_trigger =
            Some(std::sync::Arc::new(monte_post_trade::MarketDataTrigger {
                exchange: "BINANCE".to_owned(),
                instrument: "BINANCE.BTCUSDTP".into(),
                channel: None,
                publisher_session_id: None,
                publisher_sequence: Some(seq),
                source_sequence: None,
            }));
        runner
            .send_requests_and_write_action_records(std::slice::from_ref(request), &[record])
            .unwrap();
    }
    assert!(runner.post_trade_sink.records().is_empty());
    for start in [10, 30] {
        runner.venue.timings.push(TimedActionLifecycle::new(
            "a".into(),
            ActionLifecycleTimestamps {
                send_start_ts: Some(start),
                ..Default::default()
            },
        ));
    }
    runner.poll_venue().unwrap();
    assert!(runner.pending_action_records.is_empty());
    let written: Vec<_> = runner
        .post_trade_sink
        .records()
        .iter()
        .map(|record| {
            let PostTradeRecord::Action(record) = record else {
                panic!("expected action")
            };
            (
                record.action_type,
                record.lifecycle_timestamps.send_start_ts,
                record
                    .market_data_trigger
                    .as_ref()
                    .unwrap()
                    .publisher_sequence,
            )
        })
        .collect();
    assert_eq!(
        written,
        [
            (ActionType::Submit, Some(10), Some(7)),
            (ActionType::Cancel, Some(30), Some(8))
        ]
    );
}

/// Counts how often the runner reads the venue's action timings.
#[derive(Default)]
struct CountingVenue {
    timing_reads: usize,
}

impl ExecutionVenue for CountingVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        true
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.timing_reads += 1;
        Vec::new()
    }
}

/// The live loop polls the venue at least twice per market-data message, and
/// nearly every poll finds nothing; such a poll reads the timings once.
#[test]
fn a_poll_with_no_events_reads_timings_once() {
    let mut runner = StrategyRunner::new(
        engine(),
        CountingVenue::default(),
        InMemoryPostTradeSink::new(),
    );

    assert!(runner.poll_venue().unwrap().is_empty());
    assert_eq!(runner.venue.timing_reads, 1);

    let (fair_values, books) = (BTreeMap::new(), BTreeMap::new());
    assert!(
        runner
            .poll_venue_with_context(&fair_values, &books)
            .unwrap()
            .is_empty()
    );
    assert_eq!(runner.venue.timing_reads, 2);
}

/// A venue with funding to report.
struct FundingVenue(Vec<FundingPayment>);

impl ExecutionVenue for FundingVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn poll_funding(&mut self) -> Vec<FundingPayment> {
        std::mem::take(&mut self.0)
    }
}

#[test]
fn venue_funding_is_counted_once_and_while_shutting_down() {
    let payment = |quote| FundingPayment {
        instrument: InstrumentId::from("BYBIT.BTCUSDTP"),
        quote,
        timestamp: 1,
    };
    let paid_and_received = vec![payment(-0.5), payment(0.25)];
    let mut runner = StrategyRunner::new(
        engine(),
        FundingVenue(paid_and_received.clone()),
        InMemoryPostTradeSink::new(),
    );

    assert_eq!(runner.poll_venue_all().funding, paid_and_received);
    assert!(runner.poll_venue_all().funding.is_empty());
    assert_eq!(runner.engine.strategy.state.funding_quote, -0.25);

    runner.venue.0.push(payment(-1.0));
    runner.drain_for_shutdown().unwrap();
    assert_eq!(runner.engine.strategy.state.funding_quote, -1.25);
}

/// A venue that reports accepts' venue times after the accepts.
#[derive(Default)]
struct VenueTimesVenue {
    times: Vec<monte_execution::VenueTime>,
}

impl ExecutionVenue for VenueTimesVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn poll_venue_times(&mut self) -> Vec<monte_execution::VenueTime> {
        std::mem::take(&mut self.times)
    }
}

/// Keeps each response written, with its timing.
#[derive(Default)]
struct ResponseSink {
    responses: Vec<(OrderEvent, ResponseLifecycleTimestamps)>,
}

impl PostTradeSink for ResponseSink {
    type Error = std::convert::Infallible;

    fn write_record(&mut self, _: PostTradeRecord) -> Result<(), Self::Error> {
        Ok(())
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        _: Option<&monte_post_trade::FillRecord>,
        _: u64,
        _: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        self.responses.push((event.clone(), timing));
        Ok(())
    }
}

fn response_cycle(event: OrderEvent) -> StrategyEngineOrderEventCycle {
    StrategyEngineOrderEventCycle {
        response_order_event: Some(event.clone()),
        applied_order_event: Some(event),
        metrics: None,
        response_bbo: None,
        order_intents: Vec::new(),
        order_requests: Default::default(),
        action_records: Vec::new(),
        fill_record: None,
        filled_while_canceling: false,
    }
}

fn accepted(id: &str) -> OrderEvent {
    OrderEvent::Accepted {
        timestamp: 1,
        internal_order_id: id.into(),
        venue_order_id: "77".into(),
        transaction_hash: None,
    }
}

/// An accept whose venue time follows is applied at once, but its record
/// waits for the venue time, and is written with it.
#[test]
fn an_accept_record_waits_for_its_venue_time() {
    let mut runner = StrategyRunner::new(
        engine(),
        VenueTimesVenue::default(),
        ResponseSink::default(),
    );
    runner
        .handle_order_event_cycle_outputs_with_timing(
            &mut response_cycle(accepted("a")),
            ResponseLifecycleTimestamps::default(),
            true,
        )
        .unwrap();
    assert!(runner.post_trade_sink.responses.is_empty());
    runner.venue.times.push(monte_execution::VenueTime {
        internal_order_id: "a".into(),
        venue_ts: Some(5),
    });
    runner.poll_venue().unwrap();
    assert!(runner.pending_venue_time_responses.is_empty());
    assert!(matches!(
        runner.post_trade_sink.responses.as_slice(),
        [(OrderEvent::Accepted { .. }, timing)] if timing.venue_ts == Some(5)
    ));
}

/// An order's records stay in order: an accept still waiting for its venue
/// time is written, without one, before a later response of its order.
#[test]
fn a_waiting_accept_record_goes_before_its_orders_next_response() {
    let mut runner = StrategyRunner::new(
        engine(),
        VenueTimesVenue::default(),
        ResponseSink::default(),
    );
    runner
        .handle_order_event_cycle_outputs_with_timing(
            &mut response_cycle(accepted("a")),
            ResponseLifecycleTimestamps::default(),
            true,
        )
        .unwrap();
    let cancelled = OrderEvent::CancelAccepted {
        timestamp: 2,
        internal_order_id: "a".into(),
        transaction_hash: None,
    };
    runner
        .handle_order_event_cycle_outputs_with_timing(
            &mut response_cycle(cancelled),
            ResponseLifecycleTimestamps {
                venue_ts: Some(2),
                ..Default::default()
            },
            false,
        )
        .unwrap();
    assert!(matches!(
        runner.post_trade_sink.responses.as_slice(),
        [(OrderEvent::Accepted { .. }, accept_timing), (OrderEvent::CancelAccepted { .. }, _)]
            if accept_timing.venue_ts.is_none()
    ));
    assert!(runner.pending_venue_time_responses.is_empty());
}

#[test]
fn failed_send_batch_reverts_unsent_orders_so_shutdown_cancels_them() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    // Seed resting buy and sell orders.
    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 10.0,
                    post_only: true,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 10.0,
                    post_only: true,
                },
            ],
            1,
        )
        .unwrap();
    let buy_old = seeded[0].internal_order_id().clone();
    let sell_old = seeded[1].internal_order_id().clone();
    for (id, venue_id) in [(&buy_old, "v-buy"), (&sell_old, "v-sell")] {
        runner
            .engine
            .order_manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 2,
                internal_order_id: id.clone(),
                venue_order_id: venue_id.into(),
                transaction_hash: None,
            })
            .unwrap();
    }

    // Cancel and re-submit both sides; PartialVenue queues buy and fails sell.
    let requests = runner
        .engine
        .order_manager
        .apply_intents(
            [
                OrderIntent::Cancel {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 10.0,
                    post_only: true,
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
                    price: 100.5,
                    quantity: 10.0,
                    post_only: true,
                },
            ],
            3,
        )
        .unwrap();
    let buy_new = requests[1].internal_order_id().clone();
    let sell_new = requests[3].internal_order_id().clone();
    let records: Vec<_> = requests.iter().map(action_record).collect();

    runner.engine.resting_order_sync = crate::RestingOrderSync::Clean;
    let err = runner
        .send_requests_and_write_action_records(&requests, &records)
        .unwrap_err();
    assert!(matches!(err, StrategyRunnerError::Venue(_)));

    // Sent buy leg stays in flight; unsent sell leg is rolled back.
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&buy_old)
            .unwrap()
            .status,
        OrderStatus::PendingCancel
    );
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&buy_new)
            .unwrap()
            .status,
        OrderStatus::PendingSubmit
    );
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&sell_old)
            .unwrap()
            .status,
        OrderStatus::Resting
    );
    assert!(runner.engine.order_manager.live_order(&sell_new).is_none());
    assert!(!matches!(
        runner.engine.resting_order_sync,
        crate::RestingOrderSync::Clean
    ));

    // Graceful shutdown must now include the reverted sell order (and buy_new,
    // which is PendingSubmit and cancelable by internal order ID).
    runner.venue.accepts = true;
    let shutdown_cycle = runner.request_shutdown_cancels(4).unwrap();
    let canceled_ids: Vec<_> = shutdown_cycle
        .order_requests
        .iter()
        .map(|r| r.internal_order_id().clone())
        .collect();
    assert!(canceled_ids.contains(&sell_old));
    assert!(!canceled_ids.contains(&sell_new));
    assert!(!canceled_ids.contains(&buy_old));
}

#[test]
fn failed_shutdown_cancels_reverts_unsent_cancels_for_retry() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Sell,
                price: 101.0,
                quantity: 10.0,
                post_only: true,
            }],
            1,
        )
        .unwrap();
    let sell_id = seeded[0].internal_order_id().clone();
    runner
        .engine
        .order_manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: sell_id.clone(),
            venue_order_id: "v-sell".into(),
            transaction_hash: None,
        })
        .unwrap();

    // First shutdown cancel fails (PartialVenue rejects sell); order must revert to Resting.
    assert!(runner.request_shutdown_cancels(3).is_err());
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&sell_id)
            .unwrap()
            .status,
        OrderStatus::Resting
    );

    // Retry succeeds and cancels the sell order.
    runner.venue.accepts = true;
    let retry_cycle = runner.request_shutdown_cancels(4).unwrap();
    assert_eq!(retry_cycle.order_requests.len(), 1);
    assert_eq!(retry_cycle.order_requests[0].internal_order_id(), &sell_id);
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&sell_id)
            .unwrap()
            .status,
        OrderStatus::PendingCancel
    );
}

/// A venue that splits a `Replace` and reports the parent cancel as sent while
/// failing the child submit (as Kuru can).
struct SplitReplaceCancelSentVenue;

impl ExecutionVenue for SplitReplaceCancelSentVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let sent_internal_order_ids = requests
            .iter()
            .filter_map(|request| match request {
                OrderRequest::Replace(replace) => Some(replace.cancel.internal_order_id.clone()),
                _ => None,
            })
            .collect();
        Err(BatchSendError {
            error: ExecutionError::new("submit leg failed"),
            sent_internal_order_ids,
        })
    }
}

#[test]
fn partial_split_replace_keeps_sent_parent_cancel_and_reverts_only_child() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        SplitReplaceCancelSentVenue,
        InMemoryPostTradeSink::new(),
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.0,
                quantity: 10.0,
                post_only: true,
            }],
            1,
        )
        .unwrap();
    let parent_id = seeded[0].internal_order_id().clone();
    runner
        .engine
        .order_manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: parent_id.clone(),
            venue_order_id: "v-1".into(),
            transaction_hash: None,
        })
        .unwrap();

    let requests = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::ModifyLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
            }],
            3,
        )
        .unwrap();
    let child_id = requests[0].internal_order_id().clone();
    let records: Vec<_> = requests.iter().map(action_record).collect();

    assert!(
        runner
            .send_requests_and_write_action_records(&requests, &records)
            .is_err()
    );
    // Child submit is removed and parent.replaced_by is cleared, while parent
    // stays PendingCancel because its cancel leg was already sent.
    assert!(runner.engine.order_manager.live_order(&child_id).is_none());
    let parent = runner.engine.order_manager.live_order(&parent_id).unwrap();
    assert_eq!(parent.status, OrderStatus::PendingCancel);
    assert_eq!(parent.replaced_by, None);
}

struct FailingPostTradeSink;

impl PostTradeSink for FailingPostTradeSink {
    type Error = &'static str;

    fn write_record(&mut self, _: PostTradeRecord) -> Result<(), Self::Error> {
        Err("disk full")
    }

    fn write_order_response_with_timing(
        &mut self,
        _: &OrderEvent,
        _: Option<&monte_post_trade::FillRecord>,
        _: u64,
        _: Option<BboRecord>,
        _: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        Err("disk full")
    }
}

#[test]
fn post_trade_write_failure_before_send_reverts_unsent_order_requests() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..PartialVenue::default()
        },
        FailingPostTradeSink,
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.0,
                quantity: 10.0,
                post_only: true,
            }],
            1,
        )
        .unwrap();
    let order_id = seeded[0].internal_order_id().clone();
    runner
        .engine
        .order_manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: order_id.clone(),
            venue_order_id: "v-1".into(),
            transaction_hash: None,
        })
        .unwrap();
    let cancel_requests = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
            }],
            3,
        )
        .unwrap();
    let mut cycle = response_cycle(accepted("other"));
    cycle.order_requests = cancel_requests.into();

    let err = runner
        .handle_order_event_cycle_outputs_with_timing(
            &mut cycle,
            ResponseLifecycleTimestamps::default(),
            false,
        )
        .unwrap_err();
    assert!(matches!(err, StrategyRunnerError::PostTrade("disk full")));
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&order_id)
            .unwrap()
            .status,
        OrderStatus::Resting
    );
}

#[test]
fn pruned_fills_preserve_other_fills_in_the_same_poll_without_sending_orders() {
    use monte_actors::OrderIntent;
    use monte_post_trade::CsvPostTradeWriter;

    let dir = std::env::temp_dir().join(format!(
        "monte-pruned-fills-{}-{}",
        std::process::id(),
        wall_timestamp_ns()
    ));
    std::fs::create_dir(&dir).unwrap();
    let responses = dir.join("responses.csv");
    let fills = dir.join("fills.csv");
    let sink = CsvPostTradeWriter::create(&dir.join("actions.csv"), &responses, &fills).unwrap();
    let mut runner = StrategyRunner::new(engine(), PartialVenue::default(), sink);
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let manager = &mut runner.engine.order_manager;
    let submit = |side| OrderIntent::SubmitLimit {
        actor_id: "Quoter:runner".into(),
        instrument: instrument.clone(),
        side,
        price: 99.0,
        quantity: 10.0,
        post_only: true,
    };
    let expired = manager.apply_intents([submit(Side::Buy)], 1).unwrap();
    let old = expired[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 2,
            internal_order_id: old.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let now = 121_000_000_000;
    let live = manager
        .apply_intents([submit(Side::Buy), submit(Side::Sell)], now)
        .unwrap();
    assert!(manager.live_order(&old).is_none());
    let fill =
        |timestamp, id: &InternalOrderId, fill_id: &str, side, quantity| OrderEvent::Filled {
            timestamp,
            internal_order_id: id.clone(),
            fill_id: fill_id.to_owned(),
            liquidity: monte_execution::FillLiquidity::Passive,
            side,
            price: 99.0,
            quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        };
    runner.venue.queued = [
        fill(
            now + 1,
            live[0].internal_order_id(),
            "first",
            Side::Buy,
            1.0,
        ),
        fill(now + 2, &old, "late-a", Side::Buy, 2.0),
        fill(
            now + 3,
            live[1].internal_order_id(),
            "last",
            Side::Sell,
            3.0,
        ),
        fill(now + 4, &old, "late-b", Side::Buy, 1.0),
    ]
    .into_iter()
    .map(|event| {
        let mut timed = TimedOrderEvent::untimed(event);
        timed.timing.venue_ts = Some(timed.event.timestamp() + 100);
        timed
    })
    .collect();

    // PartialVenue rejects even an empty send_batch, so a send would
    // replace the reconciliation error with a venue error.
    let error = runner.poll_venue().unwrap_err();
    assert_eq!(
        runner.engine.strategy.position_for_instrument(&instrument),
        -2.0
    );
    assert!(runner.poll_venue().unwrap().is_empty());
    drop(runner);
    let responses = std::fs::read_to_string(&responses).unwrap();
    let rows = std::fs::read_to_string(&fills).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(responses.lines().count(), 1, "{responses}");
    let fills: Vec<_> = rows.lines().skip(1).collect();
    assert_eq!(fills.len(), 2);
    assert!(fills[0].contains(",first,"));
    assert!(fills[1].contains(",last,"));
    assert!(fills[1].starts_with(&format!("{},,{},", now + 3, now + 103)));
    let StrategyRunnerError::Strategy(error) = error else {
        panic!("expected a reconciliation error");
    };
    assert!(error.to_string().contains("late-a"));
    assert!(error.to_string().contains("late-b"));
}

fn pending_order_and_fill() -> (StrategyEngine, PartialVenue, InternalOrderId) {
    let mut engine = engine();
    let requests = engine
        .order_manager
        .apply_intents(
            [monte_actors::OrderIntent::SubmitLimit {
                actor_id: "Quoter:runner".into(),
                instrument: "KURU1.MONUSDC".into(),
                side: Side::Buy,
                price: 1.,
                quantity: 1000.,
                post_only: true,
            }],
            1,
        )
        .unwrap();
    let id = requests[0].internal_order_id().clone();
    let venue = PartialVenue {
        accepts: true,
        queued: vec![
            OrderEvent::Accepted {
                timestamp: 2,
                internal_order_id: id.clone(),
                venue_order_id: "v1".into(),
                transaction_hash: None,
            },
            OrderEvent::Filled {
                timestamp: 3,
                internal_order_id: id.clone(),
                fill_id: "trade".into(),
                liquidity: monte_execution::FillLiquidity::Passive,
                side: Side::Buy,
                price: 1.,
                quantity: 500.,
                fee_quote: 0.,
                transaction_hash: None,
                left_book: false,
            },
        ]
        .into_iter()
        .map(TimedOrderEvent::untimed)
        .collect(),
        ..Default::default()
    };
    (engine, venue, id)
}

#[test]
fn poll_returns_valid_cycles_and_errors_within_and_across_groups() {
    for separate_timestamps in [false, true] {
        let (mut engine, mut venue, id) = pending_order_and_fill();
        engine
            .order_manager
            .apply_intents(
                [monte_actors::OrderIntent::Cancel {
                    actor_id: "Quoter:runner".into(),
                    instrument: "KURU1.MONUSDC".into(),
                    side: Side::Buy,
                }],
                2,
            )
            .unwrap();
        venue.separate_timestamps = separate_timestamps;
        venue.queued.insert(
            1,
            TimedOrderEvent::untimed(OrderEvent::Expired {
                timestamp: 2,
                internal_order_id: "unknown".into(),
                transaction_hash: None,
            }),
        );
        venue
            .queued
            .push(TimedOrderEvent::untimed(OrderEvent::CancelAccepted {
                timestamp: 4,
                internal_order_id: id.clone(),
                transaction_hash: None,
            }));
        venue
            .queued
            .push(TimedOrderEvent::untimed(OrderEvent::Expired {
                timestamp: 5,
                internal_order_id: "another-unknown".into(),
                transaction_hash: None,
            }));
        let mut runner = StrategyRunner::new(engine, venue, InMemoryPostTradeSink::new());
        let VenuePoll { cycles, errors, .. } = runner.poll_venue_all();
        assert_eq!(cycles.len(), 3);
        assert!(matches!(
            cycles[0].applied_order_event,
            Some(OrderEvent::Accepted { .. })
        ));
        assert!(matches!(
            cycles[1].applied_order_event,
            Some(OrderEvent::Filled { .. })
        ));
        assert!(matches!(
            cycles[2].applied_order_event,
            Some(OrderEvent::CancelAccepted { .. })
        ));
        assert_eq!(errors.len(), 2);
        for (error, expected) in errors.iter().zip(["unknown", "another-unknown"]) {
            assert!(matches!(error, StrategyRunnerError::Strategy(
                OrderManagerError::UnknownOrder(actual)
            ) if actual == &InternalOrderId::from(expected)));
        }
        assert_eq!(runner.venue.batches, 0);
        assert_eq!(
            runner.engine.order_manager.live_order(&id).unwrap().status,
            monte_execution::OrderStatus::Canceled
        );
        assert!(runner.poll_venue().unwrap().is_empty());
        assert_eq!(
            runner
                .engine
                .strategy
                .position_for_instrument(&"KURU1.MONUSDC".into()),
            500.
        );
    }
}

#[test]
fn failure_during_poll_accounts_for_drained_events_without_sending() {
    let (engine, mut venue, id) = pending_order_and_fill();
    venue.fail_on_poll = true;
    let mut runner = StrategyRunner::new(engine, venue, InMemoryPostTradeSink::new());
    let poll = runner.poll_venue_all();
    assert!(matches!(
        poll.errors.as_slice(),
        [StrategyRunnerError::Venue(_)]
    ));
    assert_eq!(poll.cycles.len(), 2);
    assert_eq!(runner.venue.batches, 0);
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&id)
            .unwrap()
            .remaining_quantity,
        500.
    );
    assert!(runner.drain_for_shutdown().unwrap().is_empty());
}

#[test]
fn sink_error_on_first_response_rolls_back_the_groups_unsent_cancel() {
    let (mut engine, venue, id) = pending_order_and_fill();
    // The invalid feed forces a cancel on the last cycle of the group.
    engine.feed_invalid_since_seen_valid = true;
    let mut runner = StrategyRunner::new(engine, venue, FailingPostTradeSink);
    let poll = runner.poll_venue_all();
    assert_eq!(poll.cycles.len(), 2);
    assert!(matches!(
        poll.cycles[1].order_requests.as_slice(),
        [OrderRequest::Cancel(_)]
    ));
    assert_eq!(poll.cycles[1].action_records.len(), 1);
    assert_eq!(poll.errors.len(), 2);
    assert_eq!(runner.venue.batches, 0);
    let order = runner.engine.order_manager.live_order(&id).unwrap();
    assert_eq!(order.status, monte_execution::OrderStatus::Resting);
    assert_eq!(order.remaining_quantity, 500.);
}

#[test]
fn broken_sink_cannot_suppress_a_later_fill() {
    let (engine, mut venue, id) = pending_order_and_fill();
    venue.separate_timestamps = true;
    let mut runner = StrategyRunner::new(engine, venue, FailingPostTradeSink);
    let poll = runner.poll_venue_all();
    assert_eq!(poll.cycles.len(), 2);
    assert!(matches!(
        poll.errors.as_slice(),
        [
            StrategyRunnerError::PostTrade("disk full"),
            StrategyRunnerError::PostTrade("disk full")
        ]
    ));
    assert_eq!(runner.venue.batches, 0);
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&id)
            .unwrap()
            .remaining_quantity,
        500.
    );
}

#[test]
fn shutdown_accounts_for_a_fill_after_failure_without_running_actors() {
    let (engine, mut venue, id) = pending_order_and_fill();
    venue.unhealthy = true;
    let mut runner = StrategyRunner::new(engine, venue, InMemoryPostTradeSink::new());
    assert!(runner.poll_venue().is_err());
    let cycles = runner.drain_for_shutdown().unwrap();
    assert_eq!(cycles.len(), 2);
    assert!(cycles.iter().all(|cycle| cycle.order_requests.is_empty()));
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&id)
            .unwrap()
            .remaining_quantity,
        500.
    );
    assert!(runner.drain_for_shutdown().unwrap().is_empty());
    assert!(runner.venue.check_health().is_err());
}

fn quote_packet(timestamp: Timestamp, instrument: &str) -> MarketDataPacket {
    use monte_feed::{BookSnapshot, FeedBookLevel};
    MarketDataPacket::book_snapshot(BookSnapshot::new(
        timestamp,
        instrument,
        vec![FeedBookLevel::aggregate(99.0, 30.0)],
        vec![FeedBookLevel::aggregate(101.0, 10.0)],
    ))
}

#[test]
fn captured_actions_match_eager_engine_and_keep_decision_values() {
    let mut eager = engine();
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..Default::default()
        },
        InMemoryPostTradeSink::new(),
    );
    runner.enable_wall_clock_lifecycle_timestamps();
    for (ts, instrument) in [(1, "KURU1.MONUSDC"), (2, "REF.MONUSDC")] {
        let expected = eager
            .on_market_data_packet(quote_packet(ts, instrument))
            .unwrap();
        let cycle = runner
            .on_market_data_packet(quote_packet(ts, instrument))
            .unwrap();
        assert_eq!(cycle, expected);
    }
    assert_eq!(runner.pending_action_records.len(), 2);
    for queue in runner.pending_action_records.values() {
        let record = &queue[0];
        assert_eq!(record.fair_value, 100.0);
        assert_eq!(record.bbo.best_bid_price, Some(99.0));
        assert!(record.lifecycle_timestamps.decision_ts.is_some());
        // Only the venue's worker can say when it took the request.
        assert!(record.lifecycle_timestamps.worker_receive_ts.is_none());
    }
}

#[test]
fn partial_send_registers_only_sent_snapshots() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..Default::default()
        },
        InMemoryPostTradeSink::new(),
    );
    runner
        .on_market_data_packet(quote_packet(1, "KURU1.MONUSDC"))
        .unwrap();
    runner.venue.accepts = false;
    let mut cycle = runner
        .capture_actions(|engine| engine.on_market_data_packet(quote_packet(2, "REF.MONUSDC")))
        .unwrap();
    assert_eq!(cycle.order_requests.len(), 2);
    assert!(cycle.action_records.is_empty());
    assert_eq!(runner.snapshots.len(), 2);
    assert!(
        runner
            .dispatch_captured(&cycle.order_requests, &mut cycle.action_records, || None)
            .is_err()
    );
    assert_eq!(runner.pending_action_records.len(), 1);
    let sent = &runner.pending_action_records.values().next().unwrap()[0];
    assert_eq!(sent.side, Side::Buy);
    assert_eq!(sent.fair_value, 100.0);
}

#[test]
fn empty_dispatch_skips_both_wall_clock_timestamps() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..Default::default()
        },
        InMemoryPostTradeSink::new(),
    );
    runner.enable_wall_clock_lifecycle_timestamps();
    let dispatch = runner.dispatch(&[], Send::Batch);
    assert!(dispatch.sent.is_ok());
    assert!(dispatch.timing.is_none());
}

#[test]
fn live_packet_and_gap_keep_their_envelopes_through_handoff() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..Default::default()
        },
        InMemoryPostTradeSink::new(),
    );
    let trigger = |seq| MarketDataTrigger {
        exchange: "REF".into(),
        instrument: "REF.MONUSDC".into(),
        channel: None,
        publisher_session_id: None,
        publisher_sequence: Some(seq),
        source_sequence: None,
    };
    runner
        .on_market_data_packet_with_trigger(
            quote_packet(1, "KURU1.MONUSDC"),
            Default::default(),
            || panic!("an idle packet must not materialize a trigger"),
        )
        .unwrap();
    let quote = runner
        .on_market_data_packet_with_trigger(
            quote_packet(2, "REF.MONUSDC"),
            Default::default(),
            || Some(trigger(2)),
        )
        .unwrap();
    let gap = runner
        .cancel_all_for_invalid_feed_with_trigger(3, ActionTriggerType::FeedGap, || {
            Some(trigger(3))
        })
        .unwrap();
    for (cycle, seq) in [(quote, 2), (gap, 3)] {
        assert_eq!(cycle.action_records.len(), 2);
        for record in cycle.action_records {
            assert_eq!(record.market_data_trigger.as_deref(), Some(&trigger(seq)));
        }
    }
    assert_eq!(runner.pending_action_records.len(), 2);
    for queue in runner.pending_action_records.values() {
        assert_eq!(queue[0].market_data_trigger.as_deref(), Some(&trigger(2)));
        assert_eq!(queue[1].market_data_trigger.as_deref(), Some(&trigger(3)));
    }
}
