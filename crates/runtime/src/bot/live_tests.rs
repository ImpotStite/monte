use super::*;
use crate::bot::tests::runtime_config_json;
use monte_execution::OrderStatus;
use std::sync::{Arc, Mutex};

#[path = "direct_loss_tests.rs"]
mod direct_loss_tests;

/// A venue whose events and failures arrive from outside the loop, as a
/// worker thread's do: the test hands them over between messages.
#[derive(Clone, Default)]
struct ThreadedVenue(Arc<Mutex<ThreadedVenueState>>);

#[derive(Default)]
struct ThreadedVenueState {
    submitted: Vec<InternalOrderId>,
    canceled: Vec<InternalOrderId>,
    events: Vec<OrderEvent>,
    /// Returned by the next poll on its own, ahead of `events`.
    first_poll: Vec<OrderEvent>,
    failure: Option<ExecutionError>,
    failure_on_poll: Option<ExecutionError>,
    panic_on_cancel: bool,
    sweeps: usize,
}

impl ThreadedVenue {
    fn state(&self) -> std::sync::MutexGuard<'_, ThreadedVenueState> {
        self.0.lock().unwrap()
    }
}

impl ExecutionVenue for ThreadedVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.state().submitted.push(request.internal_order_id);
        Ok(())
    }

    /// Every cancel succeeds at once, as a venue's acknowledgement.
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        // Read apart from the lock below, so the panic does not poison it.
        let panics = self.state().panic_on_cancel;
        assert!(!panics, "cancel panicked");
        let mut state = self.state();
        state.events.push(OrderEvent::CancelAccepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: request.internal_order_id.clone(),
            transaction_hash: None,
        });
        state.canceled.push(request.internal_order_id);
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        let mut state = self.state();
        if let Some(error) = state.failure_on_poll.take() {
            state.failure = Some(error);
        }
        if !state.first_poll.is_empty() {
            return std::mem::take(&mut state.first_poll);
        }
        std::mem::take(&mut state.events)
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.state().failure.clone().map_or(Ok(()), Err)
    }
}

impl LiveVenue for ThreadedVenue {
    fn venue_label(&self) -> String {
        "threaded".to_owned()
    }

    fn gas_spent_mon(&self) -> f64 {
        0.0
    }

    fn on_market_data_packet(
        _runner: &mut LiveRunner<Self>,
        _packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        Ok(Vec::new())
    }

    fn sweep_after_shutdown(
        &mut self,
        _unresolved: Option<&BTreeSet<InstrumentId>>,
    ) -> Result<Option<String>, CliError> {
        self.state().sweeps += 1;
        Ok(None)
    }
}

/// A runtime quoting on a seeded book, with its submits not yet acknowledged.
fn quoting_runtime(venue: &ThreadedVenue) -> LiveRuntime<ThreadedVenue> {
    quoting_runtime_with(venue, runtime_config_json())
}

/// [`quoting_runtime`] on `config_json`, a variant of `runtime_config_json`.
fn quoting_runtime_with(venue: &ThreadedVenue, config_json: &str) -> LiveRuntime<ThreadedVenue> {
    let runtime = quoting_strategy_runtime(
        config_json,
        venue.clone(),
        &["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"],
    );
    assert!(
        !venue.state().submitted.is_empty(),
        "a seeded strategy quotes"
    );
    runtime
}

/// Acks and fills come from the venue's own threads, not with market data, so
/// the loop has to take them while the feed is quiet rather than wait for the
/// next packet.
#[test]
fn venue_events_are_taken_while_the_feed_is_quiet() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let submitted = venue.state().submitted.clone();
    let statuses = |runtime: &LiveRuntime<ThreadedVenue>| {
        submitted
            .iter()
            .map(|id| runtime.runner.engine.order_manager.orders()[id].status)
            .collect::<Vec<_>>()
    };
    assert!(
        statuses(&runtime)
            .iter()
            .all(|status| *status == OrderStatus::PendingSubmit)
    );

    venue.state().events = submitted
        .iter()
        .enumerate()
        .map(|(index, id)| OrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        })
        .collect();
    // No message arrives: this is the pass the loop makes on its poll timeout.
    assert_eq!(
        between_messages(&mut runtime, &comms, &mut stats).unwrap(),
        None
    );

    assert!(
        statuses(&runtime)
            .iter()
            .all(|status| *status == OrderStatus::Resting)
    );
    assert_eq!(stats.order_event_cycles, submitted.len() as u64);
}

#[test]
fn venue_failure_during_poll_preserves_pruned_fill_details() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let id = venue.state().submitted[0].clone();
    let manager = &mut runtime.runner.engine.order_manager;
    let order = manager.orders()[&id].clone();
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    let now = manager.next_unfilled_prune_ns().unwrap();
    manager.prune_ended(now);
    assert!(manager.live_order(&id).is_none());

    venue.state().events = ["late-a", "late-b"]
        .into_iter()
        .map(|fill_id| OrderEvent::Filled {
            timestamp: now,
            internal_order_id: id.clone(),
            fill_id: fill_id.to_owned(),
            liquidity: monte_execution::FillLiquidity::Passive,
            side: order.side,
            price: order.price,
            quantity: order.remaining_quantity / 2.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        })
        .collect();
    venue.state().failure_on_poll = Some(ExecutionError::new("worker failed"));

    let error = drain_venue(&mut runtime, &mut ShadowLiveStats::default()).unwrap_err();
    for detail in ["worker failed", "late-a", "late-b"] {
        assert!(error.to_string().contains(detail), "{error}");
    }
}

/// A venue that fails while the feed is quiet stops the run then, not at the
/// next packet.
#[test]
fn a_venue_failure_stops_the_run_while_the_feed_is_quiet() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();

    venue.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    let error = between_messages(&mut runtime, &comms, &mut stats).unwrap_err();

    assert!(
        error.to_string().contains("nonce moved under the venue"),
        "{error}"
    );
}

/// The NATS connection closing, as it does when the server restarts, stops
/// the run through the graceful shutdown: every resting quote is canceled,
/// rather than left at its last price with nothing managing it.
#[test]
fn a_lost_nats_connection_cancels_resting_orders_before_the_run_stops() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let submitted = venue.state().submitted.clone();
    venue.state().events = submitted
        .iter()
        .enumerate()
        .map(|(index, id)| OrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        })
        .collect();
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(runtime.open_order_count(), submitted.len(), "quotes rest");

    let error = stop_after_feed_error(
        &mut runtime,
        &mut stats,
        anyhow::anyhow!("NATS connection closed"),
    );

    let mut canceled = venue.state().canceled.clone();
    canceled.sort();
    let mut expected = submitted.clone();
    expected.sort();
    assert_eq!(canceled, expected, "every resting quote is canceled");
    assert_eq!(runtime.open_order_count(), 0);
    let message = error.to_string();
    assert!(message.contains("NATS connection closed"), "{message}");
    assert!(
        message.contains("graceful shutdown completed")
            && message.contains("reason=nats_error open_orders=0"),
        "{message}"
    );
}

/// Acknowledge every order `venue` has been sent, so they rest.
fn acknowledge_submits(
    venue: &ThreadedVenue,
    runtime: &mut LiveRuntime<ThreadedVenue>,
    comms: &strategy_control::StrategyComms,
    stats: &mut ShadowLiveStats,
) -> Vec<InternalOrderId> {
    let submitted = venue.state().submitted.clone();
    venue.state().events = submitted
        .iter()
        .enumerate()
        .map(|(index, id)| OrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        })
        .collect();
    between_messages(runtime, comms, stats).unwrap();
    assert_eq!(runtime.open_order_count(), submitted.len(), "quotes rest");
    submitted
}

/// A panic in the loop stops the run through the graceful shutdown, as a
/// fatal error does: every resting quote is canceled and the venue swept,
/// rather than left at its last price with nothing managing it.
#[test]
fn a_panic_cancels_resting_orders_and_sweeps_before_the_run_stops() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let submitted = acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);

    let error = shut_down_on_panic(&mut runtime, &mut stats, |_, _| {
        panic!("index out of bounds")
    })
    .unwrap_err();

    let mut canceled = venue.state().canceled.clone();
    canceled.sort();
    let mut expected = submitted;
    expected.sort();
    assert_eq!(canceled, expected, "every resting quote is canceled");
    assert_eq!(runtime.open_order_count(), 0);
    assert_eq!(venue.state().sweeps, 1);
    let message = error.to_string();
    assert!(
        message.contains("panic: index out of bounds")
            && message.contains("graceful shutdown completed")
            && message.contains("reason=panic open_orders=0"),
        "{message}"
    );
}

/// Even when 6 cancel rejects arrive in a single batch and trigger an
/// immediate stop, the venue's shutdown sweep still runs as a backstop.
#[test]
fn immediate_cancel_reject_stop_still_sweeps_venue() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let submitted = acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);

    let event = OrderEvent::CancelRejected {
        timestamp: now_timestamp_ns(),
        internal_order_id: submitted[0].clone(),
        reason: monte_execution::RejectReason::VenueError("rejected".to_owned()),
        transaction_hash: None,
    };
    for _ in 0..6 {
        runtime
            .cancel_reject_policy
            .record_applied_order_event(&event);
    }

    let error = maybe_handle_cancel_reject_policy(&mut runtime, &mut stats).unwrap_err();
    assert!(
        error.to_string().contains("cancel_rejected_limit"),
        "{error}"
    );
    assert_eq!(venue.state().sweeps, 1);
}

/// A sustained stream of corrupt NATS envelopes trips the bad-envelope circuit
/// breaker, cancelling resting orders and sweeping the venue instead of
/// spinning silently until feed-silence times out.
#[test]
fn consecutive_malformed_envelopes_trigger_shutdown_and_sweep() {
    struct MalformedFeed;
    impl LiveFeed for MalformedFeed {
        fn has_pending_data(&mut self) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn next_message(
            &mut self,
            _timeout: Duration,
            _busy_poll: bool,
        ) -> anyhow::Result<LiveRead> {
            Ok(LiveRead::Message(
                monte_market_data::live_consume::NatsMessage {
                    subject: "md.test.book".to_owned(),
                    subscription_id: 1,
                    reply: None,
                    payload: b"not-a-valid-envelope".to_vec(),
                },
            ))
        }
    }

    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);

    let settings = ShadowLiveSettings {
        nats_label: "test".to_owned(),
        nats_addr: "127.0.0.1:4222".to_owned(),
        subjects: Vec::new(),
        status_every_messages: 0,
        max_messages: None,
        strategy_status_subject: None,
        strategy_control_subject: None,
        initial_strategy_mode: None,
        busy_poll: false,
        pin_cpu: None,
        disable_kuru2_reconcile: false,
    };
    let error = live_loop(
        &mut runtime,
        &mut MalformedFeed,
        &comms,
        &mut stats,
        &settings,
    )
    .unwrap_err();
    let msg = error.to_string();
    assert!(
        msg.contains("consecutive malformed market data envelopes"),
        "{msg}"
    );
    assert_eq!(stats.bad_envelopes, 50);
    assert_eq!(runtime.open_order_count(), 0);
    assert_eq!(venue.state().sweeps, 1);
}

/// A valid heartbeat resets the consecutive malformed-envelope counter so
/// isolated corrupt messages below the threshold do not trip the breaker.
#[test]
fn heartbeat_resets_consecutive_malformed_envelope_counter() {
    struct InterruptedMalformedFeed {
        sent: usize,
    }
    impl LiveFeed for InterruptedMalformedFeed {
        fn has_pending_data(&mut self) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn next_message(
            &mut self,
            _timeout: Duration,
            _busy_poll: bool,
        ) -> anyhow::Result<LiveRead> {
            self.sent += 1;
            let payload = if self.sent == 50 {
                br#"{"packet_type":"heartbeat"}"#.to_vec()
            } else {
                b"not-a-valid-envelope".to_vec()
            };
            Ok(LiveRead::Message(
                monte_market_data::live_consume::NatsMessage {
                    subject: "md.test.book".to_owned(),
                    subscription_id: 1,
                    reply: None,
                    payload,
                },
            ))
        }
    }

    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);

    let settings = ShadowLiveSettings {
        nats_label: "test".to_owned(),
        nats_addr: "127.0.0.1:4222".to_owned(),
        subjects: Vec::new(),
        status_every_messages: 0,
        max_messages: Some(99),
        strategy_status_subject: None,
        strategy_control_subject: None,
        initial_strategy_mode: None,
        busy_poll: false,
        pin_cpu: None,
        disable_kuru2_reconcile: false,
    };
    let mut feed = InterruptedMalformedFeed { sent: 0 };
    let summary = live_loop(&mut runtime, &mut feed, &comms, &mut stats, &settings)
        .expect("heartbeat between two 49-message bursts should not trip breaker");
    assert!(summary.contains("max_messages"), "{summary}");
    assert_eq!(stats.bad_envelopes, 98);
    assert_eq!(stats.heartbeats, 1);
}

/// A run that ends without a panic passes its result through untouched.
#[test]
fn a_run_without_a_panic_keeps_its_result() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let mut stats = ShadowLiveStats::default();

    let result = shut_down_on_panic(&mut runtime, &mut stats, |_, _| Ok("done".to_owned()));

    assert_eq!(result.unwrap(), "done");
    assert!(venue.state().canceled.is_empty());
    assert_eq!(venue.state().sweeps, 0);
}

/// A panic in the shutdown's own cancels still reaches the venue sweep, the
/// backstop for what they left resting.
#[test]
fn a_panic_in_the_shutdown_cancels_still_sweeps() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);
    venue.state().panic_on_cancel = true;

    let error = graceful_shutdown(&mut runtime, &mut stats, "signal").unwrap_err();

    assert!(
        error
            .to_string()
            .contains("shutdown cancels panicked: cancel panicked"),
        "{error}"
    );
    assert_eq!(venue.state().sweeps, 1);
}

/// A failed round of shutdown cancels does not end the shutdown: the next
/// round takes the replies still waiting, so the orders end canceled, and
/// the error is still reported.
#[test]
fn shutdown_cancels_continue_past_a_failed_round() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    runtime.shutdown_grace = Duration::from_secs(5);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);
    venue.state().first_poll = vec![OrderEvent::CancelAccepted {
        timestamp: now_timestamp_ns(),
        internal_order_id: InternalOrderId::from("not-an-order-of-ours"),
        transaction_hash: None,
    }];

    let error = graceful_shutdown(&mut runtime, &mut stats, "signal").unwrap_err();

    assert_eq!(runtime.open_order_count(), 0, "every quote ends canceled");
    assert_eq!(venue.state().sweeps, 1);
    let message = error.to_string();
    assert!(
        message.contains("not-an-order-of-ours") && message.contains("open_orders=0"),
        "{message}"
    );
}

/// A venue that reports itself unhealthy takes no cancels and returns no
/// events, so the shutdown goes straight to the sweep rather than wait out
/// its grace.
#[test]
fn an_unhealthy_venue_goes_straight_to_the_sweep() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    runtime.shutdown_grace = Duration::from_secs(30);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);
    venue.state().failure = Some(ExecutionError::new("rpc down"));

    let started = Instant::now();
    let error = graceful_shutdown(&mut runtime, &mut stats, "venue_error").unwrap_err();

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "did not wait out the grace"
    );
    assert_eq!(venue.state().sweeps, 1);
    assert!(error.to_string().contains("rpc down"), "{error}");
}

/// A run that ends logs its mode changes on the way out: the shutdown's own
/// change to `Stopped`, and any the last cycle made before the exit.
#[test]
fn shutdown_logs_pending_mode_changes() {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    runtime.runner.engine.take_mode_changes();

    runtime.runner.engine.strategy.state.set_mode(
        StrategyMode::ReducePosition,
        monte_strategy::ModeChangeCause::ControlCommand,
        "set before the failure",
    );
    venue.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    between_messages(&mut runtime, &comms, &mut stats).unwrap_err();

    assert_eq!(
        runtime.runner.engine.strategy.state.mode,
        StrategyMode::Stopped
    );
    assert!(runtime.runner.engine.take_mode_changes().is_empty());
}

/// Markouts are scored by their own timer tick, not by packets: a packet that
/// moves the marks scores nothing, and the first tick at or after a fill's
/// horizon scores it. The shorter horizons score before the longer ones. The
/// 0s horizon is the exception: the fill scores it as it is recorded.
#[test]
fn the_markout_timer_scores_fills_and_packets_do_not() {
    // The markout timer's schedule starts once the runtime is built.
    let started_ns = now_timestamp_ns();
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime(&venue);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let markouts = |runtime: &LiveRuntime<ThreadedVenue>| {
        runtime
            .fill_markouts
            .snapshots()
            .into_iter()
            .map(|snapshot| snapshot.markout_quote)
            .collect::<Vec<_>>()
    };

    // Fill one resting order far enough from the mark that its markout cannot
    // round to zero, whichever side the quoter took.
    let order_id = venue.state().submitted[0].clone();
    let order = runtime.runner.engine.order_manager.orders()[&order_id].clone();
    let fill_price = match order.side {
        monte_core::Side::Buy => 2300.0,
        monte_core::Side::Sell => 2500.0,
    };
    venue.state().events = vec![
        OrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-0"),
            transaction_hash: None,
        },
        OrderEvent::Filled {
            timestamp: now_timestamp_ns(),
            internal_order_id: order_id.clone(),
            fill_id: "fill-0".to_owned(),
            liquidity: monte_execution::FillLiquidity::Aggressive,
            side: order.side,
            price: fill_price,
            quantity: order.remaining_quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        },
    ];
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    // The fill is timed by the wall clock when `between_messages` applied it,
    // so read the clock after: read before, a slow run can apply the fill more
    // than a tick later, and the ticks below stop short of its 1s horizon.
    let fill_ns = now_timestamp_ns();
    let at_fill = markouts(&runtime);
    assert_ne!(
        at_fill[0], 0.0,
        "the 0s horizon scored with the fill: {at_fill:?}"
    );
    assert_eq!(at_fill[1..], [0.0; 9], "no later horizon has passed yet");

    // A packet moves the marks and still scores nothing: scoring is the
    // timer's job, so the trading path never pays for it.
    for _ in 0..3 {
        let packet = MarketDataPacket::single(monte_engine::MarketDataUpdate::book_snapshot(
            monte_engine::BookSnapshot::new(
                now_timestamp_ns(),
                "KURU2.XAUT0USDC",
                vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
            ),
        ));
        runtime
            .on_market_data_packet(
                packet,
                now_timestamp_ns(),
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
    }
    assert_eq!(
        markouts(&runtime),
        at_fill,
        "a packet must not score markouts"
    );

    // Tick past the 1s horizon but not the 2s one. Each call fires the
    // timer's next due tick, on the timer's own schedule, so call once for
    // every tick from the schedule's start through the deadline. Counting
    // ticks from the fill instead falls short whenever building the runtime
    // and applying the fill took longer than a tick.
    let one_second = 1_000_000_000;
    let deadline = fill_ns + one_second + strategy_control::MARKOUT_TIMER_INTERVAL_NS;
    for _ in 0..=(deadline - started_ns) / strategy_control::MARKOUT_TIMER_INTERVAL_NS {
        runtime.on_live_clock(deadline).unwrap();
    }

    let scored = markouts(&runtime);
    assert_eq!(scored[0], at_fill[0], "the 0s horizon scored only once");
    assert_ne!(scored[1], 0.0, "the 1s horizon scored: {scored:?}");
    assert_eq!(
        scored[2..],
        [0.0; 8],
        "only the 1s horizon has passed: {scored:?}"
    );
}

/// With no `pnl_mark_signal`, a fill is marked to its instrument's microprice
/// without our own orders. A configured mark is used as it is: here a
/// midpoint, which our own quotes on the top levels hold at their middle.
#[test]
fn markouts_mark_to_the_pnl_mark() {
    let mut config: serde_json::Value = serde_json::from_str(runtime_config_json()).unwrap();
    let (bid, ask, quantity, at_fill) = markout_at_fill(&config.to_string());
    let midpoint = quote_cents(quantity * ((bid + ask) / 2.0 - bid));
    assert_eq!(at_fill, midpoint, "the configured midpoint");

    let strategy = config["strategy"].as_object_mut().unwrap();
    strategy
        .remove("pnl_mark_signal")
        .expect("a configured mark");
    let (bid, _, quantity, at_fill) = markout_at_fill(&config.to_string());
    let microprice = (2399.0 * 3.0 + 2402.0) / 4.0;
    assert_eq!(at_fill, quote_cents(quantity * (microprice - bid)), "unset");
    assert_ne!(at_fill, midpoint);
}

/// `value` as markout snapshots round it.
fn quote_cents(value: f64) -> f64 {
    (value * 100.0).round() / 100.0 + 0.0
}

/// Fills the bid of a strategy whose quotes are alone on the top levels, and
/// returns the bid and ask prices, the filled quantity and the 0s markout.
fn markout_at_fill(config_json: &str) -> (f64, f64, f64, f64) {
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_runtime_with(&venue, config_json);
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let submitted = venue.state().submitted.clone();
    venue.state().events = submitted
        .iter()
        .enumerate()
        .map(|(index, id)| OrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        })
        .collect();
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    let orders = runtime.runner.engine.order_manager.orders();
    let resting = |side| {
        submitted
            .iter()
            .map(|id| orders[id].clone())
            .find(|order| order.side == side && order.status == OrderStatus::Resting)
            .expect("a resting quote on each side")
    };
    let bid = resting(monte_core::Side::Buy);
    let ask = resting(monte_core::Side::Sell);

    // Our quotes go alone onto the top level of each side, over the seeded
    // 2400 x 1 and 2401 x 1, which move out to 2399 x 1 and 2402 x 3. A
    // change, not a snapshot: the feed is already seeded. Without our quotes
    // the microprice is (2399 * 3 + 2402 * 1) / 4.
    let now = now_timestamp_ns();
    let level = |side, price, before, after| {
        monte_engine::MarketDataUpdate::book_update(
            "KURU2.XAUT0USDC",
            monte_feed::BookUpdate::new(now, side, price, before, after),
        )
    };
    let packet = MarketDataPacket::new(vec![
        level(monte_core::Side::Buy, 2400.0, 1.0, 0.0),
        level(monte_core::Side::Buy, 2399.0, 0.0, 1.0),
        level(
            monte_core::Side::Buy,
            bid.price,
            0.0,
            bid.remaining_quantity,
        ),
        level(monte_core::Side::Sell, 2401.0, 1.0, 0.0),
        level(monte_core::Side::Sell, 2402.0, 0.0, 3.0),
        level(
            monte_core::Side::Sell,
            ask.price,
            0.0,
            ask.remaining_quantity,
        ),
    ]);
    runtime
        .on_market_data_packet(packet, now, ActionLifecycleTimestamps::default(), None)
        .unwrap();
    assert_eq!(
        runtime.runner.engine.order_manager.orders()[&bid.internal_order_id].status,
        OrderStatus::Resting,
        "the bid still rests to be filled"
    );

    venue.state().events = vec![OrderEvent::Filled {
        timestamp: now_timestamp_ns(),
        internal_order_id: bid.internal_order_id.clone(),
        fill_id: "fill-0".to_owned(),
        liquidity: monte_execution::FillLiquidity::Passive,
        side: monte_core::Side::Buy,
        price: bid.price,
        quantity: bid.remaining_quantity,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    }];
    between_messages(&mut runtime, &comms, &mut stats).unwrap();

    let at_fill = runtime.fill_markouts.snapshots()[0].markout_quote;
    (bid.price, ask.price, bid.remaining_quantity, at_fill)
}

#[test]
fn a_failed_shutdown_sweep_keeps_the_cancels_summary() {
    let summary = || Ok("live graceful shutdown reason=signal open_orders=0 fills=3".to_owned());
    let error =
        shutdown_outcome(summary(), Err(CliError::Live("rpc down".to_owned()))).unwrap_err();
    assert_eq!(
        error.to_string(),
        "live graceful shutdown reason=signal open_orders=0 fills=3; shutdown sweep: rpc down"
    );
    assert_eq!(
        shutdown_outcome(
            summary(),
            Ok(Some("kuru2_shutdown_sweep_cancels=1".to_owned()))
        )
        .unwrap(),
        "live graceful shutdown reason=signal open_orders=0 fills=3 kuru2_shutdown_sweep_cancels=1"
    );
    let error = shutdown_outcome(
        Err(CliError::Live("cancel failed".to_owned())),
        Err(CliError::Live("rpc down".to_owned())),
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "cancel failed; shutdown sweep: rpc down");
}

/// A NATS client on a socket that never delivers a message.
fn silent_nats_client() -> (NatsClient, std::net::TcpStream) {
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream.write_all(b"INFO {}\r\n").unwrap();
        stream
    });
    let client = NatsClient::connect(&addr, "test", &[]).unwrap();
    (client, server.join().unwrap())
}

/// A strategy whose identity may not subscribe to its market data gets the
/// server's permissions violation as a read error, busy-polling or not, and
/// the live loop stops on any read error (`stop_after_feed_error`): it
/// exits, cancelling its orders, so its service manager restarts or alerts,
/// rather than waiting on a live stream that never comes.
#[test]
fn a_denied_market_data_subscription_is_a_read_error() {
    use monte_market_data::live_consume::PermissionsViolation;
    use std::io::Write;
    for busy_poll in [false, true] {
        let (mut client, mut server) = silent_nats_client();
        server
            .write_all(
                b"-ERR 'Permissions Violation for Subscription to \"md.kuru2.x.default\"'\r\n",
            )
            .unwrap();
        // Another test's venue wake can end a wait first; read again.
        let deadline = Instant::now() + Duration::from_secs(5);
        let error = loop {
            assert!(Instant::now() < deadline, "{busy_poll}: no error");
            if let Err(error) = next_live_message(&mut client, Duration::from_secs(1), busy_poll) {
                break error;
            }
        };
        let violation = PermissionsViolation::find(&error).expect("typed");
        assert_eq!(violation.subject(), Some("md.kuru2.x.default"));
    }
}

/// A venue thread's wake ends the wait for market data at once, sleeping or
/// spinning, instead of leaving its ack for the next message or the timeout.
#[cfg(target_os = "linux")]
#[test]
fn a_venue_wake_ends_the_wait_for_market_data() {
    use std::sync::atomic::{AtomicBool, Ordering};
    live_wake::install().unwrap();
    let (mut client, _server) = silent_nats_client();
    for busy_poll in [false, true] {
        // Other tests in this binary drain the venue, which takes the wake, so
        // keep waking until this wait has returned.
        let done = Arc::new(AtomicBool::new(false));
        let waker = {
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                while !done.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(10));
                    live_wake::wake();
                }
            })
        };
        let start = Instant::now();
        // One of those tests can also take the wake just as it ends this wait,
        // which then reads as idle; wait again.
        let read = loop {
            match next_live_message(&mut client, Duration::from_secs(10), busy_poll).unwrap() {
                LiveRead::Idle if start.elapsed() < Duration::from_secs(2) => {}
                read => break read,
            }
        };
        done.store(true, Ordering::Release);
        waker.join().unwrap();
        assert!(matches!(read, LiveRead::VenueWoke), "{busy_poll}: {read:?}");
        assert!(start.elapsed() < Duration::from_secs(2), "{busy_poll}");
    }
}

/// A runtime on `venue` for the strategy in `config_json`, trading in
/// `Normal`, after a two-sided book has seeded each of `seeded` feeds: by then
/// the strategy has sent its first quotes, not yet acknowledged.
pub(in crate::bot) fn quoting_strategy_runtime<V: LiveVenue>(
    config_json: &str,
    venue: V,
    seeded: &[&str],
) -> LiveRuntime<V> {
    use monte_engine::MarketDataUpdate;
    let mut config = RuntimeConfig::from_json(config_json).unwrap();
    config
        .strategy
        .pnl_monitor_params
        .pnl_mark_resume_delay_seconds = Some(0.0);
    let engine =
        build_strategy_engine_with_prod_strategy_id(&config, &SignalRegistry::with_builtins(), 0)
            .unwrap();
    let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
    let runner = StrategyRunner::new(engine, venue, sink);
    let mut runtime = LiveRuntime::new(runner, &config, Duration::ZERO).unwrap();
    runtime.apply_initial_mode(Some(StrategyMode::Normal));
    for instrument in seeded {
        let snapshot = MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            monte_engine::BookSnapshot::new(
                now_timestamp_ns(),
                *instrument,
                vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
            ),
        ));
        runtime
            .on_market_data_packet(
                snapshot,
                now_timestamp_ns(),
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
    }
    runtime
}

/// What a Bitget perp recorder published on mainnet for ETHUSDT, as a
/// subscriber that joined mid-stream read it: 19 envelopes of updates and
/// trades, the recorder's minute book image, and three more of updates.
const BITGET_MINUTE_IMAGE_RUN: &str =
    include_str!("../../../../tests/fixtures/bitget/live_envelopes_ethusdtp_minute_image.jsonl");

/// Updates never seed a Bitget feed however many arrive: the strategy is held, as
/// the status line shows, until the recorder's next minute book image.
#[test]
fn a_bot_joining_a_running_bitget_recorder_seeds_on_its_minute_image() {
    let perp = "BITGET.ETHUSDTP";
    let config = serde_json::json!({
        "strategy_id": "Strategy:test",
        "venue": {"type": "Bitget", "instrument": perp, "symbol": "ETHUSDT", "tick_size": 0.01,
                  "leverage": 20},
        "strategy": {
            "actors": [{"id": "Quoter:q", "type": "Quoter", "valuation": "Midpoint:fair",
                        "instrument": perp, "quantity": 0.01, "iterations_widen": 4,
                        "iterations_max": 8, "baseline_edge_bps": 200, "prop_skew_entry": 0,
                        "prop_skew_exit": 0, "prop_maintain": 0.1, "post_only": true,
                        "price_change_mode": "cancel_and_submit"}],
            "signals": [{"id": "Midpoint:fair", "type": "Midpoint", "instrument": perp}],
            "feeds": [{"instrument": perp}],
            "pnl_mark_signal": "Midpoint:fair",
            "pnl_monitor_params": {"drawdown_reduce": 500, "drawdown_shutdown": 1000}
        }
    });
    let venue = ThreadedVenue::default();
    let mut runtime = quoting_strategy_runtime(&config.to_string(), venue.clone(), &[]);
    let envelopes = BITGET_MINUTE_IMAGE_RUN.lines().map(serde_json::from_str);
    let envelopes: Vec<serde_json::Value> = envelopes.map(Result::unwrap).collect();
    // Moved in time as one, so that the last was received a millisecond ago.
    let last = &envelopes.last().unwrap()["received_ts_ns"];
    let shift = now_timestamp_ns() - 1_000_000 - last.as_u64().unwrap();
    let mut imaged = false;
    for mut envelope in envelopes {
        for of in ["event", "received", "normalized", "published"] {
            let at = &mut envelope[format!("{of}_ts_ns")];
            *at = (at.as_u64().unwrap() + shift).into();
        }
        imaged |= envelope["updates"][0]["type"] == "BookSnapshot";
        let envelope = parse_market_data_envelope(envelope.to_string().as_bytes());
        let envelope = envelope.unwrap().expect("a market data envelope");
        runtime.on_envelope(envelope, now_timestamp_ns()).unwrap();
        assert_eq!(runtime.runner.engine.feeds_valid(), imaged);
        let status = runtime.waiting_for_feeds_suffix();
        let waiting = status == " waiting_for_feeds=[BITGET.ETHUSDTP]";
        assert!(waiting != imaged && status.is_empty() == imaged);
        // The strategy quotes once seeded, not on no book.
        assert!(imaged || venue.state().submitted.is_empty());
    }
    assert!(imaged && runtime.feeds_valid);
    assert!(!venue.state().submitted.is_empty());
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum RestartSends {
    /// As a recorder that sends no marker for a book it has yet to get.
    Trade,
    /// As ours: a book snapshot with no levels goes ahead of the trade.
    MarkerAndTrade,
    Book,
}

const RESTARTED: &str = "KRAKEN.XAUUSDP";

fn restarted_feed_config(requires_book: bool) -> String {
    let mut json: serde_json::Value =
        serde_json::from_str(&runtime_config_json().replace("OKX.XAUUSDTP", RESTARTED)).unwrap();
    if !requires_book {
        json["strategy"]["feed_settings"] =
            serde_json::json!({RESTARTED: {"requires_book": false}});
    }
    json.to_string()
}

fn restarted_feed_trade(at: u64) -> monte_engine::MarketDataUpdate {
    monte_engine::MarketDataUpdate::trade_update(
        InstrumentId::from(RESTARTED),
        monte_feed::TradeUpdate::new(at, monte_core::Side::Buy, 2400.5, 0.1),
    )
}

fn two_sided_book(instrument: &str, at: u64, has_levels: bool) -> monte_engine::MarketDataUpdate {
    let side = |price| {
        has_levels
            .then(|| monte_feed::FeedBookLevel::aggregate(price, 1.0))
            .into_iter()
            .collect::<Vec<_>>()
    };
    monte_engine::MarketDataUpdate::book_snapshot(monte_engine::BookSnapshot::new(
        at,
        instrument,
        side(2400.0),
        side(2401.0),
    ))
}

/// Run a Kraken Futures recorder up to `start` and restart it, then let 13
/// seconds of trades pass without a book. Returns what each action since the
/// restart was recorded against.
fn restart_recorder(
    start: u64,
    first: Option<RestartSends>,
    sequence: u64,
    mut on_envelope: impl FnMut(ParsedEnvelope, u64) -> Vec<StrategyEngineCycle>,
) -> Vec<ActionTriggerType> {
    let mut triggers = Vec::new();
    let mut send = |session: &str, sequence: u64, at: u64, updates| {
        let envelope = ParsedEnvelope {
            meta: crate::bot::tests::envelope_meta(RESTARTED, Some(sequence), session),
            packet: Some(MarketDataPacket::new(updates)),
        };
        for cycle in on_envelope(envelope, at) {
            triggers.extend(
                cycle
                    .action_records
                    .iter()
                    .map(|record| record.trigger_type),
            );
        }
    };
    send("old", 7, start + 1, vec![restarted_feed_trade(start + 1)]);
    let at = start + 2;
    let session = if let Some(first) = first {
        let updates = match first {
            RestartSends::Trade => vec![restarted_feed_trade(at)],
            RestartSends::MarkerAndTrade => {
                vec![
                    two_sided_book(RESTARTED, at, false),
                    restarted_feed_trade(at),
                ]
            }
            RestartSends::Book => vec![two_sided_book(RESTARTED, at, true)],
        };
        send("new", sequence, at, updates);
        "new"
    } else {
        send("old", sequence, at, vec![restarted_feed_trade(at)]);
        "old"
    };
    for second in 1..14 {
        let at = start + second * 1_000_000_000;
        send(
            session,
            sequence + second,
            at,
            vec![restarted_feed_trade(at)],
        );
    }
    triggers
}

fn assert_restart_outcome(
    case: &str,
    first: Option<RestartSends>,
    sequence: u64,
    (triggers, open): (Vec<ActionTriggerType>, usize),
) {
    // No restart, or one whose first message brings the book back.
    let keeps_orders = first.is_none() || (first == Some(RestartSends::Book) && sequence == 0);
    if keeps_orders {
        assert!(triggers.is_empty(), "{case}: {triggers:?}");
        assert_eq!(open, 2, "{case}");
    } else {
        // Each quote is cancelled once, also when lost messages hold the feed.
        assert_eq!(triggers, [ActionTriggerType::FeedGap; 2], "{case}");
        assert_eq!(open, 0, "{case}");
    }
}

/// Every way a Kraken Futures recorder restarts, and `None` for one that goes
/// on (at its next sequence).
const RESTARTS: [(Option<RestartSends>, u64); 7] = [
    (None, 8),
    (Some(RestartSends::Trade), 0),
    (Some(RestartSends::Trade), 3),
    (Some(RestartSends::MarkerAndTrade), 0),
    (Some(RestartSends::MarkerAndTrade), 3),
    (Some(RestartSends::Book), 0),
    (Some(RestartSends::Book), 3),
];

/// A restarted Kraken Futures feed is held until its book is back, and a held
/// feed leaves no quotes resting, whether or not the strategy needs the book.
#[test]
fn a_kraken_futures_restart_without_its_book_cancels_open_orders_once() {
    for requires_book in [true, false] {
        for (first, sequence) in RESTARTS {
            let venue = ThreadedVenue::default();
            let mut runtime = quoting_strategy_runtime(
                &restarted_feed_config(requires_book),
                venue.clone(),
                &[RESTARTED, "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"],
            );
            let submitted = venue.state().submitted.clone();
            venue.state().events = submitted
                .iter()
                .enumerate()
                .map(|(index, id)| OrderEvent::Accepted {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: id.clone(),
                    venue_order_id: monte_core::VenueOrderId::from(format!("v{index}")),
                    transaction_hash: None,
                })
                .collect();
            while !runtime.poll_venue().unwrap().is_empty() {}
            assert_eq!(runtime.open_order_count(), 2);
            let triggers = restart_recorder(now_timestamp_ns(), first, sequence, |envelope, at| {
                let cycles = runtime.on_envelope(envelope, at).unwrap();
                while !runtime.poll_venue().unwrap().is_empty() {}
                cycles
            });
            assert_restart_outcome(
                &format!("live requires_book={requires_book} {first:?} at {sequence}"),
                first,
                sequence,
                (triggers, runtime.open_order_count()),
            );
        }
    }
}

#[test]
fn shadow_live_cancels_on_a_kraken_futures_restart_as_live_does() {
    for requires_book in [true, false] {
        for (first, sequence) in RESTARTS {
            let mut config =
                RuntimeConfig::from_json(&restarted_feed_config(requires_book)).unwrap();
            config
                .strategy
                .pnl_monitor_params
                .pnl_mark_resume_delay_seconds = Some(0.0);
            let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
            let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
            runtime.apply_initial_mode(Some(StrategyMode::Normal));
            let start = now_timestamp_ns();
            for instrument in [RESTARTED, "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"] {
                let packet = MarketDataPacket::single(two_sided_book(instrument, start, true));
                runtime
                    .on_market_data_packet(packet, start, Default::default(), None)
                    .unwrap();
            }
            while !runtime.poll_venue().unwrap().is_empty() {}
            let triggers = restart_recorder(start, first, sequence, |envelope, at| {
                let cycles = runtime.on_envelope(envelope, at).unwrap();
                while !runtime.poll_venue().unwrap().is_empty() {}
                cycles
            });
            let open = (runtime.runner.engine.order_manager.unordered_values())
                .filter(|order| order.is_open())
                .count();
            assert_restart_outcome(
                &format!("shadow requires_book={requires_book} {first:?} at {sequence}"),
                first,
                sequence,
                (triggers, open),
            );
        }
    }
}
