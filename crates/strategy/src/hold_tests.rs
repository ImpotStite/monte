use super::*;

#[test]
fn a_key_cannot_lift_another_runtimes_hold() {
    let (mut one, _) = runner_with_two_resting_quotes(true);
    let (mut two, _) = runner_with_two_resting_quotes(true);
    let first = one.engine.strategy.register_hold("feed");
    let second = two.engine.strategy.register_hold("feed");
    two.hold(second, 7).unwrap();
    assert!(matches!(
        two.lift(first, 8),
        Err(TradingHoldError::WrongRuntime)
    ));
    assert!(two.engine.strategy.is_held());
    assert!(!one.engine.strategy.is_held());
}

#[test]
fn holds_cancel_without_a_tick_and_only_the_last_release_requotes() {
    for reverse in [true, false] {
        let (mut runner, ids) = runner_with_two_resting_quotes(true);
        let first = runner.engine.strategy.register_hold("feed");
        let second = runner.engine.strategy.register_hold("feed");
        let cycle = runner.hold(first, 7).unwrap().unwrap();
        assert_eq!(cycle.metrics.unwrap().mode, StrategyMode::Stopped);
        assert_eq!(sent_cancel_ids(&runner), ids);
        assert!(runner.hold(first, 8).unwrap().is_none());
        assert!(runner.hold(second, 9).unwrap().is_none());
        assert_eq!(
            runner.engine.strategy.active_holds().collect::<Vec<_>>(),
            ["feed", "feed"]
        );
        for id in &ids {
            runner.venue.push_event(OrderEvent::CancelAccepted {
                timestamp: 10,
                internal_order_id: id.clone(),
                transaction_hash: None,
            });
        }
        runner.poll_venue().unwrap();
        let (a, b) = if reverse {
            (second, first)
        } else {
            (first, second)
        };
        assert!(runner.lift(a, 11).unwrap().is_none());
        assert!(runner.lift(a, 12).unwrap().is_none());
        runner.engine.strategy.state.reset_to_normal();
        assert_eq!(
            runner.engine.strategy.effective_mode(),
            StrategyMode::Stopped
        );
        assert!(!runner.engine.stable_after_batch_cycle());
        assert!(runner.engine.batch_hold_range().is_none());
        unchanged_batch_cycle(&mut runner.engine, 13);
        assert!(
            runner
                .on_manual_control(14)
                .unwrap()
                .order_requests
                .is_empty()
        );
        assert_eq!(runner.venue.requests().len(), 4);
        let resumed = runner.lift(b, 15).unwrap().unwrap();
        assert_eq!(resumed.order_requests.len(), 2);
        assert!(
            resumed
                .order_requests
                .iter()
                .all(|r| matches!(r, OrderRequest::Submit(_)))
        );
        assert!(runner.lift(b, 16).unwrap().is_none());
    }
}

#[test]
fn external_hold_cancels_late_acknowledgements_and_accounts_for_fills() {
    let mut runner = runner_with_two_pending_quotes(
        RuntimeBuildOptions::new(0.01).with_cancel_identifier_for_instrument(
            "KURU1.MONUSDC",
            CancelOrderIdentifier::VenueOrderId,
        ),
    );
    let ids: Vec<_> = runner
        .venue
        .requests()
        .iter()
        .map(|r| r.internal_order_id().clone())
        .collect();
    let key = runner.engine.strategy.register_hold("disconnect");
    assert!(
        runner
            .hold(key, 7)
            .unwrap()
            .unwrap()
            .order_requests
            .is_empty()
    );
    for (idx, id) in ids.iter().enumerate() {
        runner.venue.push_event(OrderEvent::Accepted {
            timestamp: 8,
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{idx}")),
            transaction_hash: None,
        });
    }
    runner.poll_venue().unwrap();
    assert_eq!(sent_cancel_ids(&runner), ids);
    let bid = runner
        .venue
        .requests()
        .iter()
        .find_map(|r| match r {
            OrderRequest::Submit(s) if s.side == Side::Buy => Some(s.clone()),
            _ => None,
        })
        .unwrap();
    runner.venue.push_event(OrderEvent::Filled {
        timestamp: 9,
        internal_order_id: bid.internal_order_id,
        fill_id: "fill".to_owned(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: bid.price,
        quantity: 1.0,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    });
    let cycles = runner.poll_venue().unwrap();
    assert_eq!(cycles.len(), 1);
    assert_eq!(cycles[0].metrics.unwrap().mode, StrategyMode::Stopped);
    assert_eq!(
        runner
            .engine
            .strategy
            .position_for_instrument(&bid.instrument),
        1.0
    );
    assert_eq!(runner.venue.requests().len(), 4);
}

#[test]
fn an_external_hold_does_not_mask_a_drawdown_shutdown() {
    let (mut runner, _) = runner_with_two_resting_quotes(true);
    let key = runner.engine.strategy.register_hold("feed");
    runner.hold(key, 7).unwrap();
    let state = &mut runner.engine.strategy.state;
    state.drawdown_params.drawdown_shutdown = 10.0;
    state.apply_funding(-20.0);
    runner.on_manual_control(8).unwrap();
    assert_eq!(runner.engine.strategy.state.mode, StrategyMode::Stopped);
    runner.engine.strategy.state.apply_funding(20.0);
    runner.lift(key, 9).unwrap();
    assert_eq!(
        runner.engine.strategy.effective_mode(),
        StrategyMode::Stopped
    );
}

#[test]
fn hold_preserves_reduce_only_and_filters_direct_submissions() {
    let (mut runner, _) = runner_with_two_resting_quotes(true);
    let key = runner.engine.strategy.register_hold("feed");
    runner.hold(key, 7).unwrap();
    let engine = &mut runner.engine;
    engine
        .strategy
        .set_position_for_instrument(&"KURU1.MONUSDC".into(), 1.0);
    engine.strategy.state.set_mode(
        StrategyMode::ReducePosition,
        ModeChangeCause::ControlCommand,
        "operator",
    );
    let sell = quoter_submit(Side::Sell, 101.0);
    assert!(engine.strategy.gate_intent(sell.clone(), None).is_none());
    assert!(
        engine
            .apply_order_intents(vec![sell], 8)
            .unwrap()
            .is_empty()
    );
    runner.lift(key, 9).unwrap();
    assert_eq!(
        runner.engine.strategy.effective_mode(),
        StrategyMode::ReducePosition
    );
}

#[test]
fn refused_hold_cancels_retry_without_duplicate_in_flight_requests() {
    let (runner, _) = runner_with_two_resting_quotes(true);
    let mut runner = StrategyRunner::new(
        runner.engine,
        RefusingVenue {
            inner: runner.venue,
            refuse: true,
        },
        runner.post_trade_sink,
    );
    let key = runner.engine.strategy.register_hold("feed");
    assert!(runner.hold(key, 7).is_err());
    assert!(runner.engine.strategy.is_held());
    runner.venue.refuse = false;
    let retry = runner.on_manual_control(8).unwrap();
    assert_eq!(retry.order_requests.len(), 2);
    assert!(
        retry
            .order_requests
            .iter()
            .all(|r| matches!(r, OrderRequest::Cancel(_)))
    );
    assert!(
        runner
            .on_manual_control(9)
            .unwrap()
            .order_requests
            .is_empty()
    );
}

#[test]
fn shared_hold_preserves_valid_marks_and_requotes_on_lift() {
    let config = quoter_with_reference_feed_config("");
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:shared");
    let registry = SignalRegistry::with_builtins();
    let engine = StrategyEngine::from_config(&config, &options, &registry).unwrap();
    let mut shared = MarketDataEngine::from_signal_configs(
        &config.signals,
        ["REF.MONUSDC", "KURU1.MONUSDC"].map(InstrumentId::from),
        &registry,
    )
    .unwrap();
    let snapshot = |instrument: &str| {
        BookSnapshot::new(
            1,
            instrument,
            [FeedBookLevel::aggregate(99.0, 10_000.0)],
            [FeedBookLevel::aggregate(101.0, 10_000.0)],
        )
    };
    shared.on_book_snapshot(snapshot("KURU1.MONUSDC"));
    let packet = MarketDataPacket::book_snapshot(snapshot("REF.MONUSDC"));
    let trigger = ReplayTrigger::from_packet(&packet);
    shared.on_packet_signal_notifications(packet);
    let fair_values = shared.signal_snapshots_for(engine.fair_value_signal_ids());
    let books = shared.aggregate_books_for(engine.actor_instruments());

    let mut runner = StrategyRunner::new(
        engine,
        RecordingExecutionVenue::new(),
        InMemoryPostTradeSink::new(),
    );
    let key = runner.engine.strategy.register_hold("feed");
    let cycle = runner
        .on_shared_market_data_cycle(
            2,
            0,
            &[],
            &fair_values,
            &books,
            SharedFeeds::for_batch(&shared),
            &trigger,
        )
        .unwrap();
    assert_eq!(cycle.order_requests.len(), 2);
    for (i, q) in cycle.order_requests.iter().enumerate() {
        runner
            .on_order_event_with_context(
                OrderEvent::Accepted {
                    timestamp: 3,
                    internal_order_id: q.internal_order_id().clone(),
                    venue_order_id: VenueOrderId::from(format!("v{i}")),
                    transaction_hash: None,
                },
                &fair_values,
                &books,
            )
            .unwrap();
    }
    runner
        .engine
        .strategy
        .state
        .drawdown_params
        .pnl_mark_resume_delay_ns = 100;

    let held = runner
        .hold_with_context(key, 200, &fair_values, &books, &shared)
        .unwrap()
        .unwrap();
    assert_eq!(runner.engine.strategy.state.mode, StrategyMode::Normal);
    assert_eq!(runner.engine.strategy.state.pnl_marks_valid_since, Some(2));
    assert_eq!(held.order_requests.len(), 2);
    for request in &held.order_requests {
        assert!(matches!(request, OrderRequest::Cancel(_)));
        runner
            .on_order_event_with_context(
                OrderEvent::CancelAccepted {
                    timestamp: 201,
                    internal_order_id: request.internal_order_id().clone(),
                    transaction_hash: None,
                },
                &fair_values,
                &books,
            )
            .unwrap();
    }
    let resumed = runner
        .lift_with_context(key, 202, &fair_values, &books, &shared)
        .unwrap()
        .unwrap();
    assert_eq!(runner.engine.strategy.state.pnl_marks_valid_since, Some(2));
    assert_eq!(resumed.order_requests.len(), 2);
    assert!(
        resumed
            .order_requests
            .iter()
            .all(|request| matches!(request, OrderRequest::Submit(_)))
    );
}
