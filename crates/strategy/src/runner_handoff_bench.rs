use super::*;

fn benchmark_packet(timestamp: Timestamp, instrument: &str) -> MarketDataPacket {
    use monte_feed::{BookSnapshot, FeedBookLevel};
    MarketDataPacket::book_snapshot(BookSnapshot::new(
        timestamp,
        instrument,
        vec![FeedBookLevel::aggregate(99.0, 30.0)],
        vec![FeedBookLevel::aggregate(101.0, 10.0)],
    ))
}

#[test]
#[ignore = "manual handoff latency benchmark"]
fn bench_handoff() {
    let mut samples = Vec::new();
    for i in 0..11000 {
        let mut runner = StrategyRunner::new(
            engine(),
            PartialVenue {
                accepts: true,
                ..Default::default()
            },
            InMemoryPostTradeSink::new(),
        );
        runner.enable_wall_clock_lifecycle_timestamps();
        runner
            .on_market_data_packet(benchmark_packet(1, "KURU1.MONUSDC"))
            .unwrap();
        let packet = benchmark_packet(2, "REF.MONUSDC");
        let start = Instant::now();
        let cycle = runner.on_market_data_packet(packet).unwrap();
        assert_eq!(cycle.action_records.len(), 2);
        if i >= 1000 {
            samples.push((runner.venue.received.unwrap() - start).as_nanos());
        }
    }
    samples.sort();
    println!("handoff ns p50={} p90={}", samples[5000], samples[9000]);
}

#[test]
#[ignore = "manual handoff latency benchmark"]
fn bench_handoff_burst() {
    use monte_feed::{BookSnapshot, FeedBookLevel};

    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            return_timings: true,
            ..Default::default()
        },
        InMemoryPostTradeSink::new(),
    );
    runner.enable_wall_clock_lifecycle_timestamps();
    runner
        .on_market_data_packet(benchmark_packet(1, "KURU1.MONUSDC"))
        .unwrap();
    let mut samples = [const { Vec::new() }; 4];
    for i in 0..11000 {
        // Advance replay time so the two-minute order retention window reaches steady state.
        let ts = 2 + 1_000_000_000 * i;
        let shift = if i % 2 == 0 { 0.0 } else { 0.1 };
        let packet = |timestamp| {
            MarketDataPacket::book_snapshot(BookSnapshot::new(
                timestamp,
                "REF.MONUSDC",
                vec![FeedBookLevel::aggregate(99.0 + shift, 30.0)],
                vec![FeedBookLevel::aggregate(101.0 + shift, 10.0)],
            ))
        };
        let quote = packet(ts);
        let idle = packet(ts + 1);
        let start = Instant::now();
        let submits = runner.on_market_data_packet(quote).unwrap();
        let quote_sent = runner.venue.received.unwrap();
        let idle_start = Instant::now();
        let unchanged = runner.on_market_data_packet(idle).unwrap();
        let cancel_start = Instant::now();
        let cancels = runner
            .cancel_all_for_invalid_feed(ts + 2, ActionTriggerType::FeedGap)
            .unwrap();
        let cancel_sent = runner.venue.received.unwrap();
        let events = cancels
            .order_requests
            .iter()
            .map(|r| OrderEvent::CancelAccepted {
                timestamp: ts + 3,
                internal_order_id: r.internal_order_id().clone(),
                transaction_hash: None,
            })
            .collect();
        let responses = runner.on_order_events(events).unwrap();
        let elapsed = start.elapsed();
        assert_eq!(submits.order_requests.len(), 2);
        assert!(unchanged.order_requests.is_empty());
        assert_eq!(cancels.order_requests.len(), 2);
        assert!(responses.iter().all(|c| c.order_requests.is_empty()));
        assert!(runner.pending_action_records.is_empty());
        runner.post_trade_sink = InMemoryPostTradeSink::new();
        if i >= 1000 {
            samples[0].push((quote_sent - start).as_nanos());
            samples[1].push((cancel_start - idle_start).as_nanos());
            samples[2].push((cancel_sent - cancel_start).as_nanos());
            samples[3].push(elapsed.as_nanos());
        }
    }
    for (label, mut times) in ["quote", "idle", "cancel", "burst"]
        .into_iter()
        .zip(samples)
    {
        times.sort_unstable();
        println!("{} ns p50={} p90={}", label, times[5000], times[9000]);
    }
}
