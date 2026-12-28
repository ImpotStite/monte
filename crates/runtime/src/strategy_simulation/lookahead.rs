use super::venue_stream::VenueTimeCursor;
use anyhow::Result;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{
    ClockTick, EventLoopHandler, EventLoopRunSummary, MarketDataPacket, VenueEventLoop,
};
use monte_simulator::SimulatorTimeline;
use std::collections::BTreeSet;

/// An event replay is about to run.
#[derive(Clone, Copy)]
pub(crate) enum ReplayEvent<'a> {
    Packet(&'a MarketDataPacket),
    Clock(&'a ClockTick),
    /// A wakeup, with the time each group's simulators next see a packet of
    /// their own.
    Deadline(Timestamp, &'a [Option<Timestamp>]),
}

/// The simulator calls address the group last `select`ed. A handler with one
/// group, the default, runs every event for it.
pub(crate) trait LookaheadReplayHandler {
    fn on_simulator_market_data_packet(
        &mut self,
        timeline: SimulatorTimeline,
        packet: &MarketDataPacket,
    );
    fn advance_simulator_to(&mut self, timeline: SimulatorTimeline, timestamp: Timestamp);
    fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()>;
    fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()>;
    fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()>;

    /// Note the event the calls up to the next `begin_event` are for.
    fn begin_event(&mut self, _event: ReplayEvent<'_>) {}

    /// Address the simulators of `group`. Returns whether it takes the event.
    fn select(&mut self, _group: usize) -> bool {
        true
    }

    /// See `EventLoopHandler::next_deadline_ns`. `private_ns` is as in
    /// `ReplayEvent::Deadline`.
    fn next_wakeup_ns(&self, private_ns: &[Option<Timestamp>]) -> Option<Timestamp> {
        private_ns.iter().flatten().copied().min()
    }

    /// Restrict a wakeup to the cases due at it, and those that simulate a
    /// private packet then passed to `on_simulator_market_data_packet`.
    /// Passing None restores normal processing for all cases.
    fn set_case_deadline(&mut self, _deadline: Option<Timestamp>) {}

    fn on_public_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        let _ = timestamp;
        Ok(())
    }
}

/// Where each group of simulators is in the market data it matches: replay's
/// packets on receive time, some way ahead of the strategy, or the venue-time
/// packets (`monte_simulator::venue_time_packets`) up to the strategy's
/// time.
pub(crate) struct SimulatorLookaheadCursor {
    groups: Vec<SimulatorLookaheadGroupCursor>,
    venue_time_packets: Vec<MarketDataPacket>,
    /// The feeds whose packets the simulators see on receive time: every one
    /// when `None`.
    feeds: Option<BTreeSet<InstrumentId>>,
}

struct SimulatorLookaheadGroupCursor {
    timeline: SimulatorTimeline,
    next_packet_index: usize,
    /// The group matches nothing received from this time on.
    end_ns: Timestamp,
}

/// The index of the first packet in `packets` from `from` on that is of `feeds`
/// and was received before `end_ns`. Later ones can come between, since a feed
/// replays in file order and its receive times can step back.
fn next_index(
    feeds: Option<&BTreeSet<InstrumentId>>,
    end_ns: Timestamp,
    packets: &[MarketDataPacket],
    from: usize,
) -> usize {
    (packets[from..].iter())
        .position(|packet| {
            packet.timestamp() < end_ns
                && feeds.is_none_or(|feeds| feeds.contains(packet.instrument()))
        })
        .map_or(packets.len(), |skipped| from + skipped)
}

impl SimulatorLookaheadCursor {
    /// `venue_time_packets` is what the `SimulatorTimeline::Venue` group
    /// matches, if there is one.
    pub(crate) fn new(
        mut timelines: Vec<SimulatorTimeline>,
        venue_time_packets: Vec<MarketDataPacket>,
    ) -> Self {
        timelines.sort_unstable();
        timelines.dedup();
        Self {
            groups: timelines
                .into_iter()
                .map(|timeline| SimulatorLookaheadGroupCursor {
                    timeline,
                    next_packet_index: 0,
                    end_ns: Timestamp::MAX,
                })
                .collect(),
            venue_time_packets,
            feeds: None,
        }
    }

    /// Match only what a run ending at `end_ns` loads for each timeline alone.
    /// A longer lookahead makes replay load more, which the others must not see.
    /// `venue_time_packets` must already leave out what is received later.
    pub(crate) fn ending_at(mut self, end_ns: Timestamp, packets: &[MarketDataPacket]) -> Self {
        for group in &mut self.groups {
            if let SimulatorTimeline::Receive { lookahead_ns } = group.timeline {
                group.end_ns = end_ns.saturating_add(lookahead_ns);
            }
        }
        self.start(packets);
        self
    }

    /// Follow only the packets of `feeds`, of all those in `packets`.
    pub(crate) fn with_feeds(
        mut self,
        feeds: BTreeSet<InstrumentId>,
        packets: &[MarketDataPacket],
    ) -> Self {
        self.feeds = Some(feeds);
        self.start(packets);
        self
    }

    /// Put each receive-time group at the first packet it matches.
    fn start(&mut self, packets: &[MarketDataPacket]) {
        for group in &mut self.groups {
            if group.timeline != SimulatorTimeline::Venue {
                group.next_packet_index =
                    next_index(self.feeds.as_ref(), group.end_ns, packets, 0);
            }
        }
    }

    /// A private trade can generate a fill before the next public packet.
    /// Wake when it first enters the simulator's lookahead window, even if
    /// no case has a request or response queued.
    fn next_private_packet_ns(&self, packets: &[MarketDataPacket]) -> Option<Timestamp> {
        self.groups
            .iter()
            .filter_map(|group| {
                let index = group.next_packet_index;
                match group.timeline {
                    SimulatorTimeline::Venue => self
                        .venue_time_packets
                        .get(index)
                        .map(MarketDataPacket::timestamp),
                    SimulatorTimeline::Receive { lookahead_ns: 0 } => None,
                    SimulatorTimeline::Receive { lookahead_ns } => packets
                        .get(index)
                        .map(|packet| packet.timestamp().saturating_sub(lookahead_ns)),
                }
            })
            .min()
    }

    pub(crate) fn advance_simulator_to_public_time<H>(
        &mut self,
        packets: &[MarketDataPacket],
        public_timestamp: Timestamp,
        public_packet_limit: usize,
        handler: &mut H,
    ) -> Result<()>
    where
        H: LookaheadReplayHandler,
    {
        // Hand over every group's packets before advancing any group, since a
        // packet decides which cases a wakeup advances.
        for group in &mut self.groups {
            match group.timeline {
                SimulatorTimeline::Receive { lookahead_ns } => {
                    let cutoff = public_timestamp.saturating_add(lookahead_ns);
                    while group.next_packet_index < packets.len() {
                        let packet = &packets[group.next_packet_index];
                        if packet.timestamp() > cutoff {
                            break;
                        }
                        if packet.timestamp() == public_timestamp
                            && group.next_packet_index >= public_packet_limit
                        {
                            break;
                        }
                        handler.on_simulator_market_data_packet(group.timeline, packet);
                        group.next_packet_index = next_index(
                            self.feeds.as_ref(),
                            group.end_ns,
                            packets,
                            group.next_packet_index + 1,
                        );
                    }
                }
                // Everything the venue had done by the strategy's time,
                // whether or not the strategy has received it.
                SimulatorTimeline::Venue => {
                    while let Some(packet) = self.venue_time_packets.get(group.next_packet_index) {
                        if packet.timestamp() > public_timestamp {
                            break;
                        }
                        handler.on_simulator_market_data_packet(group.timeline, packet);
                        group.next_packet_index += 1;
                    }
                }
            }
        }
        for group in &self.groups {
            let cutoff = match group.timeline {
                SimulatorTimeline::Receive { lookahead_ns } => {
                    public_timestamp.saturating_add(lookahead_ns)
                }
                SimulatorTimeline::Venue => public_timestamp,
            };
            handler.advance_simulator_to(group.timeline, cutoff);
        }
        Ok(())
    }
}

/// Where one group's simulators are in the packets they match.
trait SimulatorCursor {
    fn next_packet_ns(&self) -> Option<Timestamp>;

    /// Hand over what the simulators see by `timestamp`, and advance them.
    fn advance<H: LookaheadReplayHandler>(
        &mut self,
        timestamp: Timestamp,
        handler: &mut H,
    ) -> Result<()>;
}

impl SimulatorCursor for VenueTimeCursor {
    fn next_packet_ns(&self) -> Option<Timestamp> {
        self.next_timestamp()
    }

    fn advance<H: LookaheadReplayHandler>(
        &mut self,
        timestamp: Timestamp,
        handler: &mut H,
    ) -> Result<()> {
        self.advance_to(timestamp, handler)
    }
}

/// A `SimulatorLookaheadCursor` over the packets it reads.
struct BufferedCursor<'a> {
    packets: &'a [MarketDataPacket],
    cursor: &'a mut SimulatorLookaheadCursor,
    /// How far into `packets` the strategies are.
    public_packets: usize,
    /// The strategies are given nothing received from this time on.
    end_ns: Timestamp,
}

impl SimulatorCursor for BufferedCursor<'_> {
    fn next_packet_ns(&self) -> Option<Timestamp> {
        self.cursor.next_private_packet_ns(self.packets)
    }

    fn advance<H: LookaheadReplayHandler>(
        &mut self,
        timestamp: Timestamp,
        handler: &mut H,
    ) -> Result<()> {
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packets,
            handler,
        )
    }
}

/// Replay with one cursor for each of the handler's groups.
pub(crate) fn run_replay_with_simulator_lookahead<H>(
    event_loop: &mut VenueEventLoop,
    packets: &[MarketDataPacket],
    cursors: &mut [SimulatorLookaheadCursor],
    handler: &mut H,
) -> Result<EventLoopRunSummary>
where
    H: LookaheadReplayHandler,
{
    let end_ns = event_loop.end_ns();
    let mut cursors: Vec<_> = cursors
        .iter_mut()
        .map(|cursor| BufferedCursor {
            packets,
            cursor,
            public_packets: 0,
            end_ns,
        })
        .collect();
    let mut adapter = LookaheadAdapter {
        cursors: &mut cursors,
        handler,
        on_packet: |cursors| {
            for cursor in cursors {
                let from = cursor.public_packets;
                cursor.public_packets = next_index(None, cursor.end_ns, cursor.packets, from) + 1;
            }
        },
    };
    // The loop stops at the first packet past its end, and earlier ones can
    // follow it.
    let public = packets.iter().filter(|packet| packet.timestamp() < end_ns);
    event_loop.run_replay(public.cloned(), &mut adapter)
}

/// Replay with one cursor for each of the handler's groups.
pub(super) fn run_streaming_replay_with_venue_time<I, H>(
    event_loop: &mut VenueEventLoop,
    packets: I,
    cursors: &mut [VenueTimeCursor],
    handler: &mut H,
) -> Result<EventLoopRunSummary>
where
    I: IntoIterator<Item = MarketDataPacket>,
    H: LookaheadReplayHandler,
{
    let mut adapter = LookaheadAdapter {
        cursors,
        handler,
        on_packet: |_| {},
    };
    event_loop.run_replay(packets, &mut adapter)
}

/// Runs each event for the handler's groups that take it: their simulators
/// catch up to it before the strategies see it, and take what those sent after.
struct LookaheadAdapter<'a, C, H> {
    cursors: &'a mut [C],
    handler: &'a mut H,
    /// Called for each packet before the simulators catch up to it.
    on_packet: fn(&mut [C]),
}

impl<C: SimulatorCursor, H: LookaheadReplayHandler> LookaheadAdapter<'_, C, H> {
    fn run_simulators(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
        for (group, cursor) in self.cursors.iter_mut().enumerate() {
            if self.handler.select(group) {
                cursor.advance(timestamp, self.handler)?;
                self.handler.poll_simulator_until(context, timestamp)?;
            }
        }
        Ok(())
    }

    fn private_packets_ns(&self) -> Vec<Option<Timestamp>> {
        self.cursors.iter().map(C::next_packet_ns).collect()
    }
}

impl<C: SimulatorCursor, H: LookaheadReplayHandler> EventLoopHandler for LookaheadAdapter<'_, C, H> {
    type Error = anyhow::Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return self.handler.on_public_clock_tick(tick);
        }
        let timestamp = tick.timestamp_ns;
        self.handler.begin_event(ReplayEvent::Clock(&tick));
        self.run_simulators("before time clock", timestamp)?;
        self.handler.on_public_clock_tick(tick)?;
        self.run_simulators("after time clock", timestamp)
    }

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        // The usual single group needs no allocation on every event.
        match &*self.cursors {
            [cursor] => self.handler.next_wakeup_ns(&[cursor.next_packet_ns()]),
            _ => self.handler.next_wakeup_ns(&self.private_packets_ns()),
        }
    }

    /// Like a clock tick, but only for the cases that would wake at
    /// `timestamp` alone, including the poll after the strategy responds:
    /// those with work due, and those that simulate a private packet the
    /// cursors hand over.
    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        let private_ns = self.private_packets_ns();
        self.handler
            .begin_event(ReplayEvent::Deadline(timestamp, &private_ns));
        self.handler.set_case_deadline(Some(timestamp));
        self.run_simulators("before deadline", timestamp)?;
        self.handler.on_public_deadline(timestamp)?;
        self.run_simulators("after deadline", timestamp)?;
        self.handler.set_case_deadline(None);
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        let timestamp = packet.timestamp();
        self.handler.begin_event(ReplayEvent::Packet(&packet));
        // Simulators may match this packet, but none after it at the same time.
        (self.on_packet)(self.cursors);
        self.run_simulators("before packet", timestamp)?;
        self.handler.on_public_market_data_packet(packet)?;
        self.run_simulators("after packet", timestamp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::Side;
    use monte_engine::{EventLoopClockConfig, MarketDataUpdate};
    use monte_feed::TradeUpdate;

    #[derive(Default)]
    struct RecordingHandler {
        events: Vec<String>,
    }

    impl LookaheadReplayHandler for RecordingHandler {
        fn on_simulator_market_data_packet(
            &mut self,
            timeline: SimulatorTimeline,
            packet: &MarketDataPacket,
        ) {
            self.events
                .push(format!("sim:{}:{}", label(timeline), packet.timestamp()));
        }

        fn advance_simulator_to(&mut self, timeline: SimulatorTimeline, timestamp: Timestamp) {
            self.events
                .push(format!("advance:{}:{timestamp}", label(timeline)));
        }

        fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
            self.events.push(format!("poll:{context}:{timestamp}"));
            Ok(())
        }

        fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
            self.events.push(format!("clock:{}", tick.timestamp_ns));
            Ok(())
        }

        fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
            self.events.push(format!("public:{}", packet.timestamp()));
            Ok(())
        }
    }

    /// A peer's lookahead loads packets from after the run, and one of them can
    /// come before a packet from within it.
    #[test]
    fn packets_received_after_the_end_are_skipped_wherever_they_come() {
        let run = |received: &[Timestamp]| {
            let packets: Vec<_> = received.iter().copied().map(trade_packet).collect();
            let mut event_loop =
                VenueEventLoop::new(0, 200, EventLoopClockConfig::default()).unwrap();
            let mut cursor =
                SimulatorLookaheadCursor::new(vec![receive(0), receive(40)], Vec::new())
                    .ending_at(200, &packets);
            let mut handler = RecordingHandler::default();
            run_replay_with_simulator_lookahead(
                &mut event_loop,
                &packets,
                std::slice::from_mut(&mut cursor),
                &mut handler,
            )
            .unwrap();
            cursor
                .advance_simulator_to_public_time(&packets, 200, packets.len(), &mut handler)
                .unwrap();
            handler.events
        };
        let alone = run(&[100, 190, 195]);
        assert!(alone.contains(&"public:195".to_owned()));
        assert_eq!(run(&[100, 190, 500, 195, 240, 600]), alone);
        assert!(run(&[100, 190, 195, 239]).contains(&"sim:40:239".to_owned()));
    }

    #[test]
    fn simulator_cursor_processes_future_packets_before_public_packet() {
        let packets = vec![trade_packet(100), trade_packet(140), trade_packet(180)];
        let mut event_loop = VenueEventLoop::new(0, 200, EventLoopClockConfig::default()).unwrap();
        let mut cursor = SimulatorLookaheadCursor::new(vec![receive(40)], Vec::new());
        let mut handler = RecordingHandler::default();

        run_replay_with_simulator_lookahead(
            &mut event_loop,
            &packets,
            std::slice::from_mut(&mut cursor),
            &mut handler,
        )
        .unwrap();

        assert_eq!(
            handler.events,
            vec![
                "sim:40:100",
                "advance:40:100",
                "poll:before deadline:60",
                "advance:40:100",
                "poll:after deadline:60",
                "sim:40:140",
                "advance:40:140",
                "poll:before packet:100",
                "public:100",
                "advance:40:140",
                "poll:after packet:100",
                "sim:40:180",
                "advance:40:180",
                "poll:before packet:140",
                "public:140",
                "advance:40:180",
                "poll:after packet:140",
                "advance:40:220",
                "poll:before packet:180",
                "public:180",
                "advance:40:220",
                "poll:after packet:180",
            ]
        );
    }

    #[test]
    fn simulator_cursor_keeps_independent_packet_positions_per_lookahead_group() {
        let packets = vec![trade_packet(100), trade_packet(140), trade_packet(180)];
        let mut cursor = SimulatorLookaheadCursor::new(vec![receive(0), receive(40)], Vec::new());
        let mut handler = RecordingHandler::default();

        cursor
            .advance_simulator_to_public_time(&packets, 100, 1, &mut handler)
            .unwrap();
        cursor
            .advance_simulator_to_public_time(&packets, 140, 2, &mut handler)
            .unwrap();

        assert_eq!(
            handler.events,
            vec![
                "sim:0:100",
                "sim:40:100",
                "sim:40:140",
                "advance:0:100",
                "advance:40:140",
                "sim:0:140",
                "sim:40:180",
                "advance:0:140",
                "advance:40:180",
            ]
        );
    }

    #[test]
    fn simulator_cursor_preserves_public_order_for_equal_timestamp_packets() {
        let packets = vec![trade_packet(100), trade_packet(100), trade_packet(140)];
        let mut cursor = SimulatorLookaheadCursor::new(vec![receive(0)], Vec::new());
        let mut handler = RecordingHandler::default();

        cursor
            .advance_simulator_to_public_time(&packets, 100, 1, &mut handler)
            .unwrap();
        cursor
            .advance_simulator_to_public_time(&packets, 100, 2, &mut handler)
            .unwrap();

        assert_eq!(
            handler.events,
            vec!["sim:0:100", "advance:0:100", "sim:0:100", "advance:0:100",]
        );
    }

    fn label(timeline: SimulatorTimeline) -> String {
        match timeline {
            SimulatorTimeline::Receive { lookahead_ns } => lookahead_ns.to_string(),
            SimulatorTimeline::Venue => "venue".to_string(),
        }
    }

    fn receive(lookahead_ns: Timestamp) -> SimulatorTimeline {
        SimulatorTimeline::Receive { lookahead_ns }
    }

    #[test]
    fn venue_time_simulators_match_what_the_venue_did_by_the_strategys_time() {
        // Received at 100, 140, 180; done at the venue at 90, 95, 150.
        let packets = vec![trade_packet(100), trade_packet(140), trade_packet(180)];
        let venue_time_packets = vec![trade_packet(90), trade_packet(95), trade_packet(150)];
        let mut event_loop = VenueEventLoop::new(0, 200, EventLoopClockConfig::default()).unwrap();
        let mut cursor =
            SimulatorLookaheadCursor::new(vec![SimulatorTimeline::Venue], venue_time_packets);
        let mut handler = RecordingHandler::default();

        run_replay_with_simulator_lookahead(
            &mut event_loop,
            &packets,
            std::slice::from_mut(&mut cursor),
            &mut handler,
        )
        .unwrap();

        assert_eq!(
            handler.events,
            vec![
                "sim:venue:90",
                "advance:venue:90",
                "poll:before deadline:90",
                "advance:venue:90",
                "poll:after deadline:90",
                "sim:venue:95",
                "advance:venue:95",
                "poll:before deadline:95",
                "advance:venue:95",
                "poll:after deadline:95",
                "advance:venue:100",
                "poll:before packet:100",
                "public:100",
                "advance:venue:100",
                "poll:after packet:100",
                "advance:venue:140",
                "poll:before packet:140",
                "public:140",
                "advance:venue:140",
                "poll:after packet:140",
                "sim:venue:150",
                "advance:venue:150",
                "poll:before deadline:150",
                "advance:venue:150",
                "poll:after deadline:150",
                "advance:venue:180",
                "poll:before packet:180",
                "public:180",
                "advance:venue:180",
                "poll:after packet:180",
            ]
        );
    }

    #[test]
    fn venue_cursor_finish_matches_through_end_and_reports_later_errors() {
        let end = 200;
        let packets = [
            Ok(trade_packet(end)),
            Ok(trade_packet(end + 1)),
            Err(anyhow::anyhow!("late reader failure")),
        ];
        let cursor = VenueTimeCursor::from_packets(packets.into_iter()).unwrap();
        let mut handler = RecordingHandler::default();

        let error = cursor.finish(end, &mut handler).unwrap_err();

        assert_eq!(handler.events, ["sim:venue:200", "advance:venue:200"]);
        assert_eq!(error.to_string(), "late reader failure");
    }

    #[test]
    fn streaming_venue_time_replay_matches_buffered_lookahead_replay() {
        let packets = vec![trade_packet(100), trade_packet(140), trade_packet(180)];
        let venue_time_packets = vec![trade_packet(90), trade_packet(95), trade_packet(150)];

        let mut buffered_loop =
            VenueEventLoop::new(0, 200, EventLoopClockConfig::default()).unwrap();
        let mut buffered_cursor = SimulatorLookaheadCursor::new(
            vec![SimulatorTimeline::Venue],
            venue_time_packets.clone(),
        );
        let mut buffered_handler = RecordingHandler::default();
        run_replay_with_simulator_lookahead(
            &mut buffered_loop,
            &packets,
            std::slice::from_mut(&mut buffered_cursor),
            &mut buffered_handler,
        )
        .unwrap();

        let mut streaming_loop =
            VenueEventLoop::new(0, 200, EventLoopClockConfig::default()).unwrap();
        let mut streaming_cursor =
            VenueTimeCursor::from_packets(venue_time_packets.into_iter().map(Ok)).unwrap();
        let mut streaming_handler = RecordingHandler::default();
        run_streaming_replay_with_venue_time(
            &mut streaming_loop,
            packets,
            std::slice::from_mut(&mut streaming_cursor),
            &mut streaming_handler,
        )
        .unwrap();

        assert_eq!(streaming_handler.events, buffered_handler.events);
    }

    fn trade_packet(timestamp: Timestamp) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
            "KURU1.MONUSDC",
            TradeUpdate::new(timestamp, Side::Buy, 100.0, 1.0),
        )])
    }
}
