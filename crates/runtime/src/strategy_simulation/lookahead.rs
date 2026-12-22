use super::venue_stream::VenueTimeCursor;
use anyhow::Result;
use monte_core::Timestamp;
use monte_engine::{
    ClockTick, EventLoopHandler, EventLoopRunSummary, MarketDataPacket, VenueEventLoop,
};
use monte_simulator::SimulatorTimeline;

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

    /// See `EventLoopHandler::next_deadline_ns`.
    fn next_deadline_ns(&self) -> Option<Timestamp> {
        None
    }

    /// Restrict a wakeup between private packets to the cases due at it.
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
}

struct SimulatorLookaheadGroupCursor {
    timeline: SimulatorTimeline,
    next_packet_index: usize,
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
                })
                .collect(),
            venue_time_packets,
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
                        group.next_packet_index += 1;
                    }
                    handler.advance_simulator_to(group.timeline, cutoff);
                }
                // Everything the venue had done by the strategy's time,
                // whether or not the strategy has received it.
                SimulatorTimeline::Venue => {
                    advance_venue_time_group(
                        &self.venue_time_packets,
                        &mut group.next_packet_index,
                        public_timestamp,
                        handler,
                    );
                }
            }
        }
        Ok(())
    }
}

fn advance_venue_time_group<H>(
    venue_time_packets: &[MarketDataPacket],
    next_packet_index: &mut usize,
    public_timestamp: Timestamp,
    handler: &mut H,
) where
    H: LookaheadReplayHandler,
{
    while let Some(packet) = venue_time_packets.get(*next_packet_index) {
        if packet.timestamp() > public_timestamp {
            break;
        }
        handler.on_simulator_market_data_packet(SimulatorTimeline::Venue, packet);
        *next_packet_index += 1;
    }
    handler.advance_simulator_to(SimulatorTimeline::Venue, public_timestamp);
}

pub(crate) fn run_replay_with_simulator_lookahead<H>(
    event_loop: &mut VenueEventLoop,
    packets: &[MarketDataPacket],
    cursor: &mut SimulatorLookaheadCursor,
    handler: &mut H,
) -> Result<EventLoopRunSummary>
where
    H: LookaheadReplayHandler,
{
    let mut adapter = SimulatorLookaheadAdapter {
        packets,
        cursor,
        handler,
        public_packet_index: 0,
    };
    event_loop.run_replay(packets.iter().cloned(), &mut adapter)
}

pub(super) fn run_streaming_replay_with_venue_time<I, H>(
    event_loop: &mut VenueEventLoop,
    packets: I,
    cursor: &mut VenueTimeCursor,
    handler: &mut H,
) -> Result<EventLoopRunSummary>
where
    I: IntoIterator<Item = MarketDataPacket>,
    H: LookaheadReplayHandler,
{
    let mut adapter = VenueTimeStreamingAdapter { cursor, handler };
    event_loop.run_replay(packets, &mut adapter)
}

/// A private packet runs every case. Between packets only the cases with
/// work due should advance, including the poll after the strategy responds.
fn run_deadline<H: LookaheadReplayHandler>(
    handler: &mut H,
    timestamp: Timestamp,
    next_packet: Option<Timestamp>,
    mut advance: impl FnMut(&mut H) -> Result<()>,
) -> Result<()> {
    let case_only = next_packet != Some(timestamp);
    if case_only {
        handler.set_case_deadline(Some(timestamp));
    }
    advance(handler)?;
    handler.poll_simulator_until("before deadline", timestamp)?;
    handler.on_public_deadline(timestamp)?;
    advance(handler)?;
    handler.poll_simulator_until("after deadline", timestamp)?;
    if case_only {
        handler.set_case_deadline(None);
    }
    Ok(())
}

struct VenueTimeStreamingAdapter<'a, H> {
    cursor: &'a mut VenueTimeCursor,
    handler: &'a mut H,
}

impl<H> EventLoopHandler for VenueTimeStreamingAdapter<'_, H>
where
    H: LookaheadReplayHandler,
{
    type Error = anyhow::Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return self.handler.on_public_clock_tick(tick);
        }
        let timestamp = tick.timestamp_ns;
        self.cursor.advance_to(timestamp, self.handler)?;
        self.handler
            .poll_simulator_until("before time clock", timestamp)?;
        self.handler.on_public_clock_tick(tick)?;
        self.cursor.advance_to(timestamp, self.handler)?;
        self.handler
            .poll_simulator_until("after time clock", timestamp)
    }

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.handler
            .next_deadline_ns()
            .into_iter()
            .chain(self.cursor.next_timestamp())
            .min()
    }

    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        run_deadline(
            self.handler,
            timestamp,
            self.cursor.next_timestamp(),
            |handler| self.cursor.advance_to(timestamp, handler),
        )
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        let timestamp = packet.timestamp();
        self.cursor.advance_to(timestamp, self.handler)?;
        self.handler
            .poll_simulator_until("before packet", timestamp)?;
        self.handler.on_public_market_data_packet(packet)?;
        self.cursor.advance_to(timestamp, self.handler)?;
        self.handler.poll_simulator_until("after packet", timestamp)
    }
}

struct SimulatorLookaheadAdapter<'a, H> {
    packets: &'a [MarketDataPacket],
    cursor: &'a mut SimulatorLookaheadCursor,
    handler: &'a mut H,
    public_packet_index: usize,
}

impl<H> EventLoopHandler for SimulatorLookaheadAdapter<'_, H>
where
    H: LookaheadReplayHandler,
{
    type Error = anyhow::Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return self.handler.on_public_clock_tick(tick);
        }
        let timestamp = tick.timestamp_ns;
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("before time clock", timestamp)?;
        self.handler.on_public_clock_tick(tick)?;
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("after time clock", timestamp)
    }

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.handler
            .next_deadline_ns()
            .into_iter()
            .chain(self.cursor.next_private_packet_ns(self.packets))
            .min()
    }

    /// Like a clock tick: the simulator catches up to the deadline before the
    /// strategy runs, and takes what it sent after.
    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        run_deadline(
            self.handler,
            timestamp,
            self.cursor.next_private_packet_ns(self.packets),
            |handler| {
                self.cursor.advance_simulator_to_public_time(
                    self.packets,
                    timestamp,
                    self.public_packet_index,
                    handler,
                )
            },
        )
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        let timestamp = packet.timestamp();
        let public_packet_limit = self.public_packet_index.saturating_add(1);
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            public_packet_limit,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("before packet", timestamp)?;
        self.handler.on_public_market_data_packet(packet)?;
        self.public_packet_index = public_packet_limit;
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler.poll_simulator_until("after packet", timestamp)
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

    #[test]
    fn simulator_cursor_processes_future_packets_before_public_packet() {
        let packets = vec![trade_packet(100), trade_packet(140), trade_packet(180)];
        let mut event_loop = VenueEventLoop::new(0, 200, EventLoopClockConfig::default()).unwrap();
        let mut cursor = SimulatorLookaheadCursor::new(vec![receive(40)], Vec::new());
        let mut handler = RecordingHandler::default();

        run_replay_with_simulator_lookahead(&mut event_loop, &packets, &mut cursor, &mut handler)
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
                "advance:0:100",
                "sim:40:100",
                "sim:40:140",
                "advance:40:140",
                "sim:0:140",
                "advance:0:140",
                "sim:40:180",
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

        run_replay_with_simulator_lookahead(&mut event_loop, &packets, &mut cursor, &mut handler)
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
            &mut buffered_cursor,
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
            &mut streaming_cursor,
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
