//! Replays one stream of market data to every case of a batch, giving each
//! the result it has alone.
//!
//! A case run alone sees the packets of its own feeds and the ticks of its own
//! `TimeClock`s. In a batch those are only some of the events, so cases are
//! grouped by the events they take (see `event_groups`) and each event runs
//! only the groups that take it. The shared engine applies it once.

use super::event_groups::GroupEvents;
use super::feed_silence::ReplayFeedSilence;
use super::handler::{CaseGroup, DeadlineWakeup, SharedReplay, SimulationStrategyCase};
use super::lookahead::{LookaheadReplayHandler, ReplayEvent};
#[cfg(feature = "profiling")]
use super::profile::{SimulationHandlerProfile, profile_start, record_profile_counter};
use super::settlement::Schedule;
use anyhow::Result;
use monte_core::Timestamp;
use monte_engine::{ClockTick, EventLoopHandler, MarketDataEngine, MarketDataPacket};
use monte_signals::SignalNotification;
use monte_simulator::SimulatorTimeline;
use monte_strategy::ReplayTrigger;
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct MultiSimulationReplayHandler {
    pub(super) shared: SharedReplay,
    pub(super) groups: Vec<CaseGroup>,
    /// What each group takes: whether it reads each feed, by index, and its
    /// `TimeClock` intervals.
    takes: Vec<(Vec<bool>, Vec<u64>)>,
    /// The groups the current event runs.
    reached: Vec<bool>,
    /// The group whose simulators `LookaheadReplayHandler` calls address.
    selected: usize,
    /// The last wakeup each group ran at. The event loop runs one per
    /// timestamp, and alone a group would not see its peers'.
    last_deadline_ns: Vec<Option<Timestamp>>,
    packet_notifications: Vec<SignalNotification>,
    pub(super) feed_silence: ReplayFeedSilence,
    pub(super) settlements: Schedule,
}

impl MultiSimulationReplayHandler {
    /// `groups` lists the cases that take each set of events.
    pub(super) fn new(
        mut market_data: MarketDataEngine,
        groups: Vec<(GroupEvents, Vec<SimulationStrategyCase>)>,
        start_ns: Timestamp,
        profile_enabled: bool,
        shares_cutoff: bool,
    ) -> Self {
        #[cfg(not(feature = "profiling"))]
        let _ = profile_enabled;
        let mut takes = Vec::with_capacity(groups.len());
        let mut case_groups = Vec::with_capacity(groups.len());
        for (scope, (events, cases)) in groups.into_iter().enumerate() {
            let feeds = market_data.feeds.indices().map(|index| {
                let instrument = market_data.feeds.at(index).instrument();
                events.feeds.contains(instrument)
            });
            takes.push((feeds.collect(), events.clock_intervals_ns));
            case_groups.push(CaseGroup::new(&market_data, scope, cases, shares_cutoff));
        }
        // Cases read notifications only for Actor valuations and PnL marks.
        // Without this, a change to any other signal at the packet's end
        // would run every case and end the quiet state that lets later
        // packets skip them.
        let read = case_groups
            .iter()
            .flat_map(CaseGroup::fair_value_signal_ids);
        let mut filter = Some(market_data.signal_graph.notification_filter(read));
        market_data
            .signal_graph
            .swap_notification_filter(&mut filter);
        Self {
            shared: SharedReplay {
                market_data,
                start_ns,
                #[cfg(feature = "profiling")]
                profile: {
                    let mut profile = SimulationHandlerProfile::default();
                    profile.set_enabled(profile_enabled);
                    profile
                },
            },
            reached: vec![true; case_groups.len()],
            last_deadline_ns: vec![None; case_groups.len()],
            groups: case_groups,
            takes,
            selected: 0,
            packet_notifications: Vec::new(),
            feed_silence: ReplayFeedSilence::new(BTreeMap::new(), BTreeSet::new(), start_ns),
            settlements: Schedule::new(),
        }
    }

    pub(super) fn cases(&self) -> impl Iterator<Item = &SimulationStrategyCase> {
        self.groups.iter().flat_map(|group| &group.cases)
    }

    pub(super) fn finish_markouts(&mut self, end_ns: Timestamp) {
        for group in &mut self.groups {
            group.finish_markouts(&self.shared, end_ns);
        }
    }

    /// Match through the end of a run without lookahead.
    pub(super) fn finish_venues(&mut self, end_ns: Timestamp) -> Result<()> {
        for group in &mut self.groups {
            group.finish_venues(&mut self.shared, end_ns)?;
        }
        Ok(())
    }

    /// Run `step` for each group the current event reaches.
    fn for_reached(
        &mut self,
        mut step: impl FnMut(&mut CaseGroup, &mut SharedReplay) -> Result<()>,
    ) -> Result<()> {
        for (group, _) in
            (self.groups.iter_mut().zip(&self.reached)).filter(|(_, reached)| **reached)
        {
            step(group, &mut self.shared)?;
        }
        Ok(())
    }

    /// Let only the reached groups' own signals see what the engine does next.
    fn activate_reached(&mut self) {
        let reached = &self.reached;
        self.shared
            .market_data
            .signal_graph
            .activate_event_scopes(|scope| reached[scope]);
    }

    /// When `group` next runs with no packet or clock tick of its own, given
    /// the next packet only its simulators see.
    fn group_wakeup_ns(&self, group: usize, private_ns: Option<Timestamp>) -> Option<Timestamp> {
        let wakeup_ns = self.groups[group]
            .next_wakeup_ns(&self.settlements)
            .into_iter()
            .chain(private_ns)
            .min();
        if self.groups.len() == 1 {
            return wakeup_ns;
        }
        // One the group has already run must not hide its peers' next.
        wakeup_ns.filter(|&at| self.last_deadline_ns[group].is_none_or(|last| at > last))
    }

    fn run_time_clock(&mut self, tick: &ClockTick) -> Result<()> {
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.shared.profile.enabled());
        let timestamp = tick.timestamp_ns;
        self.for_reached(|group, shared| {
            group.begin_event(shared, timestamp);
            Ok(())
        })?;
        self.activate_reached();
        let notifications = self
            .shared
            .market_data
            .on_time_clock(timestamp, &tick.time_clock_intervals_ns);
        self.for_reached(|group, shared| group.run_time_clock(shared, tick, &notifications))?;
        self.activate_reached();
        self.shared.market_data.on_time_clock_cleanup();
        self.finish_event(timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.shared.profile.strategy_time_clock, strategy_start);
        Ok(())
    }

    fn run_market_data(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.shared.profile.enabled());
        let timestamp = packet.timestamp();
        if self.feed_silence.has_ended(&packet) {
            return Ok(());
        }
        let released = self
            .feed_silence
            .heard(&mut self.shared.market_data, &packet);
        self.for_reached(|group, shared| {
            group.begin_event(shared, timestamp);
            if released {
                group.end_quiet();
            }
            Ok(())
        })?;
        let trigger = ReplayTrigger::from_packet(&packet);
        self.activate_reached();
        // The engine appends updates. Retain capacity, but never carry
        // notifications into a later packet, including across warmup.
        let mut notifications = std::mem::take(&mut self.packet_notifications);
        notifications.clear();
        self.shared
            .market_data
            .on_packet_signal_notifications_into(packet, &mut notifications);
        self.for_reached(|group, shared| {
            group.run_market_data(shared, timestamp, &trigger, &notifications)
        })?;
        self.packet_notifications = notifications;
        self.activate_reached();
        self.finish_event(timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(
            &mut self.shared.profile.strategy_market_data,
            strategy_start,
        );
        Ok(())
    }

    fn finish_event(&mut self, timestamp: Timestamp) -> Result<()> {
        self.shared.market_data.on_after_packet();
        self.for_reached(|group, shared| {
            group.finish_event(shared, timestamp);
            Ok(())
        })
    }

    /// Settle all cases against the same pre-cycle marks, then run the
    /// shared deadline cycle just as each case would run alone.
    fn run_deadline_cycles(&mut self, timestamp: Timestamp) -> Result<()> {
        for (last, reached) in self.last_deadline_ns.iter_mut().zip(&self.reached) {
            if *reached {
                *last = Some(timestamp);
            }
        }
        self.for_reached(|group, shared| {
            group.begin_deadline(shared, timestamp);
            Ok(())
        })?;
        let mut released = self
            .feed_silence
            .release_on_snapshot(&mut self.shared.market_data, timestamp);
        // A matured feed no longer holds the cases that read it.
        released.extend(
            self.feed_silence
                .end_matured(&mut self.shared.market_data, timestamp),
        );
        for group in &mut self.groups {
            if group.reads_any(&released) {
                group.end_quiet();
            }
        }
        if timestamp < self.shared.start_ns {
            // Nothing runs for a release before the strategy starts.
            released.clear();
        }
        let held = self
            .feed_silence
            .hold_silent(&mut self.shared.market_data, timestamp);
        self.for_reached(|group, shared| group.hold_silent_feeds(shared, timestamp, &held))?;
        let wakeup = DeadlineWakeup {
            timestamp,
            settled: self.settlements.remove(&timestamp),
            released,
        };
        for (group, reached) in self.groups.iter_mut().zip(&mut self.reached) {
            *reached = *reached && group.prepare_deadline(&mut self.shared, &wakeup)?;
        }
        if !self.reached.contains(&true) {
            return Ok(());
        }
        self.activate_reached();
        let notifications = self.shared.market_data.set_now_ns(timestamp);
        self.for_reached(|group, shared| group.run_deadline(shared, &wakeup, &notifications))
    }

    fn set_case_deadline(&mut self, deadline: Option<Timestamp>) {
        // A settlement wakes every case, including those without a strategy deadline.
        let deadline = deadline.filter(|at| !self.settlements.contains_key(at));
        for group in &mut self.groups {
            group.set_case_deadline(deadline, &self.feed_silence);
        }
    }
}

impl LookaheadReplayHandler for MultiSimulationReplayHandler {
    fn begin_event(&mut self, event: ReplayEvent<'_>) {
        if self.groups.len() == 1 {
            self.reached[0] = true;
            return;
        }
        match event {
            ReplayEvent::Packet(packet) => {
                let feed = self.shared.market_data.feeds.index_of(packet.instrument());
                for (reached, (feeds, _)) in self.reached.iter_mut().zip(&self.takes) {
                    *reached = feed.is_some_and(|feed| feeds[feed.get()]);
                }
            }
            ReplayEvent::Clock(tick) => {
                for (reached, (_, intervals_ns)) in self.reached.iter_mut().zip(&self.takes) {
                    *reached = (tick.time_clock_intervals_ns.iter())
                        .any(|interval_ns| intervals_ns.contains(interval_ns));
                }
            }
            ReplayEvent::Deadline(timestamp, private_ns) => {
                for group in 0..self.groups.len() {
                    let private_ns = private_ns.get(group).copied().flatten();
                    self.reached[group] = self
                        .group_wakeup_ns(group, private_ns)
                        .is_some_and(|at| at <= timestamp)
                        || self.feed_silence.is_due(timestamp, |instrument| {
                            self.groups[group].reads_any(std::slice::from_ref(instrument))
                        });
                }
            }
        }
    }

    fn select(&mut self, group: usize) -> bool {
        self.selected = group;
        self.reached[group]
    }

    fn on_simulator_market_data_packet(
        &mut self,
        timeline: SimulatorTimeline,
        packet: &MarketDataPacket,
    ) {
        self.groups[self.selected].replay_to_venues(&mut self.shared, Some(timeline), packet);
    }

    fn advance_simulator_to(&mut self, timeline: SimulatorTimeline, timestamp: Timestamp) {
        self.groups[self.selected].advance_simulator_to(&mut self.shared, timeline, timestamp);
    }

    fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
        self.groups[self.selected].poll_simulator_until(&mut self.shared, context, timestamp)
    }

    fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }
        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.shared.profile.enabled());
        self.run_time_clock(&tick)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.shared.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.shared.profile.enabled());
        self.run_market_data(packet)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.shared.profile.market_data_packets, packet_start);
        Ok(())
    }

    fn next_wakeup_ns(&self, private_ns: &[Option<Timestamp>]) -> Option<Timestamp> {
        (0..self.groups.len())
            .filter_map(|group| {
                self.group_wakeup_ns(group, private_ns.get(group).copied().flatten())
            })
            .chain(self.feed_silence.next_check_ns())
            .min()
    }

    fn set_case_deadline(&mut self, deadline: Option<Timestamp>) {
        MultiSimulationReplayHandler::set_case_deadline(self, deadline);
    }

    fn on_public_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        // Some reached groups may have only simulator work, which `reached`
        // must still say once the due ones have run.
        let reached = self.reached.clone();
        self.run_deadline_cycles(timestamp)?;
        self.reached = reached;
        Ok(())
    }
}

impl EventLoopHandler for MultiSimulationReplayHandler {
    type Error = anyhow::Error;

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_wakeup_ns(&[])
    }

    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.begin_event(ReplayEvent::Deadline(timestamp, &[]));
        self.set_case_deadline(Some(timestamp));
        self.for_reached(|group, shared| {
            group.run_venues_until(shared, "before deadline", timestamp)
        })?;
        self.on_public_deadline(timestamp)?;
        self.for_reached(|group, shared| {
            group.run_venues_until(shared, "after deadline", timestamp)
        })?;
        self.set_case_deadline(None);
        Ok(())
    }

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }
        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.shared.profile.enabled());
        let timestamp = tick.timestamp_ns;
        self.begin_event(ReplayEvent::Clock(&tick));
        self.for_reached(|group, shared| {
            group.run_venues_until(shared, "before time clock", timestamp)
        })?;
        self.run_time_clock(&tick)?;
        self.for_reached(|group, shared| {
            group.run_venues_until(shared, "after time clock", timestamp)
        })?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.shared.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.shared.profile.enabled());
        let timestamp = packet.timestamp();
        self.begin_event(ReplayEvent::Packet(&packet));
        self.for_reached(|group, shared| {
            group.replay_to_venues(shared, None, &packet);
            group.poll_all_venues(shared, "before packet", timestamp)
        })?;
        self.run_market_data(packet)?;
        self.for_reached(|group, shared| {
            group.run_venues_until(shared, "after packet", timestamp)
        })?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.shared.profile.market_data_packets, packet_start);
        Ok(())
    }
}
