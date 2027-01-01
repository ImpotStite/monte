use crate::MarketDataPacket;
use monte_config::SignalConfig;
use monte_core::Timestamp;
use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventLoopClockConfig {
    time_clock_intervals: Vec<Timestamp>,
    timer_clocks: Vec<TimerClockConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimerClockConfig {
    pub token: usize,
    pub interval_ns: Timestamp,
    /// The earliest time this clock may tick, a tick exactly then included.
    /// `None` starts it with the event loop, first ticking after that start.
    pub start_ns: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClockTick {
    pub timestamp_ns: Timestamp,
    /// The `TimeClock` intervals that fire on this tick, ascending. Clocks
    /// whose grids meet fire together: at 600 ms, both 200 ms and 300 ms.
    pub time_clock_intervals_ns: Vec<Timestamp>,
    pub timer_tokens: Vec<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventLoopRunSummary {
    pub packets_seen: usize,
    pub packets_in_window: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub enum EventLoopConfigError {
    InvalidRange {
        start_ns: Timestamp,
        end_ns: Timestamp,
    },
    /// A `TimeClock` config whose `interval_seconds` the signal itself would
    /// reject, with that error.
    InvalidTimeClock(monte_signals::BuildError),
    InvalidTimerClock {
        token: usize,
        interval_ns: Timestamp,
    },
}

impl fmt::Display for EventLoopConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRange { start_ns, end_ns } => {
                write!(
                    f,
                    "event loop start_ns {start_ns} must be less than end_ns {end_ns}"
                )
            }
            Self::InvalidTimeClock(error) => write!(f, "invalid TimeClock: {error}"),
            Self::InvalidTimerClock { token, interval_ns } => {
                write!(
                    f,
                    "timer clock {token} interval_ns must be positive, got {interval_ns}"
                )
            }
        }
    }
}

impl Error for EventLoopConfigError {}

pub trait EventLoopHandler {
    type Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error>;

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error>;

    /// When the handler next needs to run with no packet or clock tick to run
    /// it, such as a paused strategy's PnL-mark resume or a simulated order
    /// event, or `None`. Replay calls `on_deadline` at it, in time order with
    /// packets and clock ticks; a clock tick at the same time goes first. Live
    /// runtimes schedule their own.
    fn next_deadline_ns(&self) -> Option<Timestamp> {
        None
    }

    fn on_deadline(&mut self, timestamp_ns: Timestamp) -> Result<(), Self::Error> {
        let _ = timestamp_ns;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct VenueEventLoop {
    start_ns: Timestamp,
    end_ns: Timestamp,
    live_start_pending: bool,
    clock_blueprints: EventLoopClockConfig,
    clocks: Vec<ScheduledClock>,
    /// The last deadline replay ran, so a handler that still reports it
    /// afterwards cannot run it again.
    last_deadline_ns: Option<Timestamp>,
}

#[derive(Clone, Debug)]
struct ScheduledClock {
    kind: ScheduledClockKind,
    interval_ns: Timestamp,
    next_timestamp_ns: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScheduledClockKind {
    TimeClock,
    Timer(usize),
}

impl EventLoopClockConfig {
    pub fn from_signal_configs(signals: &[SignalConfig]) -> Result<Self, EventLoopConfigError> {
        let mut intervals = BTreeSet::new();
        for signal in signals {
            if signal.signal_type.as_deref() != Some("TimeClock") {
                continue;
            }
            intervals.insert(time_clock_interval_ns(signal)?);
        }
        Ok(Self {
            time_clock_intervals: intervals.into_iter().collect(),
            timer_clocks: Vec::new(),
        })
    }

    pub fn with_timer_clock(
        mut self,
        token: usize,
        interval_ns: Timestamp,
        start_ns: Option<Timestamp>,
    ) -> Result<Self, EventLoopConfigError> {
        if interval_ns == 0 {
            return Err(EventLoopConfigError::InvalidTimerClock { token, interval_ns });
        }
        self.timer_clocks.push(TimerClockConfig {
            token,
            interval_ns,
            start_ns,
        });
        Ok(self)
    }

    pub fn time_clock_intervals(&self) -> &[Timestamp] {
        &self.time_clock_intervals
    }

    pub fn timer_clocks(&self) -> &[TimerClockConfig] {
        &self.timer_clocks
    }
}

impl ClockTick {
    pub fn is_empty(&self) -> bool {
        !self.has_time_clock() && self.timer_tokens.is_empty()
    }

    /// Whether any `TimeClock` fires on this tick.
    pub fn has_time_clock(&self) -> bool {
        !self.time_clock_intervals_ns.is_empty()
    }
}

impl VenueEventLoop {
    pub fn new(
        start_ns: Timestamp,
        end_ns: Timestamp,
        clock_config: EventLoopClockConfig,
    ) -> Result<Self, EventLoopConfigError> {
        if start_ns >= end_ns {
            return Err(EventLoopConfigError::InvalidRange { start_ns, end_ns });
        }
        Ok(Self {
            start_ns,
            end_ns,
            live_start_pending: false,
            clocks: scheduled_clocks(&clock_config, start_ns),
            clock_blueprints: clock_config,
            last_deadline_ns: None,
        })
    }

    pub fn live(clock_config: EventLoopClockConfig) -> Self {
        Self {
            start_ns: 0,
            end_ns: Timestamp::MAX,
            live_start_pending: true,
            clocks: Vec::new(),
            clock_blueprints: clock_config,
            last_deadline_ns: None,
        }
    }

    pub fn start_ns(&self) -> Timestamp {
        self.start_ns
    }

    pub fn end_ns(&self) -> Timestamp {
        self.end_ns
    }

    pub fn run_replay<I, H>(
        &mut self,
        packets: I,
        handler: &mut H,
    ) -> Result<EventLoopRunSummary, H::Error>
    where
        I: IntoIterator<Item = MarketDataPacket>,
        H: EventLoopHandler,
    {
        let mut summary = EventLoopRunSummary::default();
        let mut iter = packets.into_iter().peekable();
        while let Some(packet) = iter.next() {
            let timestamp = packet.timestamp();
            if timestamp >= self.end_ns {
                break;
            }

            self.emit_clocks_before(timestamp, false, handler)?;
            summary.record_packet(timestamp, self.start_ns);
            handler.on_market_data_packet(packet)?;

            while iter
                .peek()
                .is_some_and(|next| next.timestamp() == timestamp)
            {
                let packet = iter.next().expect("peeked packet is present");
                summary.record_packet(timestamp, self.start_ns);
                handler.on_market_data_packet(packet)?;
            }
            self.emit_clocks_before(timestamp, true, handler)?;
        }

        self.emit_clocks_before(self.end_ns, false, handler)?;
        Ok(summary)
    }

    /// Applies a live packet, received at `received_ns`. The first one starts
    /// the clocks. It fires none: live clocks fire on the wall clock through
    /// `process_live_clock`, once no packet is waiting.
    pub fn process_live_packet<H>(
        &mut self,
        packet: MarketDataPacket,
        received_ns: Timestamp,
        handler: &mut H,
    ) -> Result<EventLoopRunSummary, H::Error>
    where
        H: EventLoopHandler,
    {
        self.ensure_live_started(received_ns);
        if received_ns >= self.end_ns {
            return Ok(EventLoopRunSummary::default());
        }

        let mut summary = EventLoopRunSummary::default();
        summary.record_packet(received_ns, self.start_ns);
        handler.on_market_data_packet(packet)?;
        Ok(summary)
    }

    /// When the next live clock tick is scheduled, or `None` before the first
    /// packet has started the clocks.
    pub fn next_live_clock_ns(&self) -> Option<Timestamp> {
        if self.live_start_pending {
            return None;
        }
        self.next_clock_timestamp_before(self.end_ns, false)
    }

    /// Fires the earliest live clock tick scheduled at or before `now_ns`, if
    /// any, and says whether it did. One tick per call, so the caller can take
    /// any packet that arrived in the meantime before the next.
    pub fn process_live_clock<H>(
        &mut self,
        now_ns: Timestamp,
        handler: &mut H,
    ) -> Result<bool, H::Error>
    where
        H: EventLoopHandler,
    {
        if self.live_start_pending {
            return Ok(false);
        }
        let Some(timestamp_ns) = self.next_clock_timestamp_before(now_ns, true) else {
            return Ok(false);
        };
        let tick = self.advance_clocks_at(timestamp_ns);
        if !tick.is_empty() {
            handler.on_clock_tick(tick)?;
        }
        Ok(true)
    }

    pub fn emit_clocks_before<H>(
        &mut self,
        cutoff_ns: Timestamp,
        include_cutoff: bool,
        handler: &mut H,
    ) -> Result<(), H::Error>
    where
        H: EventLoopHandler,
    {
        loop {
            let clock_ns = self.next_clock_timestamp_before(cutoff_ns, include_cutoff);
            let deadline_ns = handler.next_deadline_ns().filter(|&deadline_ns| {
                deadline_ns < self.end_ns
                    && self.last_deadline_ns.is_none_or(|last| deadline_ns > last)
                    && if include_cutoff {
                        deadline_ns <= cutoff_ns
                    } else {
                        deadline_ns < cutoff_ns
                    }
            });
            // A clock tick at a deadline goes first: its cycle may already do
            // what the deadline is for.
            match deadline_ns.filter(|&deadline| clock_ns.is_none_or(|clock| deadline < clock)) {
                Some(deadline_ns) => {
                    self.last_deadline_ns = Some(deadline_ns);
                    handler.on_deadline(deadline_ns)?;
                }
                None => {
                    let Some(clock_ns) = clock_ns else {
                        return Ok(());
                    };
                    let tick = self.advance_clocks_at(clock_ns);
                    if !tick.is_empty() {
                        handler.on_clock_tick(tick)?;
                    }
                }
            }
        }
    }

    fn ensure_live_started(&mut self, timestamp_ns: Timestamp) {
        if !self.live_start_pending {
            return;
        }
        self.start_ns = timestamp_ns;
        self.clocks = scheduled_clocks(&self.clock_blueprints, timestamp_ns);
        self.live_start_pending = false;
    }

    fn next_clock_timestamp_before(
        &self,
        cutoff_ns: Timestamp,
        include_cutoff: bool,
    ) -> Option<Timestamp> {
        self.clocks
            .iter()
            .map(|clock| clock.next_timestamp_ns)
            .filter(|timestamp_ns| *timestamp_ns < self.end_ns)
            .filter(|timestamp_ns| {
                if include_cutoff {
                    *timestamp_ns <= cutoff_ns
                } else {
                    *timestamp_ns < cutoff_ns
                }
            })
            .min()
    }

    fn advance_clocks_at(&mut self, timestamp_ns: Timestamp) -> ClockTick {
        let mut time_clock_intervals_ns = Vec::new();
        let mut timer_tokens = Vec::new();
        for clock in &mut self.clocks {
            if clock.next_timestamp_ns != timestamp_ns {
                continue;
            }
            match clock.kind {
                ScheduledClockKind::TimeClock => time_clock_intervals_ns.push(clock.interval_ns),
                ScheduledClockKind::Timer(token) => timer_tokens.push(token),
            }
            clock.next_timestamp_ns = clock.next_timestamp_ns.saturating_add(clock.interval_ns);
        }
        ClockTick {
            timestamp_ns,
            time_clock_intervals_ns,
            timer_tokens,
        }
    }
}

impl EventLoopRunSummary {
    fn record_packet(&mut self, timestamp_ns: Timestamp, start_ns: Timestamp) {
        self.packets_seen += 1;
        if timestamp_ns >= start_ns {
            self.packets_in_window += 1;
        }
    }
}

fn scheduled_clocks(config: &EventLoopClockConfig, start_ns: Timestamp) -> Vec<ScheduledClock> {
    config
        .time_clock_intervals
        .iter()
        .map(|interval_ns| ScheduledClock {
            kind: ScheduledClockKind::TimeClock,
            interval_ns: *interval_ns,
            next_timestamp_ns: first_clock_tick_after(start_ns, *interval_ns),
        })
        .chain(config.timer_clocks.iter().map(|clock| {
            ScheduledClock {
                kind: ScheduledClockKind::Timer(clock.token),
                interval_ns: clock.interval_ns,
                next_timestamp_ns: match clock.start_ns {
                    Some(clock_start_ns) => clock_start_ns
                        .checked_next_multiple_of(clock.interval_ns)
                        .unwrap_or(Timestamp::MAX),
                    None => first_clock_tick_after(start_ns, clock.interval_ns),
                },
            }
        }))
        .collect()
}

pub fn first_clock_tick_after(start_ns: Timestamp, interval_ns: Timestamp) -> Timestamp {
    let remainder = start_ns % interval_ns;
    if remainder == 0 {
        start_ns.saturating_add(interval_ns)
    } else {
        start_ns.saturating_add(interval_ns - remainder)
    }
}

fn time_clock_interval_ns(signal: &SignalConfig) -> Result<Timestamp, EventLoopConfigError> {
    monte_signals::time_clock_interval_ns(signal).map_err(EventLoopConfigError::InvalidTimeClock)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MarketDataPacket, MarketDataUpdate};
    use monte_config::SignalConfig;
    use monte_core::{Side, SignalId};
    use monte_feed::TradeUpdate;
    use serde_json::{Map, Value};

    #[derive(Default)]
    struct RecordingHandler {
        events: Vec<String>,
    }

    impl EventLoopHandler for RecordingHandler {
        type Error = std::convert::Infallible;

        fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
            self.events.push(format!(
                "clock:{}:{}:{:?}",
                tick.timestamp_ns,
                tick.has_time_clock(),
                tick.timer_tokens
            ));
            Ok(())
        }

        fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
            self.events.push(format!("packet:{}", packet.timestamp()));
            Ok(())
        }
    }

    #[test]
    fn first_clock_tick_is_strictly_after_start() {
        assert_eq!(first_clock_tick_after(1_000, 1_000), 2_000);
        assert_eq!(first_clock_tick_after(1_050, 100), 1_100);
    }

    /// A timer clock with its own start ticks at that start, after the packets
    /// there. One without, like a `TimeClock`, first ticks after the loop's.
    #[test]
    fn a_timer_clock_ticks_at_its_own_start() {
        let config = EventLoopClockConfig::default()
            .with_timer_clock(1, 1_000, Some(2_000))
            .and_then(|config| config.with_timer_clock(2, 1_000, Some(2_001)))
            .and_then(|config| config.with_timer_clock(3, 2_000, None))
            .unwrap();
        let mut event_loop = VenueEventLoop::new(2_000, 4_000, config).unwrap();
        let mut handler = RecordingHandler::default();

        event_loop
            .run_replay(vec![trade_packet(2_000)], &mut handler)
            .unwrap();

        assert_eq!(
            handler.events,
            vec![
                "packet:2000",
                "clock:2000:false:[1]",
                "clock:3000:false:[1, 2]",
            ]
        );
    }

    #[test]
    fn replay_groups_equal_timestamp_packets_before_cutoff_clock_tick() {
        let config = EventLoopClockConfig::default()
            .with_timer_clock(7, 1_000, Some(1))
            .unwrap();
        let mut event_loop = VenueEventLoop::new(0, 4_000, config).unwrap();
        let packets = vec![
            trade_packet(1_000),
            trade_packet(1_000),
            trade_packet(2_000),
        ];
        let mut handler = RecordingHandler::default();

        event_loop.run_replay(packets, &mut handler).unwrap();

        assert_eq!(
            handler.events,
            vec![
                "packet:1000",
                "packet:1000",
                "clock:1000:false:[7]",
                "packet:2000",
                "clock:2000:false:[7]",
                "clock:3000:false:[7]",
            ]
        );
    }

    /// Live packets fire no clocks. The first starts them on the grid after
    /// its receive time, and each `process_live_clock` call fires the
    /// earliest tick due by then, one at a time.
    #[test]
    fn live_clocks_fire_on_the_wall_clock_one_tick_at_a_time() {
        let config = EventLoopClockConfig::default()
            .with_timer_clock(7, 1_000, None)
            .unwrap();
        let mut event_loop = VenueEventLoop::live(config);
        let mut handler = RecordingHandler::default();

        assert_eq!(event_loop.next_live_clock_ns(), None);
        assert!(!event_loop.process_live_clock(5_000, &mut handler).unwrap());

        event_loop
            .process_live_packet(trade_packet(50_000), 1_500, &mut handler)
            .unwrap();
        assert_eq!(event_loop.next_live_clock_ns(), Some(2_000));
        assert!(!event_loop.process_live_clock(1_999, &mut handler).unwrap());

        event_loop
            .process_live_packet(trade_packet(10_000), 3_500, &mut handler)
            .unwrap();
        assert!(event_loop.process_live_clock(3_500, &mut handler).unwrap());
        assert!(event_loop.process_live_clock(3_500, &mut handler).unwrap());
        assert!(!event_loop.process_live_clock(3_500, &mut handler).unwrap());
        assert_eq!(event_loop.next_live_clock_ns(), Some(4_000));

        assert_eq!(
            handler.events,
            vec![
                "packet:50000",
                "packet:10000",
                "clock:2000:false:[7]",
                "clock:3000:false:[7]",
            ]
        );
    }

    #[test]
    fn time_clock_intervals_are_parsed_and_deduplicated() {
        let signals = vec![
            time_clock_signal("TimeClock:a", 0.1),
            time_clock_signal("TimeClock:b", 0.1),
            time_clock_signal("TimeClock:c", 1.0),
        ];

        let config = EventLoopClockConfig::from_signal_configs(&signals).unwrap();

        assert_eq!(config.time_clock_intervals(), &[100_000_000, 1_000_000_000]);
    }

    /// Clocks of 200 ms and 300 ms tick on the union of their grids, and
    /// each tick names only the intervals that fire on it, both at 600 ms.
    #[test]
    fn a_tick_names_the_time_clock_intervals_that_fire_on_it() {
        let config = EventLoopClockConfig::from_signal_configs(&[
            time_clock_signal("TimeClock:200ms", 0.2),
            time_clock_signal("TimeClock:300ms", 0.3),
        ])
        .unwrap();
        let mut event_loop = VenueEventLoop::new(0, 1_300_000_000, config).unwrap();
        let mut ticks = Vec::new();
        struct Ticks<'a>(&'a mut Vec<(Timestamp, Vec<Timestamp>)>);
        impl EventLoopHandler for Ticks<'_> {
            type Error = std::convert::Infallible;
            fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
                self.0
                    .push((tick.timestamp_ns, tick.time_clock_intervals_ns));
                Ok(())
            }
            fn on_market_data_packet(&mut self, _: MarketDataPacket) -> Result<(), Self::Error> {
                Ok(())
            }
        }

        event_loop
            .run_replay(Vec::new(), &mut Ticks(&mut ticks))
            .unwrap();

        const A: Timestamp = 200_000_000;
        const B: Timestamp = 300_000_000;
        assert_eq!(
            ticks,
            vec![
                (200_000_000, vec![A]),
                (300_000_000, vec![B]),
                (400_000_000, vec![A]),
                (600_000_000, vec![A, B]),
                (800_000_000, vec![A]),
                (900_000_000, vec![B]),
                (1_000_000_000, vec![A]),
                (1_200_000_000, vec![A, B]),
            ]
        );
    }

    /// Replay runs a handler's deadlines in time order with packets and clock
    /// ticks, a tick at the same time first, and never runs one deadline
    /// twice even while the handler still reports it.
    #[test]
    fn replay_runs_deadlines_in_time_order_once_each() {
        struct Deadlines {
            pending: Vec<Timestamp>,
            events: Vec<String>,
        }
        impl EventLoopHandler for Deadlines {
            type Error = std::convert::Infallible;
            fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
                self.events.push(format!("clock:{}", tick.timestamp_ns));
                Ok(())
            }
            fn on_market_data_packet(
                &mut self,
                packet: MarketDataPacket,
            ) -> Result<(), Self::Error> {
                self.events.push(format!("packet:{}", packet.timestamp()));
                Ok(())
            }
            fn next_deadline_ns(&self) -> Option<Timestamp> {
                self.pending.iter().copied().min()
            }
            fn on_deadline(&mut self, timestamp_ns: Timestamp) -> Result<(), Self::Error> {
                self.events.push(format!("deadline:{timestamp_ns}"));
                // 3_000 stays reported after it runs.
                self.pending
                    .retain(|&pending| pending != timestamp_ns || pending == 3_000);
                Ok(())
            }
        }
        let config = EventLoopClockConfig::default()
            .with_timer_clock(7, 2_000, None)
            .unwrap();
        let mut event_loop = VenueEventLoop::new(0, 6_000, config).unwrap();
        let mut handler = Deadlines {
            pending: vec![1_500, 2_000, 3_000, 9_000],
            events: Vec::new(),
        };

        event_loop
            .run_replay(vec![trade_packet(2_500)], &mut handler)
            .unwrap();

        assert_eq!(
            handler.events,
            vec![
                "deadline:1500",
                "clock:2000",
                "deadline:2000",
                "packet:2500",
                "deadline:3000",
                "clock:4000",
            ]
        );
    }

    fn trade_packet(timestamp_ns: Timestamp) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
            "KURU1.MONUSDC",
            TradeUpdate::new(timestamp_ns, Side::Buy, 10.0, 1.0),
        )])
    }

    fn time_clock_signal(id: &str, interval_seconds: f64) -> SignalConfig {
        let mut params = Map::new();
        params.insert("interval_seconds".to_owned(), Value::from(interval_seconds));
        SignalConfig {
            id: Some(SignalId::from(id)),
            signal_type: Some("TimeClock".to_owned()),
            params,
        }
    }
}
