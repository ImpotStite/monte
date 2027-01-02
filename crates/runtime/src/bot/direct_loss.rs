//! What the live runtime does when a recorder it reads directly goes away, or
//! when it falls too far behind one.
//!
//! Either way messages are missing, and how many is unknown. Falling behind is
//! the strategy's own failure and could repeat, so it shuts down, as one that
//! NATS disconnects for it does. A recorder that goes away is usually back in
//! seconds, and many strategies may read it, so they wait instead.
//!
//! Orders are canceled, and the book and scalars discarded: keeping the old
//! book would be wrong for a venue that sends a whole book only when its
//! recorder subscribes, as a level that vanished meanwhile would stay in it.
//! The feed is then held until its book is known again, also for a strategy
//! that can quote without one. That is for a market known to be empty, and here
//! only the strategy's copy is.

use super::*;
use crate::bot::direct_feed::DirectEvent;
use crate::bot::feed_silence::RestartNeeds;
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{FeedBookLevel, ScalarUpdate};

impl<V: LiveVenue> LiveRuntime<V> {
    /// Act on `event`, returning the cycles it ran. An error is one to shut
    /// down for.
    pub(in crate::bot) fn on_direct_event(
        &mut self,
        event: DirectEvent,
        now: u64,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let now = self.runner.engine.market_data.set_live_now_ns(now);
        let (instruments, reason) = match event {
            DirectEvent::Connected { path } => {
                let message = format!("reading market data directly from {}", path.display());
                println!("live {message}");
                self.strategy_log.info(now, message);
                return Ok(Vec::new());
            }
            DirectEvent::Unavailable { path, error } => {
                self.report_direct_problem(
                    None,
                    DataLostReason::RecorderUnavailable,
                    format!(
                        "cannot read market data directly from {}: {error}; still trying, and \
                         its feeds stay invalid until then",
                        path.display()
                    ),
                    now,
                );
                return Ok(Vec::new());
            }
            DirectEvent::Quiet { path, subject } => {
                self.report_direct_problem(
                    None,
                    DataLostReason::NothingReceived,
                    format!(
                        "nothing has arrived on {subject} since connecting to {}: check that \
                         its recorder records that market, on that channel",
                        path.display()
                    ),
                    now,
                );
                return Ok(Vec::new());
            }
            DirectEvent::Lost {
                path,
                instruments,
                error,
            } => (
                instruments,
                format!("lost its recorder at {} ({error})", path.display()),
            ),
            DirectEvent::Lapped { subject } => {
                return Err(CliError::Live(format!(
                    "fell so far behind the recorder on {subject} that messages were lost"
                )));
            }
        };
        self.restart_feeds(&instruments, &reason, now)
    }

    pub(super) fn report_direct_problem(
        &mut self,
        instrument: Option<&InstrumentId>,
        reason: DataLostReason,
        message: String,
        now: u64,
    ) {
        market_data_lost(instrument.map(InstrumentId::as_str), reason, &message);
        self.strategy_log.error(now, message);
    }

    /// Cancel every open order, then forget what `instruments`' feeds held.
    fn restart_feeds(
        &mut self,
        instruments: &[InstrumentId],
        reason: &str,
        now: u64,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        // Marked before anything runs, so no cycle prices against them.
        for instrument in instruments {
            self.runner
                .engine
                .market_data
                .set_feed_gapped(instrument, true);
            report_feed_hold(
                &FeedHold {
                    instrument: instrument.clone(),
                    reason: DataLostReason::RecorderLost,
                    message: format!(
                        "feed {instrument} {reason}; cancelling open orders and holding until \
                         it has a new book"
                    ),
                    holds: true,
                    trigger: ActionTriggerType::FeedGap,
                },
                "live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now,
            );
        }
        let mut cycles = vec![
            self.runner
                .cancel_all_for_invalid_feed(now, ActionTriggerType::FeedGap)
                .map_err(|error| CliError::Live(format!("{error:?}")))?,
        ];
        for instrument in instruments {
            self.feed_silence.reset_packet_ts(instrument);
            let Some(feed) = self.runner.engine.market_data.feeds.get(instrument) else {
                continue;
            };
            let needs = if feed.seed_on_scalar() {
                RestartNeeds::Scalar
            } else if feed.has_received_book_data() {
                RestartNeeds::Book
            } else {
                RestartNeeds::Message
            };
            self.feed_sequences.restart(instrument, needs);
            // Any of its scalars may have changed unseen, and the next message
            // need not carry them all. Signals keep their own copy of a value,
            // so each is invalidated as its publisher would.
            let mut updates: Vec<_> = feed
                .scalars()
                .iter()
                .filter(|(_, value)| value.is_some())
                .map(|(key, _)| {
                    MarketDataUpdate::scalar_update(ScalarUpdate::new(
                        now,
                        instrument.clone(),
                        key,
                        None,
                    ))
                })
                .collect();
            // A scalar-only feed has no book, and an empty one would keep its
            // scalars from seeding it. Nor may one that has shown no book yet
            // seem to have shown an empty one.
            if needs == RestartNeeds::Book {
                // Even a feed that a level update makes valid again needs the
                // next whole book, for the levels that do not change.
                self.feed_sequences.mark_reseeding(instrument.clone());
                // An empty book is how a recorder says it lost its own, so
                // signals and the simulated venue already know what to make of
                // it.
                updates.push(MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    now,
                    instrument.clone(),
                    Vec::<FeedBookLevel>::new(),
                    Vec::<FeedBookLevel>::new(),
                )));
            }
            if updates.is_empty() {
                continue;
            }
            let mut handler = LiveRuntimeLoopHandler {
                runner: &mut self.runner,
                fill_markouts: &mut self.fill_markouts,
                action_lifecycle_timestamps: ActionLifecycleTimestamps::default(),
                envelope: None,
                cycles: Vec::new(),
                order_event_cycles: Vec::new(),
            };
            self.event_loop
                .process_live_packet(MarketDataPacket::new(updates), now, &mut handler)
                .map_err(|error| CliError::Live(format!("{error:?}")))?;
            let order_event_cycles = handler.order_event_cycles;
            cycles.extend(handler.cycles);
            self.record_order_event_cycles(&order_event_cycles);
            self.packet_order_event_cycles.extend(order_event_cycles);
        }
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }
}
