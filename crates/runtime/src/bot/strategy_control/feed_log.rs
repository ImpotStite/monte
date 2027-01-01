//! Logs each change to a feed's validity as a `feed_status` entry, whatever
//! caused it. The messages next to it explain most causes in more detail, but
//! a feed can have several at once and not every cause has a message, so only
//! this says when a feed can be priced against.

use super::log::{StrategyLog, StrategyLogEntry, StrategyLogKind};
use monte_core::Timestamp;
use monte_core::strategy_telemetry::FeedStatusChange;
use monte_engine::MarketDataEngine;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FeedState {
    valid: bool,
    stale: bool,
    gapped: bool,
    crossed: bool,
    unseeded: bool,
}

impl FeedState {
    /// Every feed's state before its first data.
    const INITIAL: Self = Self {
        valid: false,
        stale: false,
        gapped: false,
        crossed: false,
        unseeded: true,
    };

    fn change(self) -> FeedStatusChange {
        FeedStatusChange {
            valid: self.valid,
            problems: [
                (self.stale, "stale"),
                (self.gapped, "gapped"),
                (self.crossed, "crossed"),
                (self.unseeded, "unseeded"),
            ]
            .into_iter()
            .filter(|(holds, _)| *holds)
            .map(|(_, problem)| problem.to_owned())
            .collect(),
        }
    }
}

/// Every feed's state as last logged, by feed index.
#[derive(Debug, Default)]
pub(crate) struct FeedLog {
    logged: Vec<FeedState>,
}

impl FeedLog {
    /// Log the feeds whose state changed since the last call. Runs for every
    /// message, so it allocates only when one did.
    pub(crate) fn log_changes(
        &mut self,
        market_data: &MarketDataEngine,
        strategy_log: &mut StrategyLog,
        now: Timestamp,
    ) {
        strategy_log.publish(self.changes(market_data, now));
    }

    fn changes(&mut self, market_data: &MarketDataEngine, now: Timestamp) -> Vec<StrategyLogEntry> {
        let feeds = &market_data.feeds;
        self.logged.resize(feeds.len(), FeedState::INITIAL);
        let mut entries = Vec::new();
        for (index, logged) in feeds.indices().zip(&mut self.logged) {
            let feed = feeds.at(index);
            let state = FeedState {
                valid: feeds.is_valid_at(index),
                stale: feeds.is_stale_at(index),
                gapped: feeds.is_gapped_at(index),
                crossed: feed.is_crossed(),
                unseeded: !feed.is_valid(),
            };
            if state == *logged {
                continue;
            }
            *logged = state;
            entries.push(StrategyLogEntry {
                instrument: Some(feed.instrument().to_string()),
                feed_status: Some(state.change()),
                ..StrategyLogEntry::new(now, StrategyLogKind::FeedStatus)
            });
        }
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::InstrumentId;
    use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
    use monte_feed::FeedBookLevel;
    use monte_signals::{SignalGraph, SignalRegistry};

    const FEED: &str = "OKX.XAUUSDTP";

    fn book(engine: &mut MarketDataEngine, timestamp: u64, bid: f64, ask: f64) {
        let level = |price| vec![FeedBookLevel::aggregate(price, 1.0)];
        engine.on_packet(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(timestamp, InstrumentId::from(FEED), level(bid), level(ask)),
        )));
    }

    /// The statuses logged since the last call, as `(valid, problems)`.
    fn statuses(log: &mut FeedLog, engine: &MarketDataEngine) -> Vec<(bool, String)> {
        log.changes(engine, 1)
            .into_iter()
            .map(|entry| {
                assert_eq!(entry.instrument.as_deref(), Some(FEED));
                let status = entry.feed_status.unwrap();
                (status.valid, status.problems.join(","))
            })
            .collect()
    }

    /// A feed with two problems is valid only once both have ended, and says
    /// which is left in between.
    #[test]
    fn logs_every_change_to_a_feed_once() {
        let instrument = InstrumentId::from(FEED);
        let graph = SignalGraph::from_configs(&[], &SignalRegistry::default()).unwrap();
        let mut engine = MarketDataEngine::new(graph, [instrument.clone()]);
        let mut log = FeedLog::default();
        assert_eq!(statuses(&mut log, &engine), []);

        book(&mut engine, 1, 99.0, 101.0);
        assert_eq!(statuses(&mut log, &engine), [(true, String::new())]);
        assert_eq!(statuses(&mut log, &engine), []);

        engine.set_feed_stale(&instrument, true);
        assert_eq!(statuses(&mut log, &engine), [(false, "stale".to_owned())]);
        engine.set_feed_gapped(&instrument, true);
        assert_eq!(
            statuses(&mut log, &engine),
            [(false, "stale,gapped".to_owned())]
        );
        engine.set_feed_stale(&instrument, false);
        assert_eq!(statuses(&mut log, &engine), [(false, "gapped".to_owned())]);
        engine.set_feed_gapped(&instrument, false);
        assert_eq!(statuses(&mut log, &engine), [(true, String::new())]);

        book(&mut engine, 2, 102.0, 101.0);
        assert_eq!(statuses(&mut log, &engine), [(false, "crossed".to_owned())]);
    }
}
