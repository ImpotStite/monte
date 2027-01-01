use crate::{
    cli::Args,
    delays::Delays,
    filter::{EventTypeMatch, FeedBbo},
    output::{print_packet_boundary, print_replay_update},
    time::{format_timestamp, format_timestamp_pair, timestamp_u64},
    update::update_to_string,
};
use anyhow::{Context, Result, anyhow, bail};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataEngine;
use monte_market_data::replay::{
    CONTINUOUS_REPLAY_WINDOW_NS, HistoricalMarketDataReader, HistoricalReplayRun,
};
use monte_signals::SignalRegistry;

pub(crate) struct FeedReplay {
    args: Args,
    start_ns: Timestamp,
    stop_ns: Timestamp,
    replay: HistoricalReplayRun,
    market_data: MarketDataEngine,
}

impl FeedReplay {
    pub(crate) fn new(args: Args) -> Result<Self> {
        let (start_ns_i64, stop_ns_i64) = args.start_stop_ns()?;
        let start_ns = timestamp_u64(start_ns_i64)?;
        let stop_ns = timestamp_u64(stop_ns_i64)?;
        let instrument = InstrumentId::from(args.instrument.clone());
        let registry = SignalRegistry::new();
        let market_data =
            MarketDataEngine::from_signal_configs(&[], vec![instrument.clone()], &registry)?;
        let mut reader = HistoricalMarketDataReader::new(Some(args.market_data_root.clone()))?;
        if args.delays {
            // Another recorder's messages would show its delays.
            reader = reader.with_fallback_market_data_root(None);
        }
        if let Some(feed_source) = args.feed_source() {
            reader = reader.with_feed_sources(std::collections::BTreeMap::from([(
                instrument.clone(),
                feed_source,
            )]));
        }
        if args.delays {
            (reader.check_own_receive_times(&instrument))
                .context("--delays cannot measure this feed")?;
        }
        let replay = HistoricalReplayRun::new(reader, vec![instrument], start_ns, stop_ns)?;

        Ok(Self {
            args,
            start_ns,
            stop_ns,
            replay,
            market_data,
        })
    }

    pub(crate) fn run(&mut self) -> Result<()> {
        println!(
            "replay instrument={} start={} stop={}",
            self.args.instrument,
            format_timestamp(self.start_ns),
            format_timestamp(self.stop_ns)
        );
        if self.args.delays {
            return self.print_delays();
        }

        let mut printed_packet_index = 0usize;
        let mut in_range_update_count = 0usize;
        for packet in self.replay.load_packet_stream()? {
            let packet_timestamp = packet.timestamp();
            let packet_update_count = packet.len();
            let mut printed_packet_boundary = false;
            let mut printed_update_index = 0usize;
            for update in packet.into_updates() {
                let timestamp = update.timestamp();
                let in_requested_range = timestamp >= self.start_ns && timestamp < self.stop_ns;
                if in_requested_range {
                    in_range_update_count += 1;
                }
                let instrument = update.instrument().clone();
                let update_text = update_to_string(&update);
                let is_trade = update.as_trade_update().is_some();
                let before_bbo = self
                    .market_data
                    .feeds
                    .get(&instrument)
                    .map(FeedBbo::from_feed)
                    .unwrap_or_default();

                self.market_data.on_update(update);
                let feed = self
                    .market_data
                    .feeds
                    .get(&instrument)
                    .ok_or_else(|| anyhow!("missing feed {instrument} after replay update"))?;
                let after_bbo = FeedBbo::from_feed(feed);
                let event_type_match =
                    EventTypeMatch::from_update(is_trade, &before_bbo, &after_bbo);

                if in_requested_range && self.args.event_filter.matches(event_type_match) {
                    if !printed_packet_boundary {
                        print_packet_boundary(
                            printed_packet_index,
                            packet_timestamp,
                            packet_update_count,
                        );
                        printed_packet_index += 1;
                        printed_packet_boundary = true;
                    }
                    print_replay_update(printed_update_index, &update_text, feed);
                    printed_update_index += 1;
                }
            }
            self.market_data.on_before_end_of_packet();
            self.market_data.on_after_packet();
        }

        if in_range_update_count == 0 {
            bail!(
                "no market data found for instrument {} between {} and {} under {}",
                self.args.instrument,
                format_timestamp_pair(self.start_ns),
                format_timestamp_pair(self.stop_ns),
                self.args.market_data_root.display()
            );
        }

        Ok(())
    }

    fn print_delays(&self) -> Result<()> {
        let mut delays = Delays::default();
        let mut packets =
            (self.replay).load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        for packet in packets.by_ref() {
            for update in packet.updates() {
                if (self.start_ns..self.stop_ns).contains(&update.timestamp()) {
                    delays.observe(update);
                }
            }
        }
        packets.take_error()?;
        print!("{}", delays.report()?);
        if let Some(path) = &self.args.latency_csv {
            delays.write_latency_csv(path)?;
            println!(
                "wrote {}: market data delays, standing in for order latency",
                path.display()
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_need_our_own_receive_times() {
        let start = |instrument: &str, root: &str, extra: &[&str]| {
            let root = format!("{}/../../tests/fixtures/{root}", env!("CARGO_MANIFEST_DIR"));
            let args = [
                "--instrument",
                instrument,
                "--market-data-root",
                &root,
                "--date",
                "2026-12-01",
                "--start-time",
                "00:00",
                "--stop-time",
                "00:01",
            ];
            let args = args.iter().chain(extra).map(|&arg| arg.to_owned());
            FeedReplay::new(Args::parse(args).unwrap()).map(drop)
        };
        for (instrument, root, reason) in [
            ("BINANCE.MONUSDTP", "market_data_trds", "Tardis's recording"),
            ("PYTH.METAL.XAUUSD", "market_data", "provider's clock"),
            ("XNAS.DBCMBP1.ANT", "market_data", "provider's clock"),
        ] {
            let error = format!("{:#}", start(instrument, root, &["--delays"]).unwrap_err());
            assert!(error.contains(reason), "{error}");
            start(instrument, root, &[]).unwrap();
        }
        start("LIGHTER.BTCUSDCP", "market_data", &["--delays"]).unwrap();
    }
}
