#[cfg(feature = "profiling")]
use crate::profile::profiling_enabled_from_env;
use crate::{
    process::{
        SampleSink, SampleTableHandler, SignalSamplingProcess, sampling_event_loop_clock_config,
    },
    util::{
        feed_instruments_from_config, feed_sources_from_settings, init_ns_from_config,
        required_timestamp_ns,
    },
};
use anyhow::{Result, bail};
use monte_config::SignalSamplingConfig;
use monte_core::Timestamp;
use monte_engine::{MarketDataEngine, VenueEventLoop};
use monte_market_data::replay::{
    CONTINUOUS_REPLAY_WINDOW_NS, HistoricalMarketDataReader, HistoricalReplayRun,
};
use monte_signals::SignalRegistry;
use std::path::PathBuf;
#[cfg(feature = "profiling")]
use std::time::Instant;

#[path = "shared.rs"]
pub(crate) mod shared;

pub(crate) struct HistoricalSignalSamplingRun {
    replay: HistoricalReplayRun,
    event_loop: VenueEventLoop,
    market_data: MarketDataEngine,
    signal_sampling: SignalSamplingProcess,
}
impl HistoricalSignalSamplingRun {
    #[cfg(test)]
    pub(crate) fn new(
        config: SignalSamplingConfig,
        market_data_root: Option<PathBuf>,
    ) -> Result<Self> {
        Self::new_with_registry(config, market_data_root, &SignalRegistry::with_builtins())
    }

    pub(crate) fn new_with_registry(
        config: SignalSamplingConfig,
        market_data_root: Option<PathBuf>,
        registry: &SignalRegistry,
    ) -> Result<Self> {
        let start_ns = required_timestamp_ns(config.start_ts.as_ref(), "start_ts")?;
        let end_ns = required_timestamp_ns(config.end_ts.as_ref(), "end_ts")?;
        let init_ns = init_ns_from_config(&config, start_ns)?;
        if init_ns > start_ns {
            bail!("init_ts must be <= start_ts");
        }
        if start_ns >= end_ns {
            bail!("start_ts must be < end_ts");
        }

        let instruments = feed_instruments_from_config(&config)?;
        #[cfg(feature = "profiling")]
        let profiling_enabled = profiling_enabled_from_env();
        let mut market_data =
            MarketDataEngine::from_signal_configs(&config.signals, instruments.clone(), registry)?;
        // A sampling spec carries feed_settings like a strategy does, so a sample
        // runs with the same book depth and feed policies as simulation and live.
        market_data.apply_feed_settings(&config.feed_settings);
        market_data.check_book_reach()?;
        #[cfg(feature = "profiling")]
        market_data.set_profiling_enabled(profiling_enabled);
        let mut signal_sampling = SignalSamplingProcess::new(&config, start_ns, end_ns)?;
        signal_sampling.resolve_signal_indices(&market_data)?;
        // The graph builds a notification for every changed signal it emits, so
        // emit only the ones a sampler or lookahead reads.
        let mut filter = Some(
            market_data
                .signal_graph
                .notification_filter(signal_sampling.notification_signals()),
        );
        market_data
            .signal_graph
            .swap_notification_filter(&mut filter);
        let clock_config = sampling_event_loop_clock_config(&config, start_ns)?;
        #[cfg(feature = "profiling")]
        let signal_sampling = {
            let mut signal_sampling = signal_sampling;
            signal_sampling.set_profiling_enabled(profiling_enabled);
            signal_sampling
        };
        let replay = HistoricalReplayRun::new(
            HistoricalMarketDataReader::new(market_data_root)?
                .with_feed_sources(feed_sources_from_settings(&config.feed_settings)),
            instruments,
            init_ns,
            end_ns,
        )?;
        #[cfg(feature = "profiling")]
        let replay = {
            let mut replay = replay;
            replay.set_profiling_enabled(profiling_enabled);
            replay
        };
        let event_loop = VenueEventLoop::new(init_ns, end_ns, clock_config)?;

        Ok(Self {
            replay,
            event_loop,
            market_data,
            signal_sampling,
        })
    }

    fn run_sampling_chunked(
        &mut self,
        chunk_ns: Timestamp,
        writer: Option<&mut dyn SampleSink>,
    ) -> Result<()> {
        let mut packets = self.replay.load_continuous_packet_stream(chunk_ns)?;
        let mut handler = SampleTableHandler {
            market_data: &mut self.market_data,
            signal_sampling: &mut self.signal_sampling,
            writer,
        };
        #[cfg(not(feature = "profiling"))]
        self.event_loop.run_replay(&mut packets, &mut handler)?;
        #[cfg(feature = "profiling")]
        {
            let enabled = handler.signal_sampling.profile.enabled();
            let elapsed =
                run_profiled_replay(&mut self.event_loop, &mut packets, &mut handler, enabled)?;
            let profile = &mut self.signal_sampling.profile;
            if enabled {
                profile.replay_load_total.record(elapsed);
            }
            profile.packets_loaded = packets.packet_count() as u64;
            profile.updates_loaded = packets.update_count() as u64;
        }
        // Iterator exhaustion can mean a deferred read error, not successful completion.
        packets.take_error()?;
        self.signal_sampling.sample_end(&mut self.market_data);
        self.signal_sampling
            .fulfill_remaining_time_lookaheads(&self.market_data);
        self.replay.write_provenance_if_configured()?;
        Ok(())
    }

    pub(crate) fn write_samples(&mut self, writer: &mut dyn SampleSink) -> Result<()> {
        self.run_sampling_chunked(CONTINUOUS_REPLAY_WINDOW_NS, Some(&mut *writer))?;
        // End-of-run finalization leaves unfulfilled event lookaheads blank.
        self.signal_sampling.write_ready(writer, true)?;
        Ok(())
    }

    #[cfg(feature = "profiling")]
    pub(crate) fn profiling_summary(&self) -> Option<String> {
        if !self.market_data.profiling_enabled() {
            return None;
        }
        let mut summary = self.signal_sampling.profile.summary();
        summary.push_str(&self.replay.profiling_summary());
        summary.push_str(&self.market_data.profiling_summary());
        Some(summary)
    }
}

// Loading happens lazily in next(), so time it separately from signal evaluation.
#[cfg(feature = "profiling")]
fn run_profiled_replay(
    event_loop: &mut VenueEventLoop,
    packets: &mut monte_market_data::replay::HistoricalReplayChunkedPacketStream<'_>,
    handler: &mut impl monte_engine::EventLoopHandler<Error = anyhow::Error>,
    enabled: bool,
) -> Result<std::time::Duration> {
    let mut elapsed = std::time::Duration::ZERO;
    let stream = std::iter::from_fn(|| {
        let start = enabled.then(Instant::now);
        let packet = packets.next();
        if let Some(start) = start {
            elapsed += start.elapsed();
        }
        packet
    });
    event_loop.run_replay(stream, handler)?;
    Ok(elapsed)
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
