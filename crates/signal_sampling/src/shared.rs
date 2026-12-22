use super::*;
use crate::CSV_WRITE_BUFFER_BYTES;
use crate::cli::{OutputBatch, create_output_parent};
use anyhow::{Context, ensure};
use monte_engine::{ClockTick, EventLoopHandler, MarketDataPacket};
use std::io::BufWriter;

/// One replay and clock schedule, with independent engines, samplers and writers.
struct Handlers<'a>(Vec<SampleTableCsvHandler<'a, 'a>>);

impl EventLoopHandler for Handlers<'_> {
    type Error = anyhow::Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        let (last, others) = self.0.split_last_mut().expect("at least one spec");
        for handler in others {
            handler.on_clock_tick(tick.clone())?;
        }
        last.on_clock_tick(tick)
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        let (last, others) = self.0.split_last_mut().expect("at least one spec");
        for handler in others {
            handler.on_market_data_packet(packet.clone())?;
        }
        last.on_market_data_packet(packet)
    }
}

fn compatible(first: &SignalSamplingConfig, other: &SignalSamplingConfig) -> Result<()> {
    let start = required_timestamp_ns(first.start_ts.as_ref(), "start_ts")?;
    let end = required_timestamp_ns(first.end_ts.as_ref(), "end_ts")?;
    ensure!(
        start == required_timestamp_ns(other.start_ts.as_ref(), "start_ts")?
            && end == required_timestamp_ns(other.end_ts.as_ref(), "end_ts")?
            && init_ns_from_config(first, start)? == init_ns_from_config(other, start)?
            && first.feeds == other.feeds
            && first.feed_settings == other.feed_settings
            && sampling_event_loop_clock_config(first, start)?
                == sampling_event_loop_clock_config(other, start)?,
        "shared sampling requires identical replay times, ordered feeds, feed settings and clock schedules"
    );
    Ok(())
}

pub(crate) fn write_shared(
    first: SignalSamplingConfig,
    output: PathBuf,
    others: Vec<(PathBuf, PathBuf)>,
    root: Option<PathBuf>,
    registry: &SignalRegistry,
) -> Result<()> {
    let mut configs = vec![(first, output)];
    let validation = registry.validation_registry();
    for (path, dest) in others {
        let json = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        let config = SignalSamplingConfig::from_json_with_registry(&json, &validation)?;
        compatible(&configs[0].0, &config).with_context(|| path.display().to_string())?;
        configs.push((config, dest));
    }
    let batch = OutputBatch::new();
    let mut runs = Vec::new();
    let mut outputs = Vec::new();
    for (config, path) in configs {
        create_output_parent(&path)?;
        let (file, guard) = match batch.create(&path) {
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                bail!(
                    "duplicate sampling destination or existing temporary file for {}",
                    path.display()
                )
            }
            result => result.with_context(|| {
                format!("failed to create temporary file for {}", path.display())
            })?,
        };
        runs.push(HistoricalSignalSamplingRun::new_with_registry(
            config,
            root.clone(),
            registry,
        )?);
        outputs.push((
            BufWriter::with_capacity(CSV_WRITE_BUFFER_BYTES, file),
            guard,
            path,
        ));
    }
    {
        let (first, others) = runs.split_first_mut().expect("at least one spec");
        let mut stream = first
            .replay
            .load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        let cases = std::iter::once((&mut first.market_data, &mut first.signal_sampling)).chain(
            others
                .iter_mut()
                .map(|run| (&mut run.market_data, &mut run.signal_sampling)),
        );
        let mut handlers = Handlers(
            cases
                .zip(&mut outputs)
                .map(
                    |((market_data, signal_sampling), (writer, _, _))| SampleTableCsvHandler {
                        market_data,
                        signal_sampling,
                        writer: Some(writer),
                    },
                )
                .collect(),
        );
        #[cfg(not(feature = "profiling"))]
        first.event_loop.run_replay(&mut stream, &mut handlers)?;
        #[cfg(feature = "profiling")]
        {
            let enabled = handlers.0[0].signal_sampling.profile.enabled();
            let elapsed =
                run_profiled_replay(&mut first.event_loop, &mut stream, &mut handlers, enabled)?;
            // All jobs see the same input. Charge the shared load time once.
            for handler in &mut handlers.0 {
                let profile = &mut handler.signal_sampling.profile;
                profile.packets_loaded = stream.packet_count() as u64;
                profile.updates_loaded = stream.update_count() as u64;
            }
            if enabled {
                handlers.0[0]
                    .signal_sampling
                    .profile
                    .replay_load_total
                    .record(elapsed);
            }
        }
        stream.take_error()?;
    }
    for (run, (writer, _, path)) in runs.iter_mut().zip(&mut outputs) {
        run.signal_sampling.sample_end(&mut run.market_data);
        run.signal_sampling
            .fulfill_remaining_time_lookaheads(&run.market_data);
        run.signal_sampling.write_ready_csv(writer, true)?;
        writer
            .flush()
            .with_context(|| format!("failed to write {}", path.display()))?;
        #[cfg(feature = "profiling")]
        if let Some(summary) = run.profiling_summary() {
            eprintln!(
                "sampling output {} (shared replay timed on first output):\n{summary}",
                path.display()
            );
        }
    }
    runs[0].replay.write_provenance_if_configured()?;
    for (writer, guard, path) in outputs {
        drop(writer);
        guard.persist(&path)?;
    }
    Ok(())
}
