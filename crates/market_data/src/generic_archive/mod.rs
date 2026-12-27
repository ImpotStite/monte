//! Standalone NATS-to-Avro live envelope archiver (`envelope_archiver`).
//!
//! Subscribes to configured NATS subjects carrying Monte live market-data
//! envelopes, decodes them with [`crate::live_consume`], and writes canonical
//! Avro segments under
//! `MARKET_DATA_ROOT/external/<exchange_lower>/<instrument_lower>/<channel>/YYYY/MM/DD/<start_ns>_<end_ns>.avro`.
//!
//! Segments rotate on UTC-aligned `SEGMENT_SECONDS` windows (default 900 s),
//! finalize cleanly on SIGINT/SIGTERM, announce every finalized segment to
//! `MARKET_DATA_SEGMENT_SPOOL`, and exit with an error if the NATS connection
//! drops or an archive write fails (fail-fast recorder semantics).

use crate::live_consume::NatsClient;
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns};
use anyhow::{Context, Result};
use dotenvy::dotenv;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use writer::EnvelopeArchiveWriters;

pub mod config;
pub(crate) mod writer;

pub use config::{ArchiverConfig, EXTERNAL_ARCHIVE_DIR};
pub use writer::CANONICAL_MARKET_EVENT_SCHEMA;

const IDLE_POLL_TIMEOUT: Duration = Duration::from_millis(200);

/// Run the standalone NATS-to-Avro archiver from environment variables.
pub async fn run_from_env() -> Result<()> {
    dotenv().ok();
    let config = ArchiverConfig::from_env()?;
    crate::archive_lock::claim(&config.archive_dir)?;
    let mut shutdown = ShutdownSignal::new()?;
    let stop = Arc::new(AtomicBool::new(false));
    let worker_stop = Arc::clone(&stop);
    let run_seconds = config.run_seconds;

    let mut worker = tokio::task::spawn_blocking(move || run_archiver_loop(&config, &worker_stop));

    match run_seconds {
        Some(limit) => {
            let deadline = tokio::time::sleep(limit);
            tokio::pin!(deadline);
            tokio::select! {
                worker_res = &mut worker => worker_res.context("envelope_archiver worker panicked")?,
                _ = shutdown.recv() => {
                    stop.store(true, Ordering::Release);
                    worker.await.context("envelope_archiver worker panicked")?
                }
                _ = &mut deadline => {
                    stop.store(true, Ordering::Release);
                    worker.await.context("envelope_archiver worker panicked")?
                }
            }
        }
        None => {
            tokio::select! {
                worker_res = &mut worker => worker_res.context("envelope_archiver worker panicked")?,
                _ = shutdown.recv() => {
                    stop.store(true, Ordering::Release);
                    worker.await.context("envelope_archiver worker panicked")?
                }
            }
        }
    }
}

/// Core blocking NATS-to-Avro archive loop. Exits cleanly when `stop` becomes
/// `true` and exits with an error whenever the NATS connection drops or an
/// archive write/rotation fails.
pub fn run_archiver_loop(config: &ArchiverConfig, stop: &AtomicBool) -> Result<()> {
    config::validate_non_overlapping_subjects(&config.subjects)?;
    let mut client = NatsClient::connect(
        &config.nats_addr,
        "monte-envelope-archiver",
        &config.subjects,
    )
    .context("envelope_archiver failed to connect to NATS")?;
    let mut writers = EnvelopeArchiveWriters::new(
        config.archive_dir.clone(),
        config.segment_duration,
        config.codec,
    );

    let mut last_expiry_check = Instant::now();
    let mut parser = crate::live_consume::MarketDataParser::default();
    let loop_result = loop {
        if stop.load(Ordering::Acquire) {
            break Ok(());
        }
        match client.next_message_timeout(IDLE_POLL_TIMEOUT) {
            Ok(Some(message)) => {
                let wall_now_ns = now_timestamp_ns()?;
                match parser.parse_unscaled(&message.payload) {
                    Ok(Some(parsed)) => {
                        if let Some(packet) = &parsed.packet {
                            match writers.write_packet(&parsed.meta, packet, wall_now_ns) {
                                Ok(()) => {}
                                Err(writer::WritePacketError::InvalidMessage(error)) => {
                                    eprintln!(
                                        "envelope_archiver: skipping invalid envelope on {}: {error:#}",
                                        message.subject
                                    );
                                }
                                Err(writer::WritePacketError::ArchiveIo(error)) => {
                                    break Err(error).with_context(|| {
                                        format!(
                                            "envelope_archiver failed to archive message on {}",
                                            message.subject
                                        )
                                    });
                                }
                            }
                        } else {
                            writers.observe_empty_envelope(&parsed.meta);
                        }
                    }
                    Ok(None) => {
                        // Heartbeat or instrument-list announcement: skip.
                    }
                    Err(error) => {
                        eprintln!(
                            "envelope_archiver: skipping unparseable envelope on {}: {error:#}",
                            message.subject
                        );
                    }
                }
                if last_expiry_check.elapsed() >= IDLE_POLL_TIMEOUT {
                    if let Err(error) = writers.close_expired(wall_now_ns) {
                        break Err(error);
                    }
                    last_expiry_check = Instant::now();
                }
            }
            Ok(None) => {
                let wall_now_ns = now_timestamp_ns()?;
                if let Err(error) = writers.close_expired(wall_now_ns) {
                    break Err(error);
                }
                last_expiry_check = Instant::now();
            }
            Err(error) => {
                // Fail-fast on NATS connection drops or server errors so the
                // service manager restarts the archiver.
                break Err(error).context("envelope_archiver NATS stream ended");
            }
        }
    };

    let close_result = match now_timestamp_ns() {
        Ok(wall_now_ns) => writers.close_all(wall_now_ns),
        Err(error) => Err(error),
    };
    loop_result.and(close_result)
}

#[cfg(test)]
mod tests;
