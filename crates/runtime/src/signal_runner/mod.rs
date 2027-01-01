//! Headless signal-runner service (`monte_signal_runner`) for evaluating a
//! `SignalGraph` over live NATS market data and streaming named outputs to
//! external consumers without trading or execution.
//!
//! Downstream extension repos with custom signals can register them on a
//! [`SignalRegistry`] and call [`run_cli`] or [`run_cli_with_extension`] from
//! a thin binary wrapper.

mod cli;
mod feed_health;
mod runner;
mod sink;

use cli::{CliArgs, ResolvedNatsEndpoint};
use feed_health::resolve_subjects;
use monte_config::SignalRunnerConfig;
use monte_core::InstrumentId;
use monte_core::build_info::{ExtensionBuildInfo, startup_line_with_extension};
use monte_engine::EventLoopConfigError;
#[cfg(test)]
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_market_data::live_consume::{NatsClient, NatsMessage};
use monte_signals::{BuildError as SignalGraphBuildError, SignalRegistry};
use std::ffi::c_void;
use std::fmt;
use std::fs;
use std::path::Path;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub use runner::SignalRunner;
pub use sink::{
    LineStreamSignalSink, NatsSignalSink, RuntimeSignalSink, SIGNAL_ENVELOPE_SCHEMA_VERSION,
    SignalEnvelope, SignalOutputValue, SignalSink, StdoutSignalSink,
};

const LIVE_NATS_POLL_TIMEOUT: Duration = Duration::from_millis(100);
const MIN_LIVE_NATS_POLL_TIMEOUT: Duration = Duration::from_millis(1);
const MAX_CONSECUTIVE_BAD_ENVELOPES: u64 = 50;
const MAX_CONSECUTIVE_MESSAGES_BEFORE_CLOCK: u64 = 256;
const SIGINT: i32 = 2;
const SIGTERM: i32 = 15;

static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);

unsafe extern "C" {
    fn signal(signum: i32, handler: extern "C" fn(i32)) -> *mut c_void;
}

extern "C" fn handle_shutdown_signal(_signal: i32) {
    SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
}

fn install_shutdown_signal_handlers() {
    SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
    unsafe {
        signal(SIGINT, handle_shutdown_signal);
        signal(SIGTERM, handle_shutdown_signal);
    }
}

fn shutdown_requested() -> bool {
    SHUTDOWN_REQUESTED.load(Ordering::SeqCst)
}

/// Run the `monte_signal_runner` CLI using the provided [`SignalRegistry`].
///
/// The config is validated against `registry.validation_registry()`, so any
/// custom signal types registered on `registry` are accepted alongside the
/// built-in signals.
pub fn run_cli(args: impl IntoIterator<Item = String>, registry: &SignalRegistry) -> ExitCode {
    monte_core::logging::init();
    print_cli_result(run_with_registry(args, registry, None))
}

/// Run the `monte_signal_runner` CLI with downstream extension build metadata
/// included in the startup version line logged to stderr.
pub fn run_cli_with_extension(
    args: impl IntoIterator<Item = String>,
    registry: &SignalRegistry,
    extension: ExtensionBuildInfo<'_>,
) -> ExitCode {
    monte_core::logging::init();
    print_cli_result(run_with_registry(args, registry, Some(extension)))
}

enum CliOutcome {
    Stdout(String),
    Stderr(String),
}

fn print_cli_result(result: Result<CliOutcome, SignalRunnerError>) -> ExitCode {
    match result {
        Ok(CliOutcome::Stdout(message)) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Ok(CliOutcome::Stderr(message)) => {
            eprintln!("{message}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[derive(Debug)]
pub enum SignalRunnerError {
    Usage(String),
    Io(std::io::Error),
    Config(monte_config::ConfigError),
    Secrets(String),
    SignalGraph(SignalGraphBuildError),
    EventLoop(EventLoopConfigError),
    Live(String),
}

impl fmt::Display for SignalRunnerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(message) => message.fmt(f),
            Self::Io(error) => error.fmt(f),
            Self::Config(error) => error.fmt(f),
            Self::Secrets(message) => message.fmt(f),
            Self::SignalGraph(error) => error.fmt(f),
            Self::EventLoop(error) => error.fmt(f),
            Self::Live(message) => message.fmt(f),
        }
    }
}

impl std::error::Error for SignalRunnerError {}

impl From<std::io::Error> for SignalRunnerError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<monte_config::ConfigError> for SignalRunnerError {
    fn from(error: monte_config::ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<SignalGraphBuildError> for SignalRunnerError {
    fn from(error: SignalGraphBuildError) -> Self {
        Self::SignalGraph(error)
    }
}

impl From<EventLoopConfigError> for SignalRunnerError {
    fn from(error: EventLoopConfigError) -> Self {
        Self::EventLoop(error)
    }
}

fn run_with_registry(
    args: impl IntoIterator<Item = String>,
    registry: &SignalRegistry,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> Result<CliOutcome, SignalRunnerError> {
    let args = CliArgs::parse(args)?;
    if let Some(path) = &args.secrets_env_path {
        crate::secrets_env::load(path).map_err(SignalRunnerError::Secrets)?;
    }

    let config = read_config(&args.config_path, registry)?;
    let configured_subjects = if !args.subjects.is_empty() {
        args.subjects.as_slice()
    } else {
        config.subjects.as_slice()
    };
    let mut runner = SignalRunner::new_with_subjects(&config, registry, configured_subjects)?;
    let resolved = resolve_subjects(
        runner.feed_instruments(),
        config.onchain_blocks,
        &config.feed_overrides,
        configured_subjects,
    )
    .map_err(SignalRunnerError::Usage)?;
    let subjects = resolved.subscribe;

    if args.validate_only {
        return Ok(CliOutcome::Stdout(format!(
            "valid signal runner config: {} group={} outputs={} subjects={}",
            args.config_path.to_string_lossy(),
            config.group,
            config.outputs.len(),
            subjects.join(","),
        )));
    }

    let endpoint = args.resolve_nats()?;
    if args.max_packets == Some(0) || args.max_messages == Some(0) {
        return Ok(CliOutcome::Stdout(format!(
            "signal runner assembled: {} group={} outputs={} subjects={}",
            args.config_path.to_string_lossy(),
            config.group,
            config.outputs.len(),
            subjects.join(","),
        )));
    }

    run_live(&mut runner, &config, &endpoint, &subjects, &args, extension).map(CliOutcome::Stderr)
}

fn read_config(
    path: &Path,
    registry: &SignalRegistry,
) -> Result<SignalRunnerConfig, SignalRunnerError> {
    let input = fs::read_to_string(path)?;
    let validation = registry.validation_registry();
    Ok(SignalRunnerConfig::from_json_with_registry(
        &input,
        &validation,
    )?)
}

fn run_live(
    runner: &mut SignalRunner,
    config: &SignalRunnerConfig,
    endpoint: &ResolvedNatsEndpoint,
    subjects: &[String],
    args: &CliArgs,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> Result<String, SignalRunnerError> {
    install_shutdown_signal_handlers();
    let startup_line =
        startup_line_with_extension("monte_signal_runner", env!("MONTE_GIT_COMMIT"), extension);
    tracing::info!("{startup_line}");
    eprintln!(
        "signal runner group={} outputs={} connecting to {} subscribed to {}",
        config.group,
        config.outputs.len(),
        endpoint.nats_label,
        subjects.join(","),
    );
    let mut client = NatsClient::connect(
        &endpoint.nats_addr,
        &format!("monte-signal-runner-{}", config.group),
        subjects,
    )
    .map_err(|error| SignalRunnerError::Live(format!("{error:#}")))?;
    let mut sink = RuntimeSignalSink::open(&config.sink, &endpoint.nats_addr)?;
    pin_loop_thread(args.pin_cpu)?;

    let options = LiveLoopOptions {
        max_packets: args.max_packets,
        max_messages: args.max_messages,
        status_every_messages: args.status_every_messages,
        busy_poll: args.busy_poll,
    };
    let result = drive_live_loop(runner, &mut client, &mut sink, &options);
    sink.flush();
    result
}

/// Runtime options for [`drive_live_loop`].
#[derive(Clone, Debug, Default)]
pub struct LiveLoopOptions {
    pub max_packets: Option<u64>,
    pub max_messages: Option<u64>,
    pub status_every_messages: u64,
    pub busy_poll: bool,
}

#[derive(Default)]
struct RunnerStats {
    messages: u64,
    packets: u64,
    heartbeats: u64,
    bad_envelopes: u64,
    clock_events: u64,
    emitted: u64,
}

impl RunnerStats {
    fn status_line(&self, group: &str, dropped: u64, unseeded: &[InstrumentId]) -> String {
        let waiting = if unseeded.is_empty() {
            String::new()
        } else {
            let names = unseeded
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",");
            format!(" waiting_for_feeds=[{names}]")
        };
        format!(
            "signal_runner group={group} messages={} packets={} heartbeats={} bad_envelopes={} \
             clock_events={} emitted={} dropped={dropped}{waiting}",
            self.messages,
            self.packets,
            self.heartbeats,
            self.bad_envelopes,
            self.clock_events,
            self.emitted,
        )
    }
}

/// Drive `runner` against a connected [`NatsClient`], emitting outputs into
/// `sink` until shutdown, `max_packets`, `max_messages`, or an unrecoverable
/// transport error.
pub fn drive_live_loop(
    runner: &mut SignalRunner,
    client: &mut NatsClient,
    sink: &mut impl SignalSink,
    options: &LiveLoopOptions,
) -> Result<String, SignalRunnerError> {
    let mut stats = RunnerStats::default();
    let mut consecutive_bad_envelopes: u64 = 0;
    let mut consecutive_messages_since_clock: u64 = 0;
    let mut unexpected_subject_drops: u64 = 0;

    let mut parser = monte_market_data::live_consume::MarketDataParser::default();
    loop {
        if shutdown_requested() {
            return Ok(format!(
                "signal runner shutdown (signal): {}",
                stats.status_line(
                    runner.group(),
                    sink.dropped_count(),
                    &runner.invalid_feeds()
                ),
            ));
        }

        let now = now_timestamp_ns();
        if live_event_due(runner.next_health_event_ns(), now) {
            let emitted = runner.on_health_maintenance(now, sink);
            stats.clock_events += 1;
            stats.emitted += emitted as u64;
            continue;
        }

        if live_event_due(runner.next_clock_event_ns(), now) {
            let run_clock = consecutive_messages_since_clock
                >= MAX_CONSECUTIVE_MESSAGES_BEFORE_CLOCK
                || !client
                    .has_pending_data()
                    .map_err(|error| SignalRunnerError::Live(format!("{error:#}")))?;
            if run_clock {
                let emitted = runner.on_clock_event(now, sink);
                stats.clock_events += 1;
                stats.emitted += emitted as u64;
                consecutive_messages_since_clock = 0;
                continue;
            }
        } else {
            consecutive_messages_since_clock = 0;
        }

        let timeout = live_poll_timeout(runner.next_timed_event_ns(), now);
        let message = match read_next_message(client, timeout, options.busy_poll) {
            Ok(Some(message)) => message,
            Ok(None) => continue,
            Err(_) if shutdown_requested() => {
                return Ok(format!(
                    "signal runner shutdown (signal): {}",
                    stats.status_line(
                        runner.group(),
                        sink.dropped_count(),
                        &runner.invalid_feeds()
                    ),
                ));
            }
            Err(error) => return Err(SignalRunnerError::Live(format!("{error:#}"))),
        };
        let received_ns = now_timestamp_ns();
        stats.messages += 1;
        consecutive_messages_since_clock += 1;

        match parser.parse(&message.payload) {
            Ok(Some(envelope)) => {
                if !runner.accepts_subject(&envelope.meta.instrument, &message.subject) {
                    unexpected_subject_drops += 1;
                    if unexpected_subject_drops.is_power_of_two() {
                        eprintln!(
                            "signal runner ignored envelope for {} on unexpected subject {} \
                             ({unexpected_subject_drops} so far)",
                            envelope.meta.instrument, message.subject,
                        );
                    }
                    consecutive_bad_envelopes = 0;
                } else if runner.has_feed(&envelope.meta.instrument) {
                    stats.packets += u64::from(envelope.packet.is_some());
                    stats.emitted += runner.on_envelope(envelope, received_ns, sink) as u64;
                    consecutive_bad_envelopes = 0;
                } else {
                    consecutive_bad_envelopes = 0;
                }
            }
            Ok(None) => {
                stats.heartbeats += 1;
                consecutive_bad_envelopes = 0;
            }
            Err(error) => {
                stats.bad_envelopes += 1;
                consecutive_bad_envelopes += 1;
                eprintln!(
                    "signal runner failed to parse market data envelope on {}: {error:#}",
                    message.subject,
                );
                if consecutive_bad_envelopes >= MAX_CONSECUTIVE_BAD_ENVELOPES {
                    return Err(SignalRunnerError::Live(format!(
                        "{consecutive_bad_envelopes} consecutive malformed market data envelopes \
                         on {}: {error:#}",
                        message.subject,
                    )));
                }
            }
        }

        if options.status_every_messages > 0
            && stats.messages.is_multiple_of(options.status_every_messages)
        {
            eprintln!(
                "{}",
                stats.status_line(
                    runner.group(),
                    sink.dropped_count(),
                    &runner.invalid_feeds()
                ),
            );
        }

        if options
            .max_packets
            .is_some_and(|max_packets| stats.packets >= max_packets)
        {
            return Ok(format!(
                "signal runner finished (max_packets): {}",
                stats.status_line(
                    runner.group(),
                    sink.dropped_count(),
                    &runner.invalid_feeds()
                ),
            ));
        }

        if options
            .max_messages
            .is_some_and(|max_messages| stats.messages >= max_messages)
        {
            return Ok(format!(
                "signal runner finished (max_messages): {}",
                stats.status_line(
                    runner.group(),
                    sink.dropped_count(),
                    &runner.invalid_feeds()
                ),
            ));
        }
    }
}

fn read_next_message(
    client: &mut NatsClient,
    timeout: Duration,
    busy_poll: bool,
) -> anyhow::Result<Option<NatsMessage>> {
    if busy_poll {
        client.next_message_busy_poll(Instant::now() + timeout)
    } else {
        client.next_message_timeout(timeout)
    }
}

pub(super) fn live_event_due(next_event_ns: Option<u64>, now_ns: u64) -> bool {
    next_event_ns.is_some_and(|next| next <= now_ns)
}

fn live_poll_timeout(next_wakeup_ns: Option<u64>, now_ns: u64) -> Duration {
    next_wakeup_ns.map_or(LIVE_NATS_POLL_TIMEOUT, |next| {
        Duration::from_nanos(next.saturating_sub(now_ns))
            .clamp(MIN_LIVE_NATS_POLL_TIMEOUT, LIVE_NATS_POLL_TIMEOUT)
    })
}

pub(super) fn now_timestamp_ns() -> u64 {
    monte_core::wall_timestamp_ns()
}

fn pin_loop_thread(cpu: Option<usize>) -> Result<(), SignalRunnerError> {
    let Some(cpu) = cpu else {
        return Ok(());
    };
    pin_current_thread(cpu)
        .map_err(|error| SignalRunnerError::Usage(format!("--pin-cpu {cpu}: {error}")))?;
    eprintln!("signal_runner pinned to cpu {cpu}");
    Ok(())
}

#[cfg(target_os = "linux")]
fn pin_current_thread(cpu: usize) -> std::io::Result<()> {
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(std::io::Error::other("CPU number out of range"));
    }
    // SAFETY: `set` is a zeroed `cpu_set_t` that outlives the calls, `cpu` is
    // in range for it, and pid 0 means the calling thread.
    let result = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set)
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_current_thread(_cpu: usize) -> std::io::Result<()> {
    Err(std::io::Error::other(
        "CPU pinning is only supported on Linux",
    ))
}

#[cfg(test)]
mod tests;
