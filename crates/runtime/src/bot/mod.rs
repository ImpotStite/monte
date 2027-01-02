use crate::{
    DEFAULT_OUTPUT_ROOT, RunOutput, RuntimeBuildError, RuntimePostTradeSink,
    build_kuru_execution_limits, build_kuru_market, build_strategy_engine_starting_at,
    build_strategy_engine_with_prod_strategy_id, kuru2_account_id, open_post_trade_sink,
    process_kuru_market_data_order_fills,
};
use monte_config::ValidationRegistry;
use monte_config::{RuntimeConfig, VenueConfig};
use monte_core::build_info::{ExtensionBuildInfo, startup_line_with_extension};
use monte_core::clock::instant_now;
use monte_core::logging::set_process_field;
use monte_core::{ActionLifecycleTimestamps, InstrumentId, InternalOrderId, VenueOrderId};
#[cfg(test)]
use monte_engine::SourceExchange;
use monte_engine::{
    ClockTick, EventLoopClockConfig, EventLoopHandler, MarketDataEngine, MarketDataPacket,
    VenueEventLoop,
};
use monte_execution::live_wake::{self, LiveWake};
use monte_execution::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, OrderManager,
    OrderRequest, RejectReason, ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle,
    TimedOrderEvent, split_replaces,
};
#[cfg(test)]
use monte_market_data::live_consume::market_data_subject_for_instrument;
#[cfg(test)]
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_market_data::live_consume::{EnvelopeMeta, NatsClient, NatsMessage, ParsedEnvelope};
#[cfg(test)]
use monte_market_data::nats_auth::{parse_nats_url, redact_nats_url};
#[cfg(test)]
use monte_post_trade::ActionType;
use monte_post_trade::{ActionRecord, ActionTriggerType};
use monte_signals::SignalRegistry;
use monte_strategy::{
    StrategyEngine, StrategyEngineCycle, StrategyEngineOrderEventCycle, StrategyMetrics,
    StrategyMode, StrategyRunner, StrategyRunnerError,
};
use monte_venues::events::{DataLostReason, fill_reversed, market_data_lost};
use monte_venues::kuru::v2::{
    Kuru2Gas, Kuru2OrderEntry, cancel_kuru2_resting_at_startup, connect_kuru2_order_entry,
    fetch_kuru2_params,
};
use monte_venues::kuru::{
    GuardedKuruExecutionClient, KuruAsyncExecutionClient, KuruClientError, KuruExecutionClient,
    KuruExecutionVenue, KuruOrderBookParams, KuruRpcTransactionClient,
};
#[cfg(test)]
use monte_venues::kuru::{
    KuruCancelOrderRequest, KuruIocOrderRequest, KuruLimitOrderRequest, KuruOrderEvent,
};
use serde_json::{Value, value::RawValue};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::env;
use std::ffi::c_void;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

mod direct_feed;
mod envelope_timing;
mod feed_overrides;
mod feed_silence;
mod kuru_live;
mod live;
mod live_sim;
mod multi_venue;
mod strategy_control;

use direct_feed::{DirectEvent, DirectFeed, live_subjects};
#[cfg(test)]
use feed_silence::{
    FEED_GAP_HOLD_NS, FRESH_FEED_AGE_NS_BOT as FRESH_FEED_AGE_NS, update_feed_age,
    without_seeded_recorder_snapshots,
};
use feed_silence::{
    FeedSequences, FeedSilence, STALE_FEED_AGE_NS, feed_age_change_to_hold, is_unexpected_snapshot,
    out_of_order_drop_message, unexpected_snapshot_message,
};
#[cfg(test)]
use kuru_live::KuruLiveSafetyVenue;
use live::run_live;
#[cfg(test)]
use live::{CancelRejectPolicy, live_error_after_shutdown_result};

const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(250);
const STRATEGY_STATUS_INTERVAL: Duration = Duration::from_millis(250);
const LIVE_NATS_POLL_TIMEOUT: Duration = Duration::from_millis(100);
/// The shortest wait the live loop asks of the NATS socket: a read timeout
/// cannot be zero, and the kernel rounds a short one up to its tick anyway.
const MIN_LIVE_NATS_POLL_TIMEOUT: Duration = Duration::from_millis(1);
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

/// Run the `monte_bot` CLI using the provided [`SignalRegistry`].
///
/// The runtime and strategy configs are validated against
/// `registry.validation_registry()`, so any custom signal types registered on
/// `registry` are accepted alongside the built-in signals.
pub fn run_cli(args: impl IntoIterator<Item = String>, registry: &SignalRegistry) -> ExitCode {
    run_and_report(args, registry, None)
}

/// Run the `monte_bot` CLI with downstream extension build metadata, included
/// in the startup line printed to stdout and posted to the strategy log.
pub fn run_cli_with_extension(
    args: impl IntoIterator<Item = String>,
    registry: &SignalRegistry,
    extension: ExtensionBuildInfo<'_>,
) -> ExitCode {
    run_and_report(args, registry, Some(extension))
}

fn run_and_report(
    args: impl IntoIterator<Item = String>,
    registry: &SignalRegistry,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> ExitCode {
    monte_core::logging::init();
    let mut runs_strategy = false;
    let result = CliArgs::parse(args).and_then(|args| {
        if let Some(mode) = args.mode.runs_strategy_as() {
            runs_strategy = true;
            set_process_field("execution_mode", mode);
        }
        run_parsed(args, registry, extension)
    });
    match result {
        Ok(message) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            if runs_strategy {
                monte_venues::events::process_failed(&error);
            } else {
                eprintln!("{error}");
            }
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
fn run(args: impl IntoIterator<Item = String>) -> Result<String, CliError> {
    run_with_registry(args, &SignalRegistry::with_builtins(), None)
}

#[cfg(test)]
fn run_with_registry(
    args: impl IntoIterator<Item = String>,
    registry: &SignalRegistry,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> Result<String, CliError> {
    run_parsed(CliArgs::parse(args)?, registry, extension)
}

fn run_parsed(
    args: CliArgs,
    registry: &SignalRegistry,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> Result<String, CliError> {
    if let Some(path) = &args.secrets_env_path {
        load_secrets_env(path)?;
    }
    let validation = registry.validation_registry();
    let config = read_config(&args.config_path, &args.strategy_path, &validation)?;
    if let Some(strategy_id) = &config.strategy_id {
        set_process_field("strategy_id", strategy_id.as_str());
    }
    if config.strategy.names_removed_starting_position() {
        eprintln!(
            "warning: the strategy config still names starting_position or starting_positions; \
             delete it. A live run starts from the account, and a simulation sets \
             starting_positions in its spec"
        );
    }
    for warning in crate::own_order_valuation::warnings(&config.strategy) {
        eprintln!("warning: {warning}");
    }

    match args.mode {
        CliMode::ValidateOnly => Ok(format!(
            "valid runtime config: {}",
            args.config_path.to_string_lossy()
        )),
        // A dry run only assembles the strategy, so it writes no files.
        CliMode::DryRun => {
            // Assembling a venue means startup checks against it, which a dry
            // run must not need: build the strategy engine, and check what
            // each KURU2 venue's market and limits say without reading chain.
            let _engine = build_strategy_engine_with_prod_strategy_id(
                &config,
                registry,
                args.prod_strategy_id,
            )?;
            for venue in &config.venues {
                if matches!(venue, VenueConfig::Kuru2(_)) {
                    build_kuru_market(venue)?;
                    build_kuru_execution_limits(venue)?;
                }
            }
            Ok(format!(
                "dry-run runtime assembled: {}",
                args.config_path.to_string_lossy()
            ))
        }
        CliMode::ShadowLive(settings) => run_shadow_live(
            &config,
            &args.config_path,
            args.prod_strategy_id,
            settings,
            run_output(&config, args.output_dir.as_deref())?,
            registry,
            extension,
        ),
        CliMode::LiveSim {
            settings,
            sim_config,
        } => {
            let sim_runtime_config = live_sim::isolate_live_sim_config(&config)?;
            if let Some(strategy_id) = &sim_runtime_config.strategy_id {
                set_process_field("strategy_id", strategy_id.as_str());
            }
            run_live(
                &sim_runtime_config,
                &args.config_path,
                0,
                settings,
                run_output(&sim_runtime_config, args.output_dir.as_deref())?,
                extension,
                |sink| {
                    live_sim::live_sim_runtime(
                        &sim_runtime_config,
                        sink,
                        sim_config.as_deref(),
                        registry,
                    )
                },
            )
        }
        // The config names the venues, so it alone picks order entry and fill
        // handling; the command line only says "trade".
        CliMode::Live(settings) => {
            let disable_kuru2_reconcile = settings.disable_kuru2_reconcile;
            run_live(
                &config,
                &args.config_path,
                args.prod_strategy_id,
                settings,
                run_output(&config, args.output_dir.as_deref())?,
                extension,
                |sink| {
                    multi_venue::live_runtime(
                        &config,
                        sink,
                        args.prod_strategy_id,
                        registry,
                        disable_kuru2_reconcile,
                    )
                },
            )
        }
    }
}

fn load_secrets_env(path: &Path) -> Result<(), CliError> {
    crate::secrets_env::load(path).map_err(CliError::Secrets)
}

fn read_config(
    path: &PathBuf,
    strategy_path: &PathBuf,
    validation_registry: &ValidationRegistry,
) -> Result<RuntimeConfig, CliError> {
    let input = fs::read_to_string(path)?;
    let input = inject_runtime_strategy(&input, strategy_path)?;
    Ok(RuntimeConfig::from_json_with_registry(
        &input,
        validation_registry,
    )?)
}

fn inject_runtime_strategy(input: &str, strategy_path: &PathBuf) -> Result<String, CliError> {
    // Preserve duplicate keys inside the strategy for its field validators.
    let mut object: BTreeMap<String, &RawValue> =
        serde_json::from_str(input).map_err(monte_config::ConfigError::from)?;
    if object.contains_key("strategy") {
        return Err(CliError::Usage(
            "runtime config files must not embed strategy; pass the strategy JSON with --strategy"
                .to_owned(),
        ));
    }
    let strategy_input = fs::read_to_string(strategy_path)?;
    let strategy = serde_json::from_str::<&RawValue>(&strategy_input)
        .map_err(monte_config::ConfigError::from)?;
    object.insert("strategy".to_owned(), strategy);
    serde_json::to_string(&object)
        .map_err(monte_config::ConfigError::from)
        .map_err(Into::into)
}

mod cli;
use cli::{CliArgs, CliMode, ShadowLiveSettings};

#[derive(Debug)]
enum CliError {
    Usage(String),
    Io(std::io::Error),
    Config(monte_config::ConfigError),
    /// A `--secrets-env` file that does not load; never quotes its text.
    Secrets(String),
    Build(RuntimeBuildError),
    KuruClient(KuruClientError),
    Shadow(String),
    Live(String),
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(message) => message.fmt(f),
            Self::Io(error) => error.fmt(f),
            Self::Config(error) => error.fmt(f),
            Self::Secrets(message) => message.fmt(f),
            Self::Build(error) => error.fmt(f),
            Self::KuruClient(error) => error.fmt(f),
            Self::Shadow(message) => message.fmt(f),
            Self::Live(message) => message.fmt(f),
        }
    }
}

impl From<std::io::Error> for CliError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<monte_config::ConfigError> for CliError {
    fn from(error: monte_config::ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<RuntimeBuildError> for CliError {
    fn from(error: RuntimeBuildError) -> Self {
        Self::Build(error)
    }
}

impl From<KuruClientError> for CliError {
    fn from(error: KuruClientError) -> Self {
        Self::KuruClient(error)
    }
}

fn run_shadow_live(
    config: &RuntimeConfig,
    config_path: &Path,
    prod_strategy_id: u64,
    settings: ShadowLiveSettings,
    output: RunOutput,
    registry: &SignalRegistry,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> Result<String, CliError> {
    let sink = open_post_trade_sink(config, &output)?;
    let subjects = shadow_subjects(config, &settings.subjects)?;
    let mut runtime =
        ShadowRuntime::from_config_with_registry(config, sink, prod_strategy_id, registry)?;
    runtime.apply_initial_mode(settings.initial_strategy_mode);

    if settings.max_messages == Some(0) {
        return Ok(format!(
            "shadow-live runtime assembled: {} subjects={}",
            config_path.to_string_lossy(),
            subjects.join(",")
        ));
    }

    let startup_line =
        startup_line_with_extension("monte_bot", env!("MONTE_GIT_COMMIT"), extension);
    println!("{startup_line}");
    println!(
        "shadow-live connecting to {} subscribed to {}",
        settings.nats_label,
        subjects.join(",")
    );
    let mut client = NatsClient::connect(&settings.nats_addr, "monte-shadow-bot", &subjects)
        .map_err(|error| CliError::Shadow(format!("{error:#}")))?;
    let mut stats = ShadowLiveStats::default();
    let comms = start_strategy_comms(config, prod_strategy_id, &settings, &output, true)?;
    runtime.strategy_log.attach(&comms);
    runtime
        .strategy_log
        .info(now_timestamp_ns(), format!("started {startup_line}"));
    runtime.publish_status_force(&comms, now_timestamp_ns());

    // However the loop ends, the strategy log's tail is only worth having if it
    // goes out before the process does.
    pin_loop_thread(settings.pin_cpu)?;
    let result = run_shadow_live_loop(&mut runtime, &comms, &mut client, &settings, &mut stats);
    runtime.strategy_log.flush();
    result
}

fn run_shadow_live_loop(
    runtime: &mut ShadowRuntime,
    comms: &strategy_control::StrategyComms,
    client: &mut NatsClient,
    settings: &ShadowLiveSettings,
    stats: &mut ShadowLiveStats,
) -> Result<String, CliError> {
    let mut parser = monte_market_data::live_consume::MarketDataParser::default();
    loop {
        drain_shadow_controls(runtime, comms, stats)?;
        runtime.log_mode_and_feed_changes(now_timestamp_ns());
        if runtime.release_expired_feed_holds(now_timestamp_ns()) {
            runtime.publish_status_if_due(comms, now_timestamp_ns());
        }
        // A timed event that has come due runs only once no packet is
        // waiting: packets always go first.
        let now = now_timestamp_ns();
        if live_event_due(runtime.next_timed_event_ns(), now)
            && !client
                .has_pending_data()
                .map_err(|error| CliError::Shadow(format!("{error:#}")))?
        {
            let cycles = runtime.on_timed_event(now)?;
            stats.busy.ran_clock_event();
            stats.record_market_cycles(&cycles);
            drain_shadow_venue(runtime, stats)?;
            runtime.log_mode_and_feed_changes(now_timestamp_ns());
            runtime.publish_status_if_due(comms, now_timestamp_ns());
            continue;
        }
        let timeout = live_poll_timeout(runtime.next_wakeup_ns(), now);
        stats.busy.finish(&mut stats.busy_timings);
        let LiveRead::Message(message) = next_live_message(client, timeout, settings.busy_poll)
            .map_err(|error| CliError::Shadow(format!("{error:#}")))?
        else {
            stats.busy.begin(
                Instant::now(),
                envelope_timing::BusyCause::Timeout,
                &mut stats.busy_timings,
            );
            continue;
        };
        let packet_receive_ts = now_timestamp_ns();
        let received_at = Instant::now();
        stats.busy.begin(
            received_at,
            envelope_timing::BusyCause::BadEnvelope,
            &mut stats.busy_timings,
        );
        stats.messages += 1;

        match parser.parse(&message.payload) {
            Ok(Some(envelope)) => {
                stats.record_meta(&envelope.meta);
                stats
                    .delivery_timings
                    .record_delivery(envelope.meta.published_ts_ns, packet_receive_ts);
                stats.packets += u64::from(envelope.packet.is_some());
                let instrument = envelope.meta.instrument.clone();
                // Every envelope goes to the runtime, with or without a
                // packet: one that normalizes to nothing still accounts for
                // its publisher sequence, and the cancels a gap forces have
                // to reach the venue like any others.
                let cycles = runtime.on_envelope(envelope, packet_receive_ts)?;
                stats.record_market_cycles(&cycles);
                drain_shadow_venue(runtime, stats)?;
                runtime.log_mode_and_feed_changes(now_timestamp_ns());
                runtime.publish_status_if_due(comms, now_timestamp_ns());
                stats
                    .envelope_timings
                    .record(received_at.elapsed(), instrument.as_str());
                stats
                    .busy
                    .set_cause(envelope_timing::BusyCause::Envelope(instrument));
            }
            Ok(None) => {
                stats.heartbeats += 1;
                stats.busy.set_cause(envelope_timing::BusyCause::Heartbeat);
            }
            Err(error) => {
                stats.bad_envelopes += 1;
                monte_venues::events::market_data_parse_failed(
                    &message.subject,
                    format_args!("{error:#}"),
                );
            }
        }

        if settings.status_every_messages > 0
            && stats
                .messages
                .is_multiple_of(settings.status_every_messages)
        {
            println!("{}", stats.status_line(runtime.post_trade_metrics()));
        }

        if settings
            .max_messages
            .is_some_and(|max_messages| stats.messages >= max_messages)
        {
            runtime.publish_status_force(comms, now_timestamp_ns());
            return Ok(stats.status_line(runtime.post_trade_metrics()));
        }
    }
}

fn drain_shadow_venue(
    runtime: &mut ShadowRuntime,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    loop {
        let cycles = runtime
            .poll_venue()
            .map_err(|error| CliError::Shadow(format!("{error:?}")))?;
        if cycles.is_empty() {
            return Ok(());
        }
        stats.record_order_event_cycles(&cycles);
    }
}

fn drain_shadow_controls(
    runtime: &mut ShadowRuntime,
    comms: &strategy_control::StrategyComms,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    loop {
        let pending = match comms.control_rx.try_recv() {
            Ok(pending) => pending,
            Err(std::sync::mpsc::TryRecvError::Empty) => return Ok(()),
            Err(std::sync::mpsc::TryRecvError::Disconnected) => return Ok(()),
        };
        let timestamp = now_timestamp_ns();
        let response = match runtime.apply_control_command(pending.command, comms, timestamp) {
            Ok((response, cycle)) => {
                stats.record_market_cycles(std::slice::from_ref(&cycle));
                if let Some(status) = response.status.clone() {
                    publish_status_snapshot(comms, status, &mut runtime.last_status_publish);
                    runtime.status_dirty = false;
                }
                response
            }
            Err(error) => strategy_control::rejected_response(error),
        };
        let _ = pending.response_tx.send(response);
        drain_shadow_venue(runtime, stats)?;
        runtime.publish_status_if_due(comms, now_timestamp_ns());
    }
}

/// Whether a live timed event has come due by `now_ns`.
fn live_event_due(next_event_ns: Option<u64>, now_ns: u64) -> bool {
    next_event_ns.is_some_and(|next_event_ns| next_event_ns <= now_ns)
}

/// How long the live loop waits for a message: until it next has to wake, so
/// a timed event runs on time while the feed is quiet, and never longer than
/// `LIVE_NATS_POLL_TIMEOUT`, so the work between messages keeps running.
fn live_poll_timeout(next_wakeup_ns: Option<u64>, now_ns: u64) -> Duration {
    next_wakeup_ns.map_or(LIVE_NATS_POLL_TIMEOUT, |next_wakeup_ns| {
        Duration::from_nanos(next_wakeup_ns.saturating_sub(now_ns))
            .clamp(MIN_LIVE_NATS_POLL_TIMEOUT, LIVE_NATS_POLL_TIMEOUT)
    })
}

#[cfg(target_os = "linux")]
use monte_market_data::live_consume::Readiness;

/// How long a read waits for a message to start once the socket is readable.
/// The bytes are usually a whole message; when they are a protocol line such
/// as `PING`, the loop goes back to waiting on the venue too rather than
/// sleeping in a read the venue cannot end.
#[cfg(target_os = "linux")]
const MESSAGE_START_WAIT: Duration = Duration::from_millis(1);

/// What a live loop's wait for market data ended with.
#[derive(Debug)]
enum LiveRead {
    Message(NatsMessage),
    /// A message read straight from its recorder.
    DirectMessage(NatsMessage),
    /// A direct connection came, went, or lost messages.
    Direct(DirectEvent),
    /// A venue thread queued something for the loop (see `live_wake`).
    VenueWoke,
    /// `timeout` passed with neither.
    Idle,
}

/// Default duration to spin on the NATS socket and venue wake flag before
/// falling back to `poll()` when `--busy-poll` is off. Opt-in via
/// `MONTE_LIVE_SPIN_US` (e.g. `100` for 100 us) so multi-bot hosts do not burn
/// CPU spinning by default.
const DEFAULT_HYBRID_SPIN_US: u64 = 0;

fn parse_hybrid_spin_us(raw: Option<&str>) -> u64 {
    let Some(value) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return DEFAULT_HYBRID_SPIN_US;
    };
    match value.parse::<u64>() {
        Ok(us) => us,
        Err(_) => {
            eprintln!(
                "ignoring invalid MONTE_LIVE_SPIN_US={value:?} (expected non-negative integer microseconds); hybrid spin disabled"
            );
            0
        }
    }
}

fn hybrid_spin_duration() -> Duration {
    static SPIN: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *SPIN.get_or_init(|| {
        let raw = std::env::var("MONTE_LIVE_SPIN_US").ok();
        Duration::from_micros(parse_hybrid_spin_us(raw.as_deref()))
    })
}

/// Wait up to `timeout` for the next market data message, or for a venue
/// thread to have something for the loop once the loop has installed
/// `live_wake`: spinning on the socket with `busy_poll`, else briefly
/// hybrid-spinning before sleeping in the kernel on the socket and wake.
fn next_live_message(
    client: &mut NatsClient,
    timeout: Duration,
    busy_poll: bool,
) -> anyhow::Result<LiveRead> {
    let wake = live_wake::installed();
    let message = if busy_poll {
        let deadline = Instant::now() + timeout;
        match wake {
            Some(wake) => client.next_message_busy_poll_until(deadline, || wake.is_pending())?,
            None => client.next_message_busy_poll(deadline)?,
        }
    } else {
        let spin = hybrid_spin_duration().min(timeout);
        let mut msg = None;
        let mut remaining = timeout;
        if !spin.is_zero() {
            let start = Instant::now();
            let spin_deadline = start + spin;
            msg = match wake {
                Some(wake) => {
                    client.next_message_busy_poll_until(spin_deadline, || wake.is_pending())?
                }
                None => client.next_message_busy_poll(spin_deadline)?,
            };
            remaining = timeout.saturating_sub(start.elapsed());
        }
        if msg.is_some() || wake.is_some_and(LiveWake::is_pending) || remaining.is_zero() {
            msg
        } else {
            match wake {
                #[cfg(target_os = "linux")]
                Some(wake) => match client.wait_readable_or(wake.fd(), remaining)? {
                    Readiness::Connection => client.next_message_timeout(MESSAGE_START_WAIT)?,
                    Readiness::Other => return Ok(LiveRead::VenueWoke),
                    Readiness::Timeout => None,
                },
                // Elsewhere the wake has no fd to sleep on, so venue events wait
                // for the next message or the timeout, as they always did.
                _ => client.next_message_timeout(remaining)?,
            }
        }
    };
    Ok(match message {
        Some(message) => LiveRead::Message(message),
        None if wake.is_some_and(LiveWake::is_pending) => LiveRead::VenueWoke,
        None => LiveRead::Idle,
    })
}

/// Pin the calling thread, the live loop's, to `cpu`. Threads started
/// before this keep the CPUs they had, so the venue's, control, and
/// post-trade threads do not compete with the loop for its core; a thread
/// the loop starts later inherits the pin.
fn pin_loop_thread(cpu: Option<usize>) -> Result<(), CliError> {
    let Some(cpu) = cpu else {
        return Ok(());
    };
    pin_current_thread(cpu)
        .map_err(|error| CliError::Usage(format!("--pin-cpu {cpu}: {error}")))?;
    println!("live loop pinned to cpu {cpu}");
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

/// The earliest of some times.
fn earliest_ns(times: impl IntoIterator<Item = Option<u64>>) -> Option<u64> {
    times.into_iter().flatten().min()
}

fn now_timestamp_ns() -> u64 {
    monte_core::wall_timestamp_ns()
}

fn action_lifecycle_from_envelope(
    meta: &EnvelopeMeta,
    packet_receive_ts: u64,
) -> ActionLifecycleTimestamps {
    ActionLifecycleTimestamps {
        source_event_ts: meta.event_ts_ns,
        feed_receive_ts: meta.received_ts_ns,
        packet_publish_ts: meta.published_ts_ns,
        packet_receive_ts: Some(packet_receive_ts),
        ..ActionLifecycleTimestamps::default()
    }
}

fn strategy_id_for_config(config: &RuntimeConfig) -> Result<String, CliError> {
    config
        .strategy_id
        .as_ref()
        .map(ToString::to_string)
        .ok_or_else(|| CliError::Usage("runtime config is missing strategy_id".to_owned()))
}

/// This run's output: its directory, `--output-dir` or by default
/// `/data/post_trade/<strategy name>`, and its session ID, which names the run
/// in the status payload and prefixes each of its files.
fn run_output(config: &RuntimeConfig, output_dir: Option<&Path>) -> Result<RunOutput, CliError> {
    let strategy_id = strategy_id_for_config(config)?;
    let dir = output_dir.map(Path::to_path_buf).unwrap_or_else(|| {
        Path::new(DEFAULT_OUTPUT_ROOT).join(strategy_control::strategy_name(&strategy_id))
    });
    let output = RunOutput::new(dir, strategy_control::new_strategy_session_id(&strategy_id));
    println!(
        "output dir {} session {}",
        output.dir.display(),
        output.session_id
    );
    Ok(output)
}

fn start_strategy_comms(
    config: &RuntimeConfig,
    prod_strategy_id: u64,
    settings: &ShadowLiveSettings,
    output: &RunOutput,
    start_wallet_monitors: bool,
) -> Result<strategy_control::StrategyComms, CliError> {
    let mut comms = strategy_control::StrategyComms::start(
        settings.nats_addr.clone(),
        strategy_id_for_config(config)?,
        prod_strategy_id,
        output.session_id.clone(),
        settings.strategy_status_subject.clone(),
        settings.strategy_control_subject.clone(),
        output.strategy_log(),
    );
    if start_wallet_monitors {
        comms.context.wallet_monitors = config
            .venues
            .iter()
            .filter_map(crate::wallet_telemetry::WalletMonitor::start)
            .collect();
    }
    Ok(comms)
}

fn next_status_snapshot(
    engine: &StrategyEngine,
    last_metrics: Option<StrategyMetrics>,
    status_sequence: &mut u64,
    comms: &strategy_control::StrategyComms,
    timestamp: u64,
    action_diagnostics: strategy_control::StrategyActionDiagnostics,
    fill_markouts: &strategy_control::FillMarkouts,
) -> strategy_control::StrategyStatusSnapshot {
    *status_sequence = status_sequence.saturating_add(1);
    strategy_control::build_status_snapshot(
        engine,
        &comms.context,
        *status_sequence,
        timestamp,
        last_metrics,
        action_diagnostics,
        fill_markouts,
    )
}

fn publish_status_snapshot(
    comms: &strategy_control::StrategyComms,
    snapshot: strategy_control::StrategyStatusSnapshot,
    last_status_publish: &mut Option<Instant>,
) {
    comms.telemetry.publish(snapshot);
    *last_status_publish = Some(instant_now());
}

fn status_publish_due(last_status_publish: Option<Instant>) -> bool {
    last_status_publish.is_none_or(|instant| {
        instant_now().saturating_duration_since(instant) >= STRATEGY_STATUS_INTERVAL
    })
}

fn market_cycles_change_order_state(cycles: &[StrategyEngineCycle]) -> bool {
    cycles
        .iter()
        .any(|cycle| !cycle.order_requests.is_empty() || !cycle.action_records.is_empty())
}

fn order_event_cycles_change_order_state(cycles: &[StrategyEngineOrderEventCycle]) -> bool {
    cycles.iter().any(|cycle| {
        cycle.response_order_event.is_some()
            || cycle.applied_order_event.is_some()
            || cycle.fill_record.is_some()
            || !cycle.order_requests.is_empty()
            || !cycle.action_records.is_empty()
    })
}

/// Orders are logged from the venue's answers, not the actions that asked.
fn order_event_cycle_log_entries(
    cycles: &[StrategyEngineOrderEventCycle],
    orders: &OrderManager,
) -> Vec<strategy_control::StrategyLogEntry> {
    cycles
        .iter()
        .filter_map(|cycle| cycle.applied_order_event.as_ref())
        .filter_map(|event| strategy_control::order_event_entry(event, orders))
        .collect()
}

fn record_action_diagnostics(
    diagnostics: &mut strategy_control::StrategyActionDiagnostics,
    records: &[ActionRecord],
) {
    for record in records {
        let (submits, cancels) = record.action_type.submit_and_cancel_counts();
        diagnostics.submit_actions_sent = diagnostics
            .submit_actions_sent
            .saturating_add(submits as u64);
        diagnostics.cancel_actions_sent = diagnostics
            .cancel_actions_sent
            .saturating_add(cancels as u64);
    }
}

/// Counted from the events the order manager applied, so a duplicate the
/// venue resends is not counted twice.
fn record_order_event_diagnostics(
    diagnostics: &mut strategy_control::StrategyActionDiagnostics,
    cycle: &StrategyEngineOrderEventCycle,
) {
    match &cycle.applied_order_event {
        Some(OrderEvent::Filled {
            price, quantity, ..
        }) => {
            diagnostics.fills = diagnostics.fills.saturating_add(1);
            diagnostics.fill_volume_quote += price * quantity;
        }
        Some(OrderEvent::Rejected { .. }) => {
            diagnostics.rejects = diagnostics.rejects.saturating_add(1);
        }
        Some(OrderEvent::CancelRejected { reason, .. })
            if !matches!(
                reason,
                RejectReason::BatchRolledBack
                    | RejectReason::ModifyOvertaken
                    | RejectReason::ModifyFillPending
            ) =>
        {
            diagnostics.cancel_rejects = diagnostics.cancel_rejects.saturating_add(1);
        }
        _ => {}
    }
}

struct ShadowRuntime {
    runner: StrategyRunner<ShadowExecutionVenue, RuntimePostTradeSink>,
    event_loop: VenueEventLoop,
    last_metrics: Option<StrategyMetrics>,
    status_sequence: u64,
    last_status_publish: Option<Instant>,
    status_dirty: bool,
    action_diagnostics: strategy_control::StrategyActionDiagnostics,
    fill_markouts: strategy_control::FillMarkouts,
    strategy_log: strategy_control::StrategyLog,
    feed_log: strategy_control::FeedLog,
    feed_sequences: FeedSequences,
    feed_silence: FeedSilence,
}

impl ShadowRuntime {
    #[cfg(test)]
    fn from_config(
        config: &RuntimeConfig,
        sink: RuntimePostTradeSink,
        prod_strategy_id: u64,
    ) -> Result<Self, RuntimeBuildError> {
        Self::from_config_with_registry(
            config,
            sink,
            prod_strategy_id,
            &SignalRegistry::with_builtins(),
        )
    }

    fn from_config_with_registry(
        config: &RuntimeConfig,
        sink: RuntimePostTradeSink,
        prod_strategy_id: u64,
        signal_registry: &SignalRegistry,
    ) -> Result<Self, RuntimeBuildError> {
        let engine =
            build_strategy_engine_with_prod_strategy_id(config, signal_registry, prod_strategy_id)?;
        let event_loop = VenueEventLoop::live(
            EventLoopClockConfig::from_signal_configs(&config.strategy.signals)?.with_timer_clock(
                strategy_control::MARKOUT_TIMER_TOKEN,
                strategy_control::MARKOUT_TIMER_INTERVAL_NS,
                None,
            )?,
        );
        let mut runner = StrategyRunner::new(engine, ShadowExecutionVenue::default(), sink);
        runner.enable_wall_clock_lifecycle_timestamps();
        runner.engine.market_data.record_stale_order_removals();
        let fill_markouts = strategy_control::FillMarkouts::for_engine(&runner.engine);
        Ok(Self {
            runner,
            event_loop,
            last_metrics: None,
            status_sequence: 0,
            last_status_publish: None,
            status_dirty: false,
            action_diagnostics: strategy_control::StrategyActionDiagnostics::default(),
            fill_markouts,
            strategy_log: strategy_control::StrategyLog::disabled(),
            feed_log: strategy_control::FeedLog::default(),
            feed_sequences: FeedSequences::default(),
            feed_silence: FeedSilence::from_config(config),
        })
    }

    /// Let go of any feed whose hold for lost messages has run out. Driven by
    /// the loop's clock rather than by arriving data, so a feed that went quiet
    /// right after its gap still comes back on time. Releasing cancels nothing;
    /// the loop then runs a cycle, so the strategy requotes without waiting for
    /// a packet. Returns whether any feed was released, which the loop
    /// publishes a status for: this runs on the idle path, where no packet
    /// follows to carry the change out.
    fn release_expired_feed_holds(&mut self, now_ns: u64) -> bool {
        let released = self
            .feed_sequences
            .release_expired(&mut self.runner.engine.market_data, now_ns);
        for hold in &released {
            report_feed_hold(
                hold,
                "shadow-live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now_ns,
            );
        }
        !released.is_empty()
    }

    /// Mark stale every feed that has gone too long without an envelope by
    /// `now`, the wall clock, and cancel every open order if any did. See
    /// [`FeedSilence`].
    fn hold_silent_feeds(&mut self, now: u64) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let now = self.runner.engine.market_data.set_live_now_ns(now);
        let holds = self
            .feed_silence
            .hold_silent(&mut self.runner.engine.market_data, now);
        let mut trigger = None;
        for hold in &holds {
            trigger = report_feed_hold(
                hold,
                "shadow-live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now,
            )
            .or(trigger);
        }
        let Some(trigger) = trigger else {
            return Ok(Vec::new());
        };
        let cycles = vec![
            self.runner
                .cancel_all_for_invalid_feed(now, trigger)
                .map_err(|error| CliError::Shadow(format!("{error:?}")))?,
        ];
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }

    /// Take one envelope: account for its publisher sequence, then apply the
    /// packet it carries, if any. The sequence belongs to the envelope rather
    /// than to the packet, and an envelope whose updates normalize to nothing
    /// carries no packet while still having consumed one, so the loop hands
    /// every envelope here and nothing else reads the sequence.
    fn on_envelope(
        &mut self,
        envelope: ParsedEnvelope,
        packet_receive_ts: u64,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let mut cycles = Vec::new();
        // Everything this envelope sets off runs on the one time this process
        // received it, never steps back. See `set_live_now_ns`.
        let now = self
            .runner
            .engine
            .market_data
            .set_live_now_ns(packet_receive_ts);
        if let Some(hold) =
            self.feed_sequences
                .observe(&mut self.runner.engine.market_data, &envelope.meta, now)
            && let Some(trigger) = report_feed_hold(
                &hold,
                "shadow-live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now,
            )
        {
            cycles.push(
                self.runner
                    .cancel_all_for_invalid_feed_with_trigger(now, trigger, || {
                        Some(envelope.meta.market_data_trigger())
                    })
                    .map_err(|error| CliError::Shadow(format!("{error:?}")))?,
            );
            self.record_market_cycles(&cycles);
        }
        self.feed_silence
            .heard_envelope(&self.runner.engine.market_data, &envelope, now);
        let Some(packet) = envelope.packet else {
            return Ok(cycles);
        };
        cycles.extend(self.on_market_data_packet(
            packet,
            now,
            action_lifecycle_from_envelope(&envelope.meta, packet_receive_ts),
            Some(&envelope.meta),
        )?);
        Ok(cycles)
    }

    fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
        received_ns: u64,
        action_lifecycle_timestamps: ActionLifecycleTimestamps,
        envelope: Option<&EnvelopeMeta>,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let mut cycles = Vec::new();
        // The packet's `now_ns`, cycles, feed checks and logs all read this
        // one time, not the recorder's clock the packet carries.
        let now = self.runner.engine.market_data.set_live_now_ns(received_ns);
        let crossed_before = self.runner.engine.crossed_feeds().clone();
        let instrument = packet.instrument().clone();
        let gapped_before = self.runner.engine.market_data.feed_is_gapped(&instrument);
        let (packet, age_change, unexpected_snapshots) = match self.feed_sequences.prepare_packet(
            &mut self.runner.engine.market_data,
            packet,
            envelope,
            now,
            &mut self.feed_silence,
        ) {
            crate::live_feed_health::PreparePacketOutcome::DroppedOutOfOrder(report) => {
                if let Some(drop) = report {
                    let message = out_of_order_drop_message(&drop);
                    println!("shadow-live {message}");
                    self.strategy_log.warn(now, message);
                }
                return Ok(cycles);
            }
            crate::live_feed_health::PreparePacketOutcome::Processed {
                packet,
                age_change,
                unexpected_snapshots,
            } => (packet, age_change, unexpected_snapshots),
        };
        let age_hold = age_change.map(feed_age_change_to_hold);
        let fresh_again = age_hold.as_ref().is_some_and(|hold| !hold.holds);
        if let Some(hold) = age_hold
            && let Some(trigger) = report_feed_hold(
                &hold,
                "shadow-live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now,
            )
        {
            cycles.push(
                self.runner
                    .cancel_all_for_invalid_feed_with_trigger(now, trigger, || {
                        envelope.map(EnvelopeMeta::market_data_trigger)
                    })
                    .map_err(|error| CliError::Shadow(format!("{error:?}")))?,
            );
        }
        if let Some(hold) = self.feed_sequences.restarted_feed_change(
            &self.runner.engine.market_data,
            &instrument,
            gapped_before,
        ) && let Some(trigger) = report_feed_hold(
            &hold,
            "shadow-live",
            &mut self.strategy_log,
            &mut self.status_dirty,
            now,
        ) && cycles.is_empty()
        {
            cycles.push(
                self.runner
                    .cancel_all_for_invalid_feed_with_trigger(now, trigger, || {
                        envelope.map(EnvelopeMeta::market_data_trigger)
                    })
                    .map_err(|error| CliError::Shadow(format!("{error:?}")))?,
            );
        }
        if !unexpected_snapshots.is_empty() {
            report_snapshot_drops(
                &unexpected_snapshots,
                "shadow-live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now,
            );
        }
        if let Some(packet) = packet {
            let mut handler = ShadowRuntimeLoopHandler {
                runner: &mut self.runner,
                fill_markouts: &mut self.fill_markouts,
                action_lifecycle_timestamps,
                envelope,
                cycles: Vec::new(),
            };
            self.event_loop
                .process_live_packet(packet, now, &mut handler)
                .map_err(|error| CliError::Shadow(format!("{error:?}")))?;
            cycles.extend(handler.cycles);
        } else if fresh_again {
            // The recorder snapshot that made its feed fresh again is not
            // applied, so no cycle priced against the feed: owe one, as a
            // released gap hold does.
            self.feed_sequences.release_cycle_due = true;
        }
        log_stale_order_removals(
            &mut self.runner.engine,
            &mut self.strategy_log,
            "shadow-live",
            now,
        );
        for change in feed_cross_changes(&self.runner.engine, &crossed_before, envelope) {
            println!("shadow-live {}", change.message());
            self.status_dirty = true;
            if change.is_crossed() {
                self.strategy_log.error(now, change.message());
            } else {
                self.strategy_log.info(now, change.message());
            }
        }
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }

    /// When the loop next has a timed event to run with no packet: a clock
    /// tick, a paused strategy's PnL-mark resume, or the cycle a released feed
    /// hold is owed, due at once.
    fn next_timed_event_ns(&self) -> Option<u64> {
        earliest_ns([
            self.event_loop.next_live_clock_ns(),
            self.runner.engine.next_deadline_ns(),
            self.feed_sequences.release_cycle_due.then_some(0),
            self.feed_silence.next_check_ns(),
        ])
    }

    /// When the loop has to wake even with no message: its next timed event,
    /// or a feed hold running out, which the next pass releases.
    fn next_wakeup_ns(&self) -> Option<u64> {
        earliest_ns([
            self.next_timed_event_ns(),
            self.feed_sequences.next_hold_expiry_ns(),
        ])
    }

    /// Run the timed event due by `now`, the wall clock: holding any feed gone
    /// silent, then a clock event, whose cycle may also do what the others are
    /// for, then the cycle a released feed hold is owed, then a PnL-mark
    /// resume or trading hours boundary. The loop calls this only when no
    /// packet is waiting, so a packet already here counts before its feed is
    /// judged silent.
    fn on_timed_event(&mut self, now: u64) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let mut cycles = self.hold_silent_feeds(now)?;
        if live_event_due(self.event_loop.next_live_clock_ns(), now) {
            let clock_cycles = self.on_live_clock(now)?;
            // Only a tick that ran a cycle has done what the events below are
            // for. The markout timer runs none, so it must not take the pass
            // a released feed hold or a PnL-mark resume is owed.
            if !clock_cycles.is_empty() {
                cycles.extend(clock_cycles);
                return Ok(cycles);
            }
        }
        let trigger = if std::mem::take(&mut self.feed_sequences.release_cycle_due) {
            ActionTriggerType::FeedHoldReleased
        } else if live_event_due(self.runner.engine.next_deadline_ns(), now) {
            self.runner.engine.deadline_trigger_at(now)
        } else {
            return Ok(cycles);
        };
        let now = self.runner.engine.market_data.set_live_now_ns(now);
        let cycle = self
            .runner
            .on_deadline(now, trigger)
            .map_err(runner_error)?;
        self.record_market_cycles(std::slice::from_ref(&cycle));
        cycles.push(cycle);
        Ok(cycles)
    }

    /// Fire the earliest clock tick due by `now`, the wall clock, if any. Its
    /// `now_ns` and cycles read `now`.
    fn on_live_clock(&mut self, now: u64) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let now = self.runner.engine.market_data.set_live_now_ns(now);
        let mut handler = ShadowRuntimeLoopHandler {
            runner: &mut self.runner,
            fill_markouts: &mut self.fill_markouts,
            action_lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            envelope: None,
            cycles: Vec::new(),
        };
        self.event_loop
            .process_live_clock(now, &mut handler)
            .map_err(|error| CliError::Shadow(format!("{error:?}")))?;
        let cycles = handler.cycles;
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }

    fn poll_venue(&mut self) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        self.runner
            .poll_venue()
            .inspect(|cycles| {
                self.record_order_event_cycles(cycles);
            })
            .map_err(|error| CliError::Shadow(format!("{error:?}")))
    }

    fn post_trade_metrics(&self) -> monte_post_trade::AsyncPostTradeMetrics {
        self.runner.post_trade_sink.metrics()
    }

    fn apply_initial_mode(&mut self, mode: Option<StrategyMode>) {
        if let Some(mode) = mode {
            self.runner.engine.strategy.state.set_mode(
                mode,
                monte_strategy::ModeChangeCause::Startup,
                "initial mode at startup",
            );
        }
    }

    /// See [`log_mode_changes`] and [`strategy_control::FeedLog`].
    fn log_mode_and_feed_changes(&mut self, now: u64) {
        if log_mode_changes(
            &mut self.runner.engine,
            &mut self.strategy_log,
            "shadow-live",
            now,
        ) {
            self.status_dirty = true;
        }
        self.feed_log
            .log_changes(&self.runner.engine.market_data, &mut self.strategy_log, now);
    }

    fn publish_status_force(&mut self, comms: &strategy_control::StrategyComms, timestamp: u64) {
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            self.action_diagnostics,
            &self.fill_markouts,
        );
        publish_status_snapshot(comms, snapshot, &mut self.last_status_publish);
        self.status_dirty = false;
    }

    fn publish_status_if_due(&mut self, comms: &strategy_control::StrategyComms, timestamp: u64) {
        if self.status_dirty || status_publish_due(self.last_status_publish) {
            self.publish_status_force(comms, timestamp);
        }
    }

    fn apply_control_command(
        &mut self,
        command: strategy_control::StrategyControlCommand,
        comms: &strategy_control::StrategyComms,
        timestamp: u64,
    ) -> Result<
        (
            strategy_control::StrategyControlResponse,
            StrategyEngineCycle,
        ),
        String,
    > {
        let message = strategy_control::apply_control_command(
            &mut self.runner.engine,
            self.last_metrics,
            &command,
        )?;
        let cycle = self
            .runner
            .on_manual_control(timestamp)
            .map_err(|error| format!("{error:?}"))?;
        self.record_market_cycles(std::slice::from_ref(&cycle));
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            self.action_diagnostics,
            &self.fill_markouts,
        );
        Ok((
            strategy_control::accepted_response(message, snapshot),
            cycle,
        ))
    }

    fn record_market_cycles(&mut self, cycles: &[StrategyEngineCycle]) {
        if market_cycles_change_order_state(cycles) {
            self.status_dirty = true;
        }
        // After every cycle, whether a packet or a timer ran it, and only then.
        if !cycles.is_empty() {
            log_order_minimum_notices(
                &mut self.runner.engine,
                &mut self.strategy_log,
                "shadow-live",
                now_timestamp_ns(),
            );
        }
        for cycle in cycles {
            record_action_diagnostics(&mut self.action_diagnostics, &cycle.action_records);
            self.last_metrics = cycle.metrics;
        }
    }

    fn record_order_event_cycles(&mut self, cycles: &[StrategyEngineOrderEventCycle]) {
        if order_event_cycles_change_order_state(cycles) {
            self.status_dirty = true;
        }
        for cycle in cycles {
            record_action_diagnostics(&mut self.action_diagnostics, &cycle.action_records);
            record_order_event_diagnostics(&mut self.action_diagnostics, cycle);
            self.fill_markouts
                .record_cycle(cycle, &self.runner.engine, now_timestamp_ns());
            self.last_metrics = cycle.metrics;
        }
        self.strategy_log.publish(order_event_cycle_log_entries(
            cycles,
            &self.runner.engine.order_manager,
        ));
    }
}

struct ShadowRuntimeLoopHandler<'a> {
    runner: &'a mut StrategyRunner<ShadowExecutionVenue, RuntimePostTradeSink>,
    fill_markouts: &'a mut strategy_control::FillMarkouts,
    action_lifecycle_timestamps: ActionLifecycleTimestamps,
    envelope: Option<&'a EnvelopeMeta>,
    cycles: Vec<StrategyEngineCycle>,
}

impl EventLoopHandler for ShadowRuntimeLoopHandler<'_> {
    type Error = CliError;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
        if tick
            .timer_tokens
            .contains(&strategy_control::MARKOUT_TIMER_TOKEN)
        {
            self.fill_markouts
                .mark_to_engine(tick.timestamp_ns, &self.runner.engine);
        }
        if tick.has_time_clock() {
            self.cycles.push(
                self.runner
                    .on_time_clock(tick.timestamp_ns, &tick.time_clock_intervals_ns)
                    .map_err(runner_error)?,
            );
        }
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
        self.cycles.push(
            self.runner
                .on_market_data_packet_with_trigger(
                    packet,
                    self.action_lifecycle_timestamps,
                    || self.envelope.map(EnvelopeMeta::market_data_trigger),
                )
                .map_err(runner_error)?,
        );
        Ok(())
    }
}

fn runner_error<E: fmt::Debug>(error: StrategyRunnerError<E>) -> CliError {
    CliError::Shadow(format!("{error:?}"))
}

/// Log `hold`, and say what the cancels it forces are recorded against. The
/// live and shadow-live loops both report every feed hold here, so staleness
/// and lost messages read and record the same way.
fn report_feed_hold(
    hold: &FeedHold,
    label: &str,
    strategy_log: &mut strategy_control::StrategyLog,
    status_dirty: &mut bool,
    now_ns: u64,
) -> Option<ActionTriggerType> {
    *status_dirty = true;
    if !hold.holds {
        println!("{label} {}", hold.message);
        strategy_log.info(now_ns, hold.message.clone());
        return None;
    }
    market_data_lost(Some(hold.instrument.as_str()), hold.reason, &hold.message);
    strategy_log.error(now_ns, hold.message.clone());
    Some(hold.trigger)
}

/// A change to a feed's validity, as the live loops report it: an error line
/// and cancelled open orders while it holds the feed invalid, an info line
/// when it lets go. Staleness and lost messages both produce these, so both
/// are logged, recorded, and recovered from the same way.
#[derive(Debug, PartialEq)]
struct FeedHold {
    instrument: InstrumentId,
    /// Why it is held, or was.
    reason: DataLostReason,
    message: String,
    /// Whether the feed is now held invalid, so open orders have to go.
    holds: bool,
    /// What the cancels are recorded against while it holds.
    trigger: ActionTriggerType,
}

/// A feed's book crossing or uncrossing since `before`, the strategy's
/// crossed feeds as they were before a packet was applied.
#[derive(Debug, PartialEq)]
enum FeedCrossChange {
    Crossed {
        instrument: InstrumentId,
        bid: f64,
        ask: f64,
        origin: EnvelopeOrigin,
    },
    Uncrossed {
        instrument: InstrumentId,
        origin: EnvelopeOrigin,
    },
}

impl FeedCrossChange {
    fn message(&self) -> String {
        match self {
            Self::Crossed {
                instrument,
                bid,
                ask,
                origin,
            } => format!(
                "feed {instrument} crossed{}: best bid {bid} above best ask {ask}; cancelling open orders and holding until it uncrosses",
                origin.clause()
            ),
            Self::Uncrossed { instrument, origin } => {
                format!("feed {instrument} uncrossed{}", origin.clause())
            }
        }
    }

    fn is_crossed(&self) -> bool {
        matches!(self, Self::Crossed { .. })
    }
}

/// The live envelope a change came from, named as the envelope itself names
/// it, so a log line can be taken straight to the live stream or to the
/// archive, where the recorder writes the same counter as `sequenceNumber`.
/// The sequence counts from zero per publisher session, so it names an
/// envelope only together with the session it belongs to: two lines whose
/// sessions differ came from different recorder processes.
#[derive(Clone, Debug, Default, PartialEq)]
struct EnvelopeOrigin {
    publisher_sequence: Option<u64>,
    publisher_session_id: Option<String>,
}

impl EnvelopeOrigin {
    /// What `envelope` carried. Everything is `None` in a replay, which has no
    /// envelopes, and for a live envelope that carried neither field.
    fn of(envelope: Option<&EnvelopeMeta>) -> Self {
        Self {
            publisher_sequence: envelope.and_then(|meta| meta.publisher_sequence),
            publisher_session_id: envelope.and_then(|meta| meta.publisher_session_id.clone()),
        }
    }

    /// The origin as a clause to hang off a message, empty when unknown.
    fn clause(&self) -> String {
        let named = [
            self.publisher_sequence
                .map(|sequence| format!("publisher_sequence {sequence}")),
            self.publisher_session_id
                .as_ref()
                .map(|session| format!("publisher_session_id {session}")),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        if named.is_empty() {
            return String::new();
        }
        format!(" at {}", named.join(", "))
    }
}

/// The feeds that crossed or uncrossed between `before` and the engine's
/// crossed feeds now. The engine cancels the orders; this only reports it.
/// `envelope` is the one just applied, which is the one that crossed or
/// uncrossed the book: a packet carries one instrument, so no other feed can
/// have changed on it. See docs/architecture/feed-validity.md.
fn feed_cross_changes(
    engine: &StrategyEngine,
    before: &BTreeSet<InstrumentId>,
    envelope: Option<&EnvelopeMeta>,
) -> Vec<FeedCrossChange> {
    let after = engine.crossed_feeds();
    let origin = EnvelopeOrigin::of(envelope);
    let crossed = after.difference(before).map(|instrument| {
        let feed = &engine.market_data.feeds[instrument];
        FeedCrossChange::Crossed {
            instrument: instrument.clone(),
            bid: feed.best_bid().map_or(f64::NAN, |level| level.price),
            ask: feed.best_ask().map_or(f64::NAN, |level| level.price),
            origin: origin.clone(),
        }
    });
    let uncrossed = before
        .difference(after)
        .map(|instrument| FeedCrossChange::Uncrossed {
            instrument: instrument.clone(),
            origin: origin.clone(),
        });
    crossed.chain(uncrossed).collect()
}

/// Log each strategy mode change since the last call, with why it changed: to
/// stdout and the strategy log.
/// Returns whether there was one, so the caller can republish status.
fn log_mode_changes(
    engine: &mut StrategyEngine,
    strategy_log: &mut strategy_control::StrategyLog,
    prefix: &str,
    now: u64,
) -> bool {
    let changes = engine.take_mode_changes();
    for change in &changes {
        println!("{prefix} {}", change.message());
        strategy_log.mode_change(now, change);
    }
    !changes.is_empty()
}

/// Print and log every stale order a feed removed while applying the last
/// packet: each means the book had missed an update, usually a cancel. See
/// `Feed::remove_stale_orders`.
fn log_stale_order_removals(
    engine: &mut StrategyEngine,
    strategy_log: &mut strategy_control::StrategyLog,
    prefix: &str,
    now: u64,
) {
    for removal in engine.market_data.take_stale_order_removals() {
        let message = removal.message();
        println!("{prefix} {message}");
        strategy_log.warn(now, message);
    }
}

/// Print and log each Actor whose configured order became worth less than its
/// venue's minimum, as a warning (it sends no order until that changes), or
/// worth it again. See `StrategyEngine::take_order_minimum_notices`.
fn log_order_minimum_notices(
    engine: &mut StrategyEngine,
    strategy_log: &mut strategy_control::StrategyLog,
    prefix: &str,
    now: u64,
) {
    for notice in engine.take_order_minimum_notices() {
        let message = notice.message();
        println!("{prefix} {message}");
        if notice.below {
            strategy_log.warn(now, message);
        } else {
            strategy_log.info(now, message);
        }
    }
}

/// Log, as errors, unexpected venue book snapshots dropped on seeded
/// order-by-order feeds.
fn report_snapshot_drops(
    drops: &[crate::live_feed_health::UnexpectedSnapshotDrop],
    label: &str,
    strategy_log: &mut strategy_control::StrategyLog,
    status_dirty: &mut bool,
    now_ns: u64,
) {
    for drop in drops {
        let message = unexpected_snapshot_message(drop);
        println!("{label} {message}");
        strategy_log.error(now_ns, message);
        *status_dirty = true;
    }
}

fn shadow_subjects(
    config: &RuntimeConfig,
    configured_subjects: &[String],
) -> Result<Vec<String>, CliError> {
    let subjects = live_subjects(config, configured_subjects)?;
    if !subjects.direct.is_empty() {
        return Err(CliError::Shadow(
            "--shadow-live reads market data only through NATS; drop direct_socket from \
             feed_overrides, or use --live-sim, which reads it"
                .to_owned(),
        ));
    }
    Ok(subjects.nats)
}

#[derive(Default)]
struct ShadowLiveStats {
    messages: u64,
    heartbeats: u64,
    bad_envelopes: u64,
    packets: u64,
    market_cycles: u64,
    order_event_cycles: u64,
    order_requests: u64,
    action_records: u64,
    fill_records: u64,
    last_event_ts_by_instrument: BTreeMap<String, u64>,
    /// Time from reading each envelope to finishing the venue work it set
    /// off, since the last status line.
    envelope_timings: envelope_timing::EnvelopeTimings,
    /// Time from each envelope's publish to reading it, since the last
    /// status line.
    delivery_timings: envelope_timing::EnvelopeTimings,
    /// The same for envelopes read straight from their recorders.
    direct_delivery_timings: envelope_timing::EnvelopeTimings,
    /// Each stretch between reads, since the last status line.
    busy_timings: envelope_timing::EnvelopeTimings,
    /// The stretch between reads the loop is in now.
    busy: envelope_timing::BusyStretch,
}

impl ShadowLiveStats {
    fn record_meta(&mut self, meta: &EnvelopeMeta) {
        if let Some(timestamp) = meta
            .event_ts_ns
            .or(meta.normalized_ts_ns)
            .or(meta.received_ts_ns)
            .or(meta.published_ts_ns)
        {
            self.last_event_ts_by_instrument
                .insert(meta.instrument.to_string(), timestamp);
        }
    }

    fn record_market_cycles(&mut self, cycles: &[monte_strategy::StrategyEngineCycle]) {
        self.market_cycles += cycles.len() as u64;
        for cycle in cycles {
            self.order_requests += cycle.order_requests.len() as u64;
            self.action_records += cycle.action_records.len() as u64;
        }
    }

    fn record_order_event_cycles(
        &mut self,
        cycles: &[monte_strategy::StrategyEngineOrderEventCycle],
    ) {
        self.order_event_cycles += cycles.len() as u64;
        for cycle in cycles {
            self.order_requests += cycle.order_requests.len() as u64;
            self.action_records += cycle.action_records.len() as u64;
            if cycle.fill_record.is_some() {
                self.fill_records += 1;
            }
        }
    }

    /// The status line, which reports envelope timings since the previous
    /// one and starts a new timing window.
    fn status_line(&mut self, post_trade: monte_post_trade::AsyncPostTradeMetrics) -> String {
        let feeds = self
            .last_event_ts_by_instrument
            .iter()
            .map(|(instrument, timestamp)| format!("{instrument}:{timestamp}"))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "shadow-live messages={} packets={} heartbeats={} bad_envelopes={} market_cycles={} order_event_cycles={} order_requests={} action_records={} fills={} post_trade_enqueued={} post_trade_dropped_full={} post_trade_dropped_disconnected={} post_trade_write_errors={} {} {} {} {} last_event_ts=[{}]",
            self.messages,
            self.packets,
            self.heartbeats,
            self.bad_envelopes,
            self.market_cycles,
            self.order_event_cycles,
            self.order_requests,
            self.action_records,
            self.fill_records,
            post_trade.enqueued,
            post_trade.dropped_full,
            post_trade.dropped_disconnected,
            post_trade.write_errors,
            self.envelope_timings.take_status_fields(),
            self.delivery_timings.take_delivery_fields("delivery"),
            self.direct_delivery_timings
                .take_delivery_fields("direct_delivery"),
            self.busy_timings.take_busy_fields(),
            feeds
        )
    }
}

#[derive(Default)]
struct ShadowExecutionVenue {
    next_venue_order_id: u64,
    events: VecDeque<OrderEvent>,
}

impl ShadowExecutionVenue {
    fn next_venue_order_id(&mut self) -> VenueOrderId {
        self.next_venue_order_id += 1;
        VenueOrderId::from(format!("shadow-{}", self.next_venue_order_id))
    }
}

impl ExecutionVenue for ShadowExecutionVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        request.validate_post_only()?;
        let venue_order_id = self.next_venue_order_id();
        let timestamp = request.timestamp;
        let internal_order_id = request.internal_order_id;
        let time_in_force = request.time_in_force;
        self.events.push_back(OrderEvent::Accepted {
            timestamp,
            internal_order_id: internal_order_id.clone(),
            venue_order_id,
            transaction_hash: None,
        });
        if time_in_force == monte_core::TimeInForce::Ioc {
            self.events.push_back(OrderEvent::Expired {
                timestamp,
                internal_order_id,
                transaction_hash: None,
            });
        }
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.events.push_back(OrderEvent::CancelAccepted {
            timestamp: request.timestamp,
            internal_order_id: request.internal_order_id,
            transaction_hash: None,
        });
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.drain(..).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Kuru2PassiveFill;
    use monte_execution::FillLiquidity;
    use monte_venues::kuru::KuruMarket;

    /// `--config bot.json --strategy strategy.json`, then `rest`.
    fn cli_args(rest: &[&str]) -> Vec<String> {
        ["--config", "bot.json", "--strategy", "strategy.json"]
            .iter()
            .chain(rest)
            .map(|arg| (*arg).to_owned())
            .collect()
    }

    /// The settings `--live` and `--shadow-live` get from no further flags.
    fn default_live_settings() -> ShadowLiveSettings {
        ShadowLiveSettings {
            nats_label: "nats://127.0.0.1:4222".to_owned(),
            nats_addr: "127.0.0.1:4222".to_owned(),
            subjects: Vec::new(),
            max_messages: None,
            status_every_messages: 1_000,
            strategy_status_subject: None,
            strategy_control_subject: None,
            initial_strategy_mode: Some(StrategyMode::Stopped),
            busy_poll: false,
            pin_cpu: None,
            disable_kuru2_reconcile: false,
        }
    }

    #[test]
    fn parses_cli_args() {
        let base = || CliArgs {
            config_path: PathBuf::from("bot.json"),
            strategy_path: PathBuf::from("strategy.json"),
            secrets_env_path: None,
            output_dir: None,
            mode: CliMode::ValidateOnly,
            prod_strategy_id: 0,
        };
        let cases: Vec<(&str, Vec<String>, CliArgs)> = vec![
            ("validate only", cli_args(&["--validate-only"]), base()),
            (
                "prod strategy id",
                [
                    "--dry-run",
                    "--prod-strategy-id",
                    "42",
                    "--config",
                    "bot.json",
                    "--strategy",
                    "strategy.json",
                ]
                .map(str::to_owned)
                .to_vec(),
                CliArgs {
                    mode: CliMode::DryRun,
                    prod_strategy_id: 42,
                    ..base()
                },
            ),
            (
                "shadow live args after the mode flag",
                cli_args(&[
                    "--shadow-live",
                    "--nats-url",
                    "nats://localhost:4223",
                    "--subject",
                    "md.kuru2.xaut0usdc.default",
                    "--max-messages",
                    "10",
                    "--status-every-messages",
                    "5",
                    "--busy-poll",
                    "--pin-cpu",
                    "7",
                ]),
                CliArgs {
                    mode: CliMode::ShadowLive(ShadowLiveSettings {
                        nats_label: "nats://localhost:4223".to_owned(),
                        nats_addr: "localhost:4223".to_owned(),
                        subjects: vec!["md.kuru2.xaut0usdc.default".to_owned()],
                        max_messages: Some(10),
                        status_every_messages: 5,
                        busy_poll: true,
                        pin_cpu: Some(7),
                        ..default_live_settings()
                    }),
                    ..base()
                },
            ),
            (
                "live args after the mode flag",
                cli_args(&[
                    "--live",
                    "--nats-url",
                    "nats://strategy-example:s3cret@localhost:4223",
                    "--max-messages",
                    "10",
                ]),
                CliArgs {
                    mode: CliMode::Live(ShadowLiveSettings {
                        nats_label: "nats://strategy-example:***@localhost:4223".to_owned(),
                        nats_addr: "strategy-example:s3cret@localhost:4223".to_owned(),
                        max_messages: Some(10),
                        ..default_live_settings()
                    }),
                    ..base()
                },
            ),
            (
                "live initial strategy mode",
                cli_args(&[
                    "--live",
                    "--allow-unauthenticated-nats",
                    "--initial-strategy-mode",
                    "normal",
                ]),
                CliArgs {
                    mode: CliMode::Live(ShadowLiveSettings {
                        initial_strategy_mode: Some(StrategyMode::Normal),
                        ..default_live_settings()
                    }),
                    ..base()
                },
            ),
            (
                "shadow live initial strategy mode",
                cli_args(&["--shadow-live", "--initial-strategy-mode", "ReducePosition"]),
                CliArgs {
                    mode: CliMode::ShadowLive(ShadowLiveSettings {
                        initial_strategy_mode: Some(StrategyMode::ReducePosition),
                        ..default_live_settings()
                    }),
                    ..base()
                },
            ),
            (
                "strategy secrets env path",
                cli_args(&[
                    "--secrets-env",
                    "/data/runtime/example/secrets.env",
                    "--live",
                    "--allow-unauthenticated-nats",
                ]),
                CliArgs {
                    secrets_env_path: Some(PathBuf::from("/data/runtime/example/secrets.env")),
                    mode: CliMode::Live(default_live_settings()),
                    ..base()
                },
            ),
            (
                "output dir",
                cli_args(&[
                    "--live",
                    "--allow-unauthenticated-nats",
                    "--output-dir",
                    "/data/post_trade/kuru",
                ]),
                CliArgs {
                    output_dir: Some(PathBuf::from("/data/post_trade/kuru")),
                    mode: CliMode::Live(default_live_settings()),
                    ..base()
                },
            ),
            (
                "disable kuru2 reconcile",
                cli_args(&[
                    "--live",
                    "--allow-unauthenticated-nats",
                    "--disable-kuru2-reconcile",
                ]),
                CliArgs {
                    mode: CliMode::Live(ShadowLiveSettings {
                        disable_kuru2_reconcile: true,
                        ..default_live_settings()
                    }),
                    ..base()
                },
            ),
        ];
        let mut failures = Vec::new();
        for (label, args, expected) in cases {
            match CliArgs::parse(args.clone()) {
                Ok(parsed) if parsed == expected => {}
                Ok(parsed) => failures.push(format!(
                    "{label}: {args:?}\n  expected: {expected:?}\n  parsed:   {parsed:?}"
                )),
                Err(error) => failures.push(format!("{label}: {args:?}: {error}")),
            }
        }
        assert_no_failed_rows(&failures);

        let unauth_err =
            CliArgs::parse(cli_args(&["--live", "--nats-url", "nats://127.0.0.1:4222"]))
                .expect_err("--live without NATS credentials should fail");
        assert!(
            unauth_err
                .to_string()
                .contains("--allow-unauthenticated-nats"),
            "unexpected error: {unauth_err}"
        );

        let token_live = CliArgs::parse(cli_args(&[
            "--live",
            "--nats-url",
            "nats://tok123@127.0.0.1:4222",
        ]))
        .expect("--live with token auth should succeed");
        assert_eq!(
            token_live.mode,
            CliMode::Live(ShadowLiveSettings {
                nats_label: "nats://***@127.0.0.1:4222".to_owned(),
                nats_addr: "tok123@127.0.0.1:4222".to_owned(),
                ..default_live_settings()
            })
        );
    }

    /// Fails once for a whole table, listing every row that failed, so one
    /// run shows them all.
    fn assert_no_failed_rows(failures: &[String]) {
        assert!(
            failures.is_empty(),
            "{} table row(s) failed:\n\n{}",
            failures.len(),
            failures.join("\n\n")
        );
    }

    #[test]
    fn rejects_invalid_cli_args() {
        let mut failures = Vec::new();
        for (label, args, message) in [
            ("missing mode", cli_args(&[]), "choose exactly one mode"),
            (
                "missing strategy path",
                ["--config", "bot.json", "--validate-only"]
                    .map(str::to_owned)
                    .to_vec(),
                "missing --strategy <PATH>",
            ),
            (
                "conflicting modes",
                ["--config", "bot.json", "--validate-only", "--dry-run"]
                    .map(str::to_owned)
                    .to_vec(),
                "choose only one mode",
            ),
            (
                "invalid prod strategy id",
                [
                    "--config",
                    "bot.json",
                    "--dry-run",
                    "--prod-strategy-id",
                    "prod",
                ]
                .map(str::to_owned)
                .to_vec(),
                "--prod-strategy-id requires an unsigned integer",
            ),
        ] {
            match CliArgs::parse(args.clone()) {
                Ok(_) => failures.push(format!("{label}: {args:?} should not parse")),
                Err(error) if error.to_string().contains(message) => {}
                Err(error) => failures.push(format!(
                    "{label}: {args:?}: expected {message:?} in {:?}",
                    error.to_string()
                )),
            }
        }
        assert_no_failed_rows(&failures);
    }

    /// The settings hold the address with its credentials, for `CONNECT`;
    /// their label and their `Debug` carry neither password nor token.
    #[test]
    fn nats_credentials_never_show_in_the_settings_label_or_debug() {
        let settings = ShadowLiveSettings {
            nats_label: redact_nats_url("nats://bot:s3cret@127.0.0.1:4222"),
            nats_addr: parse_nats_url("nats://bot:s3cret@127.0.0.1:4222")
                .unwrap()
                .address(),
            ..ShadowLiveSettings::default()
        };
        assert_eq!(settings.nats_addr, "bot:s3cret@127.0.0.1:4222");
        assert_eq!(settings.nats_label, "nats://bot:***@127.0.0.1:4222");
        let debug = format!("{settings:?}");
        assert!(!debug.contains("s3cret"), "{debug}");
    }

    #[test]
    fn read_config_loads_strategy_from_cli_strategy_path() {
        let dir = test_dir("bot-runtime-cli-strategy-path");
        let strategy_path = dir.join("strategy.json");
        let runtime_path = dir.join("runtime.json");
        std::fs::write(&strategy_path, strategy_json()).unwrap();
        std::fs::write(&runtime_path, runtime_config_without_strategy_json()).unwrap();

        let config = read_config(
            &runtime_path,
            &strategy_path,
            &ValidationRegistry::default(),
        )
        .unwrap();

        assert_eq!(config.strategy.actors.len(), 1);
        assert_eq!(config.strategy.signals.len(), 1);
    }

    #[test]
    fn read_config_preserves_order_reference_entries_for_validation() {
        let dir = test_dir("bot-runtime-order-references");
        let strategy_path = dir.join("strategy.json");
        let runtime_path = dir.join("runtime.json");
        std::fs::write(&runtime_path, runtime_config_without_strategy_json()).unwrap();
        let load = |entries: &str| {
            let strategy = strategy_json().replacen(
                '{',
                &format!(r#"{{"order_reference_price": {{{entries}}},"#),
                1,
            );
            std::fs::write(&strategy_path, strategy).unwrap();
            read_config(
                &runtime_path,
                &strategy_path,
                &ValidationRegistry::default(),
            )
        };
        for (entries, instrument) in [
            (
                r#""KURU2.XAUT0USDC":"Midpoint:other","KURU2.XAUT0USDC":"Midpoint:fair""#,
                "KURU2.XAUT0USDC",
            ),
            (
                r#""KURU.XAUT0USDC":"Midpoint:other","KURU1.XAUT0USDC":"Midpoint:fair""#,
                "KURU1.XAUT0USDC",
            ),
        ] {
            let error = load(entries).unwrap_err();
            assert!(
                error.to_string().contains(&format!(
                    "strategy: conflicting order_reference_price for {instrument}"
                )),
                "{error}"
            );
        }
        load(r#""KURU2.XAUT0USDC":"Midpoint:fair","KURU2.XAUT0USDC":"Midpoint:fair""#).unwrap();
    }

    #[test]
    fn read_config_rejects_inline_strategy() {
        let dir = test_dir("bot-runtime-inline-strategy");
        let runtime_path = dir.join("runtime.json");
        let strategy_path = dir.join("strategy.json");
        std::fs::write(&runtime_path, runtime_config_json()).unwrap();
        std::fs::write(&strategy_path, strategy_json()).unwrap();

        let error = read_config(
            &runtime_path,
            &strategy_path,
            &ValidationRegistry::default(),
        )
        .unwrap_err();

        assert!(error.to_string().contains("must not embed strategy"));
    }

    #[test]
    fn run_output_defaults_to_the_strategy_name_under_the_output_root() {
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();

        let output = run_output(&config, None).unwrap();
        assert_eq!(output.dir, PathBuf::from("/data/post_trade/test"));
        assert!(
            output.session_id.starts_with("test-"),
            "{}",
            output.session_id
        );
        assert_eq!(
            output.strategy_log(),
            output
                .dir
                .join(format!("{}-strategy_log.jsonl", output.session_id))
        );

        let output = run_output(&config, Some(Path::new("/tmp/kuru"))).unwrap();
        assert_eq!(output.dir, PathBuf::from("/tmp/kuru"));
    }

    /// A run's files in a fresh test directory.
    pub(crate) fn test_output() -> RunOutput {
        RunOutput::new(test_dir("run-output"), "test")
    }

    /// An envelope meta as the live stream carries it, for the sequence the
    /// gap tracker reads.
    pub(in crate::bot) fn envelope_meta(
        instrument: &str,
        publisher_sequence: Option<u64>,
        session: &str,
    ) -> EnvelopeMeta {
        EnvelopeMeta {
            feed_id: instrument.to_owned(),
            exchange: "OKX".to_owned(),
            instrument: InstrumentId::from(instrument),
            channel: "default".to_owned(),
            market_type: None,
            source_sequence: None,
            publisher_sequence,
            publisher_session_id: Some(session.to_owned()),
            event_ts_ns: None,
            received_ts_ns: None,
            normalized_ts_ns: None,
            published_ts_ns: None,
        }
    }

    fn gap_test_engine() -> MarketDataEngine {
        MarketDataEngine::from_signal_configs(
            &[],
            [InstrumentId::from("OKX.TEST")],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    /// Every recorder numbers its envelopes per instrument from zero, one up
    /// per envelope, so a jump is Core NATS having dropped something.
    #[test]
    fn a_publisher_sequence_gap_holds_its_feed_invalid_then_releases_it() {
        let mut market_data = gap_test_engine();
        let mut sequences = FeedSequences::default();
        let okx = InstrumentId::from("OKX.TEST");
        let now = 1_000_000_000_000;
        let observe = |sequences: &mut FeedSequences,
                       market_data: &mut MarketDataEngine,
                       sequence: u64,
                       at: u64| {
            let meta = envelope_meta("OKX.TEST", Some(sequence), "okx-7-1790000000000000000");
            sequences.observe(market_data, &meta, at)
        };

        // The first envelope has nothing to compare against, and the ones
        // that follow it in order change nothing.
        assert_eq!(observe(&mut sequences, &mut market_data, 40, now), None);
        assert_eq!(observe(&mut sequences, &mut market_data, 41, now), None);
        assert!(!market_data.feed_is_gapped(&okx));

        let hold = observe(&mut sequences, &mut market_data, 44, now).expect("a gap holds");
        assert_eq!(
            hold.message,
            "feed OKX.TEST lost 2 messages: publisher_sequence went from 41 to 44 on \
             publisher_session_id okx-7-1790000000000000000; cancelling open orders and \
             holding for 10s"
        );
        assert!(hold.holds);
        assert_eq!(hold.trigger, ActionTriggerType::FeedGap);
        assert!(market_data.feed_is_gapped(&okx));
        assert!(!market_data.feed_is_valid(&okx));

        // Data keeps being applied while the feed is held, and a second gap
        // inside the hold only pushes it out.
        assert_eq!(observe(&mut sequences, &mut market_data, 45, now), None);
        let again = observe(&mut sequences, &mut market_data, 47, now + 5_000_000_000)
            .expect("a second gap holds");
        assert!(again.message.contains("lost 1 message:"));

        assert!(
            sequences
                .release_expired(&mut market_data, now + FEED_GAP_HOLD_NS)
                .is_empty(),
            "the second gap put the hold out to its own deadline"
        );
        assert!(market_data.feed_is_gapped(&okx));

        // Without a book update after the gap, expiry alone must not release it.
        assert!(
            sequences
                .release_expired(&mut market_data, now + 5_000_000_000 + FEED_GAP_HOLD_NS)
                .is_empty(),
            "a quiet feed stays held until a book update arrives"
        );
        assert!(market_data.feed_is_gapped(&okx));

        let at = now + 5_000_000_000 + FEED_GAP_HOLD_NS;
        let meta = envelope_meta("OKX.TEST", Some(48), "okx-7-1790000000000000000");
        sequences.observe(&mut market_data, &meta, at);
        sequences.prepare_packet(
            &mut market_data,
            MarketDataPacket::book_snapshot(monte_engine::BookSnapshot::new(
                at,
                "OKX.TEST",
                vec![monte_feed::FeedBookLevel::aggregate(99.0, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(101.0, 1.0)],
            )),
            Some(&meta),
            at,
            &mut FeedSilence::default(),
        );
        let released =
            sequences.release_expired(&mut market_data, now + 5_000_000_000 + FEED_GAP_HOLD_NS);
        assert_eq!(
            released
                .iter()
                .map(|hold| hold.message.as_str())
                .collect::<Vec<_>>(),
            ["feed OKX.TEST valid again after its 10s hold for lost messages"]
        );
        assert!(!released[0].holds);
        assert!(!market_data.feed_is_gapped(&okx));
        // Releasing an already released feed reports nothing.
        assert!(
            sequences
                .release_expired(&mut market_data, now + 60_000_000_000)
                .is_empty()
        );
    }

    /// A restarted Kraken Futures feed logs one hold and, once its book is
    /// back, one release, and never that it is not held in between. A feed that
    /// started over after losing its recorder reports its own recovery instead.
    #[test]
    fn a_kraken_futures_restart_logs_its_hold_and_its_release() {
        let id = InstrumentId::from("KRAKEN.XAUUSDP");
        let now = 1_000_000_000_000;
        let trade = |at| {
            monte_engine::MarketDataUpdate::trade_update(
                id.clone(),
                monte_feed::TradeUpdate::new(at, monte_core::Side::Buy, 2400.5, 0.1),
            )
        };
        let book = |at| {
            monte_engine::MarketDataUpdate::book_snapshot(monte_engine::BookSnapshot::new(
                at,
                id.clone(),
                vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
            ))
        };
        for lost_recorder in [false, true] {
            let mut market_data = MarketDataEngine::from_signal_configs(
                &[],
                [id.clone()],
                &SignalRegistry::with_builtins(),
            )
            .unwrap();
            let mut sequences = FeedSequences::default();
            let mut silence = FeedSilence::default();
            let mut messages = Vec::new();
            for (session, sequence, update) in [
                ("old", 7, book(now)),
                ("new", 0, trade(now + 1)),
                ("new", 1, trade(now + 2)),
                ("new", 2, book(now + 3)),
                ("new", 3, trade(now + 4)),
            ] {
                let at = update.timestamp();
                let meta = envelope_meta(id.as_str(), Some(sequence), session);
                let observed = sequences.observe(&mut market_data, &meta, at);
                messages.extend(observed.map(|hold| hold.message));
                let gapped_before = market_data.feed_is_gapped(&id);
                sequences.prepare_packet(
                    &mut market_data,
                    MarketDataPacket::single(update),
                    Some(&meta),
                    at,
                    &mut silence,
                );
                let change = sequences.restarted_feed_change(&market_data, &id, gapped_before);
                messages.extend(change.map(|hold| hold.message));
                if lost_recorder && session == "old" {
                    market_data.set_feed_gapped(&id, true);
                    sequences.restart(&id, feed_silence::RestartNeeds::Book);
                    sequences.mark_reseeding(id.clone());
                }
            }
            let expected: &[&str] = if lost_recorder {
                &["feed KRAKEN.XAUUSDP receiving again; holding until it has a new book"]
            } else {
                &[
                    "feed KRAKEN.XAUUSDP publisher session changed from old to new (a recorder \
                     restart or resync)",
                    "feed KRAKEN.XAUUSDP restarted without its book; cancelling open orders and \
                     holding until the book arrives",
                    "feed KRAKEN.XAUUSDP has its book again after a restart; no longer held for it",
                ]
            };
            assert_eq!(messages, expected, "lost_recorder={lost_recorder}");
        }
    }

    /// A new session numbers from zero, so one first seen past zero lost its
    /// opening envelopes, which for the proposed channel's resync is the
    /// snapshot that re-seeds the feed.
    #[test]
    fn a_new_session_first_seen_past_zero_is_a_gap() {
        let mut market_data = gap_test_engine();
        let mut sequences = FeedSequences::default();
        let now = 1_000_000_000_000;
        let first = envelope_meta("OKX.TEST", Some(900), "okx-7-1");
        assert_eq!(sequences.observe(&mut market_data, &first, now), None);

        let late = envelope_meta("OKX.TEST", Some(2), "okx-8-2");
        let hold = sequences
            .observe(&mut market_data, &late, now)
            .expect("the session's first two envelopes were lost");
        assert_eq!(
            hold.message,
            "feed OKX.TEST lost 2 messages: publisher_sequence began a new session at 2 on \
             publisher_session_id okx-8-2; cancelling open orders and holding for 10s"
        );
        assert!(market_data.feed_is_gapped(&InstrumentId::from("OKX.TEST")));
    }

    /// A recorder that restarted numbers from zero again, and a repeated or
    /// reordered envelope is not a loss: neither holds the feed.
    #[test]
    fn a_restarted_publisher_or_a_repeat_is_not_a_gap() {
        let mut market_data = gap_test_engine();
        let mut sequences = FeedSequences::default();
        let okx = InstrumentId::from("OKX.TEST");
        let now = 1_000_000_000_000;
        let observe = |sequences: &mut FeedSequences,
                       market_data: &mut MarketDataEngine,
                       sequence: u64,
                       session: &str| {
            let meta = envelope_meta("OKX.TEST", Some(sequence), session);
            sequences.observe(market_data, &meta, now)
        };

        assert_eq!(
            observe(&mut sequences, &mut market_data, 900, "okx-7-1"),
            None
        );
        assert!(
            sequences.reseeding().is_empty(),
            "a first session is no restart"
        );
        // A new session starting far below the old sequence is a restart,
        // whose next book snapshot re-seeds the feed.
        let warning = observe(&mut sequences, &mut market_data, 0, "okx-8-2")
            .expect("a session change is reported");
        assert!(
            !warning.holds,
            "a restart is not a loss, so the feed is not held"
        );
        assert_eq!(
            warning.message,
            "feed OKX.TEST publisher session changed from okx-7-1 to okx-8-2 (a recorder \
             restart or resync); the feed is not held"
        );
        assert!(sequences.reseeding().contains(&okx));
        assert_eq!(
            observe(&mut sequences, &mut market_data, 1, "okx-8-2"),
            None
        );
        // A repeat, and a reordering behind the furthest seen.
        assert_eq!(
            observe(&mut sequences, &mut market_data, 1, "okx-8-2"),
            None
        );
        assert_eq!(
            observe(&mut sequences, &mut market_data, 2, "okx-8-2"),
            None
        );
        assert!(observe(&mut sequences, &mut market_data, 1, "okx-8-2").is_none());
        assert!(!market_data.feed_is_gapped(&okx));
        // The furthest sequence still stands, so the next real gap is measured
        // from it rather than from the reordered one.
        let hold = observe(&mut sequences, &mut market_data, 5, "okx-8-2").expect("a gap holds");
        assert!(hold.message.contains("lost 2 messages"), "{}", hold.message);
    }

    /// A venue that publishes no sequence cannot be checked, and an
    /// instrument the strategy does not read has no feed to hold.
    #[test]
    fn a_feed_with_no_sequence_or_no_feed_is_never_held() {
        let mut market_data = gap_test_engine();
        let mut sequences = FeedSequences::default();
        let okx = InstrumentId::from("OKX.TEST");
        let now = 1_000_000_000_000;

        let no_sequence = envelope_meta("OKX.TEST", None, "okx-7-1");
        assert_eq!(sequences.observe(&mut market_data, &no_sequence, now), None);
        assert!(!market_data.feed_is_gapped(&okx));

        let other = InstrumentId::from("OKX.UNREAD");
        let first = envelope_meta("OKX.UNREAD", Some(1), "okx-7-1");
        let jumped = envelope_meta("OKX.UNREAD", Some(9), "okx-7-1");
        assert_eq!(sequences.observe(&mut market_data, &first, now), None);
        assert_eq!(
            sequences.observe(&mut market_data, &jumped, now),
            None,
            "an instrument with no feed is never held"
        );
        assert!(!market_data.feed_is_gapped(&other));
    }

    /// Every mode change is logged once, whatever made it: here the startup
    /// mode and then a control command. Logging one marks status dirty so the
    /// viewer sees the new mode.
    #[test]
    fn mode_changes_are_logged_once_each() {
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();

        runtime.apply_initial_mode(Some(StrategyMode::Stopped));
        runtime.status_dirty = false;
        runtime.log_mode_and_feed_changes(1);
        assert!(runtime.status_dirty);
        runtime.status_dirty = false;
        runtime.log_mode_and_feed_changes(2);
        assert!(!runtime.status_dirty);

        strategy_control::apply_control_command(
            &mut runtime.runner.engine,
            None,
            &strategy_control::StrategyControlCommand::SetMode {
                mode: "normal".to_owned(),
            },
        )
        .unwrap();
        let changes = runtime.runner.engine.take_mode_changes();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].cause.code(), "control_command");
        assert_eq!(
            changes[0].message(),
            "strategy mode Stopped -> Normal: set by control command"
        );
    }

    /// The sequence belongs to the envelope, not to the packet: an envelope
    /// whose updates normalize to nothing carries no packet, as a Hyperliquid
    /// bbo does, and skipping it would read the next envelope as a loss.
    #[test]
    fn an_envelope_without_a_packet_still_accounts_for_its_sequence() {
        use monte_engine::MarketDataUpdate;
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        let okx = InstrumentId::from("OKX.XAUUSDTP");
        let envelope = |sequence: u64, packet: Option<MarketDataPacket>| ParsedEnvelope {
            meta: envelope_meta("OKX.XAUUSDTP", Some(sequence), "okx-7-1"),
            packet,
        };
        let snapshot = || {
            Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                monte_engine::BookSnapshot::new(
                    now_timestamp_ns(),
                    "OKX.XAUUSDTP",
                    vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
                ),
            )))
        };
        let triggers = |cycles: &[StrategyEngineCycle]| {
            cycles
                .iter()
                .flat_map(|cycle| &cycle.action_records)
                .map(|record| record.trigger_type)
                .collect::<Vec<_>>()
        };

        runtime
            .on_envelope(envelope(1, snapshot()), now_timestamp_ns())
            .unwrap();
        runtime
            .on_envelope(envelope(2, None), now_timestamp_ns())
            .unwrap();
        let cycles = runtime
            .on_envelope(envelope(3, snapshot()), now_timestamp_ns())
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_gapped(&okx));
        assert!(
            !triggers(&cycles).contains(&ActionTriggerType::FeedGap),
            "an envelope that normalizes to nothing is not a lost message"
        );

        // A sequence that really skips is still caught.
        runtime
            .on_envelope(envelope(6, snapshot()), now_timestamp_ns())
            .unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_gapped(&okx));

        // Releasing happens on the loop's clock, where no packet follows to
        // publish the status, so the release has to report itself.
        let past_hold = now_timestamp_ns() + FEED_GAP_HOLD_NS;
        assert!(runtime.release_expired_feed_holds(past_hold));
        assert!(!runtime.runner.engine.market_data.feed_is_gapped(&okx));
        assert!(!runtime.release_expired_feed_holds(past_hold));
    }

    #[test]
    fn external_hold_is_visible_in_status_without_changing_the_operator_mode() {
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        let runner = &mut runtime.runner;
        let context = strategy_control::StrategyStatusContext {
            strategy_id: "test".into(),
            prod_strategy_id: 0,
            session_id: "test".into(),
            status_subject: String::new(),
            control_subject: String::new(),
            wallet_monitors: Vec::new(),
        };
        let snapshot = |engine: &StrategyEngine| {
            strategy_control::build_status_snapshot(
                engine,
                &context,
                1,
                1,
                None,
                Default::default(),
                &Default::default(),
            )
        };
        let before = serde_json::to_value(snapshot(&runner.engine)).unwrap();
        assert!(before.get("active_holds").is_none());
        let key = runner.engine.strategy.register_hold("connection");
        runner.hold(key, 1).unwrap();
        runner.engine.strategy.state.reset_to_normal();
        let held = snapshot(&runner.engine);
        assert_eq!(held.mode, "Stopped");
        assert_eq!(held.active_holds, ["connection"]);
        assert_eq!(runner.engine.strategy.state.mode, StrategyMode::Normal);
    }

    fn timed_event_triggers(cycles: &[StrategyEngineCycle]) -> Vec<ActionTriggerType> {
        cycles
            .iter()
            .flat_map(|cycle| &cycle.action_records)
            .map(|record| record.trigger_type)
            .collect()
    }

    fn submits(cycles: &[StrategyEngineCycle]) -> usize {
        cycles
            .iter()
            .flat_map(|cycle| &cycle.order_requests)
            .filter(|request| matches!(request, OrderRequest::Submit(_)))
            .count()
    }

    /// A strategy paused for an invalid PnL mark resumes on the loop's own
    /// clock once the mark has been valid for the resume delay, with no packet
    /// to run the cycle.
    #[test]
    fn a_paused_strategy_resumes_at_its_deadline_without_a_packet() {
        use monte_engine::MarketDataUpdate;
        let mut config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        config
            .strategy
            .pnl_monitor_params
            .pnl_mark_resume_delay_seconds = Some(5.0);
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        runtime.runner.engine.strategy.state.mode = StrategyMode::Normal;
        let start_ns = now_timestamp_ns();
        let snapshot = |instrument: &str| {
            MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                monte_engine::BookSnapshot::new(
                    start_ns,
                    instrument,
                    vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
                ),
            ))
        };
        let lifecycle = ActionLifecycleTimestamps::default();

        // KURU, whose midpoint is the PnL mark, arrives last.
        for (offset_ns, instrument) in [
            (0, "OKX.XAUUSDTP"),
            (1_000, "BINANCE.XAUTUSDTP"),
            (2_000, "KURU2.XAUT0USDC"),
        ] {
            runtime
                .on_market_data_packet(snapshot(instrument), start_ns + offset_ns, lifecycle, None)
                .unwrap();
        }
        assert_eq!(
            runtime.runner.engine.strategy.state.mode,
            StrategyMode::NormalPaused
        );
        let deadline_ns = start_ns + 2_000 + 5_000_000_000;
        // The markout timer is always scheduled, so it, not the deadline, is
        // the earliest timed event. The deadline is what this test is about.
        assert_eq!(runtime.runner.engine.next_deadline_ns(), Some(deadline_ns));
        assert!(
            runtime
                .next_timed_event_ns()
                .is_some_and(|ns| ns <= deadline_ns)
        );

        assert!(runtime.on_timed_event(deadline_ns - 1).unwrap().is_empty());
        let cycles = runtime.on_timed_event(deadline_ns).unwrap();

        assert_eq!(
            runtime.runner.engine.strategy.state.mode,
            StrategyMode::Normal
        );
        assert!(submits(&cycles) > 0, "the resumed strategy quotes");
        assert!(
            timed_event_triggers(&cycles)
                .iter()
                .all(|trigger| *trigger == ActionTriggerType::PnlMarkResume)
        );
        assert_eq!(runtime.runner.engine.next_deadline_ns(), None);
    }

    /// Releasing a feed's hold for lost messages owes the strategy a cycle,
    /// due at once, so it quotes again without waiting for a packet.
    #[test]
    fn a_released_feed_hold_runs_a_cycle_that_quotes_again() {
        use monte_engine::MarketDataUpdate;
        let mut config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        config
            .strategy
            .pnl_monitor_params
            .pnl_mark_resume_delay_seconds = Some(0.0);
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        runtime.runner.engine.strategy.state.mode = StrategyMode::Normal;
        let start_ns = now_timestamp_ns();
        let envelope = |instrument: &str, sequence: u64| ParsedEnvelope {
            meta: envelope_meta(instrument, Some(sequence), "session-1"),
            packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                monte_engine::BookSnapshot::new(
                    start_ns,
                    instrument,
                    vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
                ),
            ))),
        };
        for instrument in ["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"] {
            runtime
                .on_envelope(envelope(instrument, 1), start_ns)
                .unwrap();
        }
        runtime.poll_venue().unwrap();
        // OKX skips two messages: held, and every open order cancelled.
        let cycles = runtime
            .on_envelope(envelope("OKX.XAUUSDTP", 4), start_ns + 1_000)
            .unwrap();
        assert!(timed_event_triggers(&cycles).contains(&ActionTriggerType::FeedGap));
        for action in cycles.iter().flat_map(|cycle| &cycle.action_records) {
            let trigger = action.market_data_trigger.as_ref().unwrap();
            assert_eq!(trigger.instrument.as_str(), "OKX.XAUUSDTP");
            assert_eq!(trigger.publisher_sequence, Some(4));
        }
        runtime.poll_venue().unwrap();
        let hold_expiry_ns = start_ns + 1_000 + FEED_GAP_HOLD_NS;
        assert_eq!(
            runtime.feed_sequences.next_hold_expiry_ns(),
            Some(hold_expiry_ns)
        );
        assert!(
            runtime
                .next_wakeup_ns()
                .is_some_and(|ns| ns <= hold_expiry_ns),
            "the loop wakes no later than the hold running out"
        );

        let released_ns = start_ns + 1_000 + FEED_GAP_HOLD_NS;
        assert!(runtime.release_expired_feed_holds(released_ns));
        assert_eq!(runtime.next_timed_event_ns(), Some(0), "due at once");
        let cycles = runtime.on_timed_event(released_ns).unwrap();

        assert!(submits(&cycles) > 0, "the strategy quotes again");
        assert!(
            timed_event_triggers(&cycles)
                .iter()
                .all(|trigger| *trigger == ActionTriggerType::FeedHoldReleased)
        );
        assert!(
            cycles
                .iter()
                .flat_map(|cycle| &cycle.action_records)
                .all(|action| action.market_data_trigger.is_none())
        );
        assert!(!runtime.feed_sequences.release_cycle_due);
        assert_eq!(runtime.runner.engine.next_deadline_ns(), None);
    }

    #[test]
    fn data_older_than_thirty_seconds_marks_its_feed_stale_until_it_has_caught_up() {
        let mut market_data = MarketDataEngine::from_signal_configs(
            &[],
            [InstrumentId::from("OKX.TEST")],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let okx = InstrumentId::from("OKX.TEST");
        let now = 1_000_000_000_000;
        let update = |age_ns: u64| {
            MarketDataPacket::book_update(
                "OKX.TEST",
                monte_feed::BookUpdate::new(now - age_ns, monte_core::Side::Buy, 1.0, 1.0, 0.0),
            )
        };

        assert_eq!(
            update_feed_age(&mut market_data, &update(STALE_FEED_AGE_NS), None, now),
            None
        );
        assert_eq!(
            update_feed_age(&mut market_data, &update(STALE_FEED_AGE_NS + 1), None, now),
            Some(feed_age_change_to_hold(
                crate::live_feed_health::FeedAgeChange::Stale {
                    instrument: okx.clone(),
                    age_ns: STALE_FEED_AGE_NS + 1,
                    stale_limit_ns: STALE_FEED_AGE_NS,
                }
            ))
        );
        assert!(market_data.feed_is_stale(&okx));
        assert!(!market_data.feed_is_valid(&okx));
        // Still old: no change to report.
        assert_eq!(
            update_feed_age(&mut market_data, &update(60_000_000_000), None, now),
            None
        );
        // Back inside the stale limit but still working through a backlog:
        // the feed stays stale until it has caught up.
        assert_eq!(
            update_feed_age(&mut market_data, &update(29_400_000_000), None, now),
            None
        );
        assert_eq!(
            update_feed_age(&mut market_data, &update(FRESH_FEED_AGE_NS), None, now),
            None
        );
        assert!(market_data.feed_is_stale(&okx));
        assert_eq!(
            update_feed_age(&mut market_data, &update(FRESH_FEED_AGE_NS - 1), None, now),
            Some(feed_age_change_to_hold(
                crate::live_feed_health::FeedAgeChange::Fresh {
                    instrument: okx.clone(),
                    age_ns: FRESH_FEED_AGE_NS - 1,
                    fresh_limit_ns: FRESH_FEED_AGE_NS,
                }
            ))
        );
        assert!(!market_data.feed_is_stale(&okx));
        // A fresh feed tolerates data up to the stale limit.
        assert_eq!(
            update_feed_age(&mut market_data, &update(STALE_FEED_AGE_NS), None, now),
            None
        );
        // An instrument the strategy has no feed for is never marked.
        let other = MarketDataPacket::book_update(
            "OTHER.TEST",
            monte_feed::BookUpdate::new(1, monte_core::Side::Buy, 1.0, 1.0, 0.0),
        );
        assert_eq!(update_feed_age(&mut market_data, &other, None, now), None);
    }

    /// An on-chain packet runs on the recorder's receive time, but its data is
    /// as old as its block: a recorder handed old blocks by a lagging RPC node
    /// receives them, and stamps them, late. The block time in the envelope
    /// is what marks the feed stale.
    #[test]
    fn an_onchain_feed_ages_by_block_time_not_receive_time() {
        let kuru = InstrumentId::from("KURU2.MONUSDC");
        let mut market_data = MarketDataEngine::from_signal_configs(
            &[],
            [kuru.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let now = 1_000_000_000_000;
        let block_ns = now - STALE_FEED_AGE_NS - 10_000_000_000;
        let received = MarketDataPacket::book_update(
            "KURU2.MONUSDC",
            monte_feed::BookUpdate::new(now, monte_core::Side::Buy, 1.0, 1.0, 0.0),
        );
        let envelope = EnvelopeMeta {
            feed_id: "KURU2.MONUSDC.default".to_owned(),
            exchange: "KURU2".to_owned(),
            instrument: kuru.clone(),
            channel: "default".to_owned(),
            market_type: None,
            source_sequence: None,
            publisher_sequence: Some(1),
            publisher_session_id: None,
            event_ts_ns: Some(block_ns),
            received_ts_ns: Some(now),
            normalized_ts_ns: Some(block_ns),
            published_ts_ns: None,
        };

        assert_eq!(
            update_feed_age(&mut market_data, &received, Some(&envelope), now),
            Some(feed_age_change_to_hold(
                crate::live_feed_health::FeedAgeChange::Stale {
                    instrument: kuru.clone(),
                    age_ns: now - block_ns,
                    stale_limit_ns: STALE_FEED_AGE_NS,
                }
            ))
        );
        assert!(market_data.feed_is_stale(&kuru));
    }

    /// A stale feed must not leave quotes resting at prices the strategy can
    /// no longer see: every open order is cancelled, nothing is quoted while
    /// it is stale, and the strategy requotes once it is fresh, in its mode.
    #[test]
    fn a_crossed_book_cancels_open_orders_and_the_strategy_requotes_once_it_uncrosses() {
        use monte_engine::MarketDataUpdate;
        let mut config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        config
            .strategy
            .pnl_monitor_params
            .pnl_mark_resume_delay_seconds = Some(0.0);
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        runtime.runner.engine.strategy.state.mode = StrategyMode::Normal;
        let lifecycle = ActionLifecycleTimestamps::default();
        let open_orders = |runtime: &ShadowRuntime| {
            runtime
                .runner
                .engine
                .order_manager
                .orders()
                .values()
                .filter(|order| order.is_open())
                .count()
        };
        let snapshot = |instrument: &str, bid: f64, ask: f64| {
            MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                monte_engine::BookSnapshot::new(
                    now_timestamp_ns(),
                    instrument,
                    vec![monte_feed::FeedBookLevel::aggregate(bid, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(ask, 1.0)],
                ),
            ))
        };

        for instrument in ["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"] {
            runtime
                .on_market_data_packet(
                    snapshot(instrument, 2400.0, 2401.0),
                    now_timestamp_ns(),
                    lifecycle,
                    None,
                )
                .unwrap();
        }
        runtime.poll_venue().unwrap();
        assert!(open_orders(&runtime) > 0, "a seeded strategy quotes");

        // The traded book's best bid moves above its best ask. A seeded
        // order-by-order feed takes a whole book only from its recorder after
        // a publisher session change, so the cross arrives that way.
        runtime
            .feed_sequences
            .mark_reseeding(InstrumentId::from("KURU2.XAUT0USDC"));
        let crossed = MarketDataPacket::single(MarketDataUpdate::kuru2_order_book_snapshot(
            monte_engine::BookSnapshot::new(
                now_timestamp_ns(),
                "KURU2.XAUT0USDC",
                vec![monte_feed::FeedBookLevel::aggregate(2402.0, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
            ),
        ));
        let cycles = runtime
            .on_market_data_packet(crossed, now_timestamp_ns(), lifecycle, None)
            .unwrap();
        let records = cycles
            .iter()
            .flat_map(|cycle| &cycle.action_records)
            .collect::<Vec<_>>();
        assert!(!records.is_empty());
        assert!(
            records
                .iter()
                .all(|record| record.action_type == ActionType::Cancel
                    && record.trigger_type == monte_post_trade::ActionTriggerType::CrossedBook)
        );
        runtime.poll_venue().unwrap();
        assert_eq!(open_orders(&runtime), 0, "every open order is cancelled");
        assert!(!runtime.runner.engine.feeds_valid());

        // A reference feed moving quotes nothing while the book is crossed.
        runtime
            .on_market_data_packet(
                snapshot("OKX.XAUUSDTP", 2405.0, 2406.0),
                now_timestamp_ns(),
                lifecycle,
                None,
            )
            .unwrap();
        runtime.poll_venue().unwrap();
        assert_eq!(open_orders(&runtime), 0, "nothing is quoted while crossed");

        // An uncrossed book, again from the recorder, releases the hold.
        runtime
            .feed_sequences
            .mark_reseeding(InstrumentId::from("KURU2.XAUT0USDC"));
        let uncrossed = MarketDataPacket::single(MarketDataUpdate::kuru2_order_book_snapshot(
            monte_engine::BookSnapshot::new(
                now_timestamp_ns(),
                "KURU2.XAUT0USDC",
                vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
            ),
        ));
        runtime
            .on_market_data_packet(uncrossed, now_timestamp_ns(), lifecycle, None)
            .unwrap();
        runtime.poll_venue().unwrap();
        assert!(runtime.runner.engine.feeds_valid());
        assert!(open_orders(&runtime) > 0, "the strategy quotes again");
    }

    /// A runner that keeps its own graph gets notifications only for what the
    /// strategy reads, and trades the same with them. That holds too when a
    /// packet's updates are batched into one evaluation of the valuation.
    #[test]
    fn a_strategys_own_graph_notifies_only_valuations_and_pnl_marks() {
        use monte_engine::{BookSnapshot, MarketDataUpdate};
        let mut config: serde_json::Value = serde_json::from_str(runtime_config_json()).unwrap();
        let strategy = &mut config["strategy"];
        // Only a reduction such as `LinearCombination` starts a batch.
        strategy["signals"] = serde_json::json!([
            {"id": "Midpoint:traded", "type": "Midpoint", "instrument": "KURU2.XAUT0USDC"},
            {"id": "Midpoint:reference", "type": "Midpoint", "instrument": "OKX.XAUUSDTP"},
            {"id": "Midpoint:mark", "type": "Midpoint", "instrument": "KURU2.XAUT0USDC"},
            {
                "id": "LinearCombination:fair",
                "type": "LinearCombination",
                "signals": ["Midpoint:traded", "Midpoint:reference"],
                "weights": [0.5, 0.5]
            }
        ]);
        strategy["actors"][0]["valuation"] = "LinearCombination:fair".into();
        strategy["pnl_mark_signal"] = "Midpoint:mark".into();
        let config = RuntimeConfig::from_json(&config.to_string()).unwrap();
        let run = |configure: bool| {
            let mut engine = crate::build_strategy_engine_with_prod_strategy_id(
                &config,
                &SignalRegistry::with_builtins(),
                1,
            )
            .unwrap();
            if configure {
                crate::configure_signal_graph(&mut engine);
            }
            let snapshot = |timestamp, instrument, price| {
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    vec![monte_feed::FeedBookLevel::aggregate(price, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(price + 1.0, 1.0)],
                ))
            };
            let mut notified = Vec::new();
            let mut outcomes = Vec::new();
            for (timestamp, books) in [
                (1, vec![("OKX.XAUUSDTP", 2400.0)]),
                (2, vec![("BINANCE.XAUTUSDTP", 2400.0)]),
                (3, vec![("KURU2.XAUT0USDC", 2400.0)]),
                (4, vec![("KURU2.XAUT0USDC", 2450.0)]),
                // Both move the valuation, so it is batched.
                (
                    5,
                    vec![("OKX.XAUUSDTP", 2500.0), ("KURU2.XAUT0USDC", 2500.0)],
                ),
            ] {
                let updates = books
                    .into_iter()
                    .map(|(instrument, price)| snapshot(timestamp, instrument, price))
                    .collect();
                let cycle = engine
                    .on_market_data_packet(MarketDataPacket::new(updates))
                    .unwrap();
                notified.push(
                    cycle
                        .signal_notifications
                        .iter()
                        .map(|notification| notification.id.to_string())
                        .collect::<Vec<_>>(),
                );
                outcomes.push((cycle.metrics, cycle.pnl_mark_values, cycle.order_intents));
            }
            (notified, outcomes)
        };
        let (all, expected) = run(false);
        let (read, outcomes) = run(true);
        assert!(all.iter().flatten().any(|id| id == "Midpoint:reference"));
        assert_eq!(
            read.iter()
                .flatten()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            BTreeSet::from(["LinearCombination:fair", "Midpoint:mark"])
        );
        let valuations = |packet: &[String]| {
            packet
                .iter()
                .filter(|id| *id == "LinearCombination:fair")
                .count()
        };
        assert_eq!(valuations(&all[4]), 2, "evaluated for each update");
        assert_eq!(valuations(&read[4]), 1, "evaluated once for the packet");
        assert_eq!(outcomes, expected);
        assert!(!outcomes[4].2.is_empty(), "the batched packet requotes");
    }

    /// Live clocks fire on the wall clock, not with packets: a packet that
    /// arrives after a tick is due leaves it for the loop, which fires it
    /// stamped with when it did, off the grid, and `TimeClock` pulses.
    #[test]
    fn a_live_clock_fires_on_the_wall_clock_not_with_a_packet() {
        use monte_engine::MarketDataUpdate;
        let mut config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        config.strategy.signals.push(
            serde_json::from_value(serde_json::json!({
                "id": "TimeClock:100ms",
                "type": "TimeClock",
                "interval_seconds": 0.1
            }))
            .unwrap(),
        );
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        let snapshot = || {
            MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                monte_engine::BookSnapshot::new(
                    1,
                    "OKX.XAUUSDTP",
                    vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
                ),
            ))
        };
        let grid_ns = now_timestamp_ns() / 100_000_000 * 100_000_000;
        let fired = |cycles: &[StrategyEngineCycle]| {
            cycles
                .iter()
                .flat_map(|cycle| &cycle.signal_notifications)
                .any(|notification| notification.id.as_str() == "TimeClock:100ms")
        };

        // No clock runs before the first packet starts them.
        assert!(runtime.on_live_clock(grid_ns).unwrap().is_empty());
        let lifecycle = ActionLifecycleTimestamps::default();
        let cycles = runtime
            .on_market_data_packet(snapshot(), grid_ns + 30_000_123, lifecycle, None)
            .unwrap();
        assert!(!fired(&cycles));
        assert_eq!(
            runtime.event_loop.next_live_clock_ns(),
            Some(grid_ns + 100_000_000)
        );
        assert!(
            runtime
                .on_live_clock(grid_ns + 99_999_999)
                .unwrap()
                .is_empty()
        );

        // A packet that arrives with the tick overdue goes first and fires
        // nothing.
        let cycles = runtime
            .on_market_data_packet(snapshot(), grid_ns + 100_000_500, lifecycle, None)
            .unwrap();
        assert!(!fired(&cycles), "packets do not fire clocks");

        let fired_ns = grid_ns + 100_001_000;
        assert!(fired(&runtime.on_live_clock(fired_ns).unwrap()));
        assert_eq!(runtime.runner.engine.market_data.now_ns(), fired_ns);
        assert!(runtime.on_live_clock(fired_ns).unwrap().is_empty());
        assert_eq!(
            runtime.event_loop.next_live_clock_ns(),
            Some(grid_ns + 200_000_000)
        );
    }

    /// The loop waits for a message only until the next tick is due, within
    /// the socket's shortest and its usual timeout.
    #[test]
    fn the_live_loop_waits_until_the_next_clock_tick() {
        assert_eq!(live_poll_timeout(None, 1_000), LIVE_NATS_POLL_TIMEOUT);
        assert_eq!(
            live_poll_timeout(Some(1_000 + 30_000_000), 1_000),
            Duration::from_millis(30)
        );
        assert_eq!(
            live_poll_timeout(Some(1_000 + 500_000_000), 1_000),
            LIVE_NATS_POLL_TIMEOUT
        );
        assert_eq!(
            live_poll_timeout(Some(500), 1_000),
            MIN_LIVE_NATS_POLL_TIMEOUT
        );
        assert!(!live_event_due(None, 1_000));
        assert!(!live_event_due(Some(1_001), 1_000));
        assert!(live_event_due(Some(1_000), 1_000));
    }

    /// A packet runs on the one time this process received it: its `now_ns`
    /// and every action it sets off carry that time, not the recorder's
    /// timestamp, and a receive time behind the last one holds it.
    #[test]
    fn a_packet_runs_on_the_time_this_process_received_it() {
        use monte_engine::MarketDataUpdate;
        let mut config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        config
            .strategy
            .pnl_monitor_params
            .pnl_mark_resume_delay_seconds = Some(0.0);
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        runtime.runner.engine.strategy.state.mode = StrategyMode::Normal;
        let recorded_ns = now_timestamp_ns();
        let snapshot = |instrument: &str| {
            MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                monte_engine::BookSnapshot::new(
                    recorded_ns,
                    instrument,
                    vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
                ),
            ))
        };

        let mut records = Vec::new();
        for (received_ns, instrument) in [
            (recorded_ns + 1_000, "OKX.XAUUSDTP"),
            (recorded_ns + 2_000, "BINANCE.XAUTUSDTP"),
            (recorded_ns + 3_000, "KURU2.XAUT0USDC"),
        ] {
            let cycles = runtime
                .on_market_data_packet(
                    snapshot(instrument),
                    received_ns,
                    ActionLifecycleTimestamps::default(),
                    None,
                )
                .unwrap();
            assert_eq!(runtime.runner.engine.market_data.now_ns(), received_ns);
            records.extend(
                cycles
                    .into_iter()
                    .flat_map(|cycle| cycle.action_records)
                    .map(|record| (record.timestamp, received_ns)),
            );
        }
        assert!(!records.is_empty(), "a seeded strategy quotes");
        for (timestamp, received_ns) in records {
            assert_eq!(timestamp, received_ns);
        }

        // The wall clock stepped back: the packet holds the last time.
        runtime
            .on_market_data_packet(
                snapshot("OKX.XAUUSDTP"),
                recorded_ns,
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
        assert_eq!(
            runtime.runner.engine.market_data.now_ns(),
            recorded_ns + 3_000
        );
    }

    /// A trade below a resting bid proves the bid stale, so the feed removes
    /// it. The runtime takes the record to log it, leaving none to pile up.
    #[test]
    fn a_trade_through_a_resting_bid_removes_it_and_the_runtime_logs_it() {
        use monte_engine::MarketDataUpdate;
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        let lifecycle = ActionLifecycleTimestamps::default();
        let kuru = InstrumentId::from("KURU2.XAUT0USDC");
        runtime
            .on_market_data_packet(
                MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                    monte_engine::BookSnapshot::new(
                        now_timestamp_ns(),
                        kuru.clone(),
                        vec![
                            monte_feed::FeedBookLevel::new(
                                2400.0,
                                vec![monte_feed::BookOrder::new("1", 1.0)],
                            ),
                            monte_feed::FeedBookLevel::new(
                                2398.0,
                                vec![monte_feed::BookOrder::new("2", 1.0)],
                            ),
                        ],
                        vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
                    ),
                )),
                now_timestamp_ns(),
                lifecycle,
                None,
            )
            .unwrap();

        runtime
            .on_market_data_packet(
                MarketDataPacket::trade_update(
                    kuru.clone(),
                    monte_feed::TradeUpdate::new(
                        now_timestamp_ns(),
                        monte_core::Side::Sell,
                        2399.0,
                        1.0,
                    ),
                ),
                now_timestamp_ns(),
                lifecycle,
                None,
            )
            .unwrap();

        let market_data = &mut runtime.runner.engine.market_data;
        assert_eq!(market_data.feeds[&kuru].best_bid().unwrap().price, 2398.0);
        assert!(market_data.take_stale_order_removals().is_empty());
    }

    #[test]
    fn feed_cross_changes_name_the_crossed_prices() {
        let session = "crystal-4120-1790000000000000000";
        let origin = |publisher_sequence, publisher_session_id: Option<&str>| EnvelopeOrigin {
            publisher_sequence,
            publisher_session_id: publisher_session_id.map(str::to_owned),
        };
        let crossed = |origin| FeedCrossChange::Crossed {
            instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
            bid: 0.021685,
            ask: 0.021556,
            origin,
        };
        let uncrossed = |origin| FeedCrossChange::Uncrossed {
            instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
            origin,
        };
        // The envelope behind each change, named as the live stream names it:
        // the sequence counts from zero per session, so the line carries the
        // session that gives it a meaning. The pair brackets the envelopes to
        // look at for a book that crossed and later came back.
        let named = crossed(origin(Some(948_215), Some(session)));
        assert_eq!(
            named.message(),
            "feed CRYSTAL.MONUSDC crossed at publisher_sequence 948215, publisher_session_id crystal-4120-1790000000000000000: best bid 0.021685 above best ask 0.021556; cancelling open orders and holding until it uncrosses"
        );
        assert!(named.is_crossed());
        assert_eq!(
            uncrossed(origin(Some(948_402), Some(session))).message(),
            "feed CRYSTAL.MONUSDC uncrossed at publisher_sequence 948402, publisher_session_id crystal-4120-1790000000000000000"
        );
        // Whatever the envelope carried, and nothing at all in a replay.
        assert!(
            crossed(origin(Some(948_215), None))
                .message()
                .starts_with("feed CRYSTAL.MONUSDC crossed at publisher_sequence 948215: ")
        );
        assert!(
            crossed(origin(None, Some(session)))
                .message()
                .starts_with(
                    "feed CRYSTAL.MONUSDC crossed at publisher_session_id crystal-4120-1790000000000000000: "
                )
        );
        assert_eq!(
            crossed(EnvelopeOrigin::default()).message(),
            "feed CRYSTAL.MONUSDC crossed: best bid 0.021685 above best ask 0.021556; cancelling open orders and holding until it uncrosses"
        );
        assert_eq!(
            uncrossed(EnvelopeOrigin::default()).message(),
            "feed CRYSTAL.MONUSDC uncrossed"
        );
    }

    #[test]
    fn a_stale_feed_cancels_open_orders_and_the_strategy_requotes_once_it_is_fresh() {
        use monte_engine::MarketDataUpdate;
        let mut config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        // Quote as soon as the PnL mark is valid, rather than 10 s later.
        config
            .strategy
            .pnl_monitor_params
            .pnl_mark_resume_delay_seconds = Some(0.0);
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let mut runtime = ShadowRuntime::from_config(&config, sink, 0).unwrap();
        runtime.runner.engine.strategy.state.mode = StrategyMode::Normal;
        let lifecycle = ActionLifecycleTimestamps::default();
        let open_orders = |runtime: &ShadowRuntime| {
            runtime
                .runner
                .engine
                .order_manager
                .orders()
                .values()
                .filter(|order| order.is_open())
                .count()
        };
        let snapshot = |instrument: &str, timestamp| {
            MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                monte_engine::BookSnapshot::new(
                    timestamp,
                    instrument,
                    vec![monte_feed::FeedBookLevel::aggregate(2400.0, 1.0)],
                    vec![monte_feed::FeedBookLevel::aggregate(2401.0, 1.0)],
                ),
            ))
        };

        let now = now_timestamp_ns();
        for instrument in ["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"] {
            runtime
                .on_market_data_packet(
                    snapshot(instrument, now),
                    now_timestamp_ns(),
                    lifecycle,
                    None,
                )
                .unwrap();
        }
        runtime.poll_venue().unwrap();
        let quoted = open_orders(&runtime);
        assert!(quoted > 0, "a seeded strategy quotes");

        // A reference feed delivers data a minute old.
        let stale = now_timestamp_ns() - 60_000_000_000;
        let cycles = runtime
            .on_market_data_packet(
                snapshot("OKX.XAUUSDTP", stale),
                now_timestamp_ns(),
                lifecycle,
                Some(&envelope_meta("OKX.XAUUSDTP", Some(5), "session-1")),
            )
            .unwrap();
        assert!(
            cycles
                .iter()
                .flat_map(|cycle| &cycle.action_records)
                .all(|record| record.trigger_type
                    == monte_post_trade::ActionTriggerType::StaleFeed
                    && record
                        .market_data_trigger
                        .as_ref()
                        .unwrap()
                        .publisher_sequence
                        == Some(5)),
            "only the stale-feed cancels act"
        );
        runtime.poll_venue().unwrap();
        assert_eq!(open_orders(&runtime), 0, "every open order is cancelled");
        assert!(!runtime.runner.engine.feeds_valid());

        // Fresh data on another feed moves the book but quotes nothing.
        runtime
            .on_market_data_packet(
                snapshot("KURU2.XAUT0USDC", now_timestamp_ns()),
                now_timestamp_ns(),
                lifecycle,
                None,
            )
            .unwrap();
        runtime.poll_venue().unwrap();
        assert_eq!(
            open_orders(&runtime),
            0,
            "nothing is quoted while a feed is stale"
        );

        // Fresh data on the stale feed releases the hold.
        runtime
            .on_market_data_packet(
                snapshot("OKX.XAUUSDTP", now_timestamp_ns()),
                now_timestamp_ns(),
                lifecycle,
                None,
            )
            .unwrap();
        runtime.poll_venue().unwrap();
        assert!(runtime.runner.engine.feeds_valid());
        assert_eq!(
            runtime.runner.engine.strategy.state.mode,
            StrategyMode::Normal
        );
        assert_eq!(open_orders(&runtime), quoted, "the strategy requotes");
    }

    #[test]
    fn derives_shadow_subjects_from_strategy_feeds() {
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();

        assert_eq!(
            shadow_subjects(&config, &[]).unwrap(),
            vec![
                "md.binance.xautusdtp.default".to_owned(),
                "md.kuru2.xaut0usdc.default".to_owned(),
                "md.okx.xauusdtp.default".to_owned(),
            ]
        );
    }

    #[test]
    fn configured_subjects_must_give_each_feed_one_channel() {
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        let subjects = |subjects: &[&str]| {
            let subjects: Vec<_> = subjects.iter().map(|s| (*s).to_owned()).collect();
            shadow_subjects(&config, &subjects).map_err(|error| error.to_string())
        };

        // Off-chain venues publish only `default`, so a wildcard is fine.
        let allowed = ["md.kuru2.xaut0usdc.proposed", "md.binance.*.*", "md.okx.>"];
        assert_eq!(subjects(&allowed).unwrap(), allowed);
        assert!(subjects(&["md.*.*.default"]).is_ok());

        for both in [
            &["md.>"][..],
            &["md.*.*.*"],
            &[
                "md.kuru2.xaut0usdc.default",
                "md.kuru2.xaut0usdc.proposed",
                "md.binance.*.*",
                "md.okx.*.*",
            ],
        ] {
            let error = subjects(both).unwrap_err();
            assert!(
                error.contains(
                    "feed KURU2.XAUT0USDC on more than one channel \
                     (md.kuru2.xaut0usdc.default, md.kuru2.xaut0usdc.proposed)"
                ),
                "{both:?}: {error}"
            );
        }

        // Two patterns on one channel are two subscriptions, each delivered.
        for (overlap, feed, subject) in [
            (
                &["md.kuru2.xaut0usdc.default", "md.*.*.default"][..],
                "KURU2.XAUT0USDC",
                "md.kuru2.xaut0usdc.default",
            ),
            (
                &["md.*.*.default", "md.okx.>"],
                "OKX.XAUUSDTP",
                "md.okx.xauusdtp.default",
            ),
            (
                &[
                    "md.kuru2.*.proposed",
                    "md.okx.*.*",
                    "md.binance.*.*",
                    "md.binance.*.*",
                ],
                "BINANCE.XAUTUSDTP",
                "md.binance.xautusdtp.default",
            ),
        ] {
            let error = subjects(overlap).unwrap_err();
            assert!(
                error.contains(&format!("feed {feed} to {subject} more than once")),
                "{overlap:?}: {error}"
            );
        }

        let error = subjects(&["md.kuru2.*.*.default", "md.binance.>"]).unwrap_err();
        assert!(
            error.contains("no live stream subject of feed KURU2.XAUT0USDC"),
            "{error}"
        );
    }

    /// `onchain_blocks` moves only on-chain feeds to the proposed channel; no
    /// other recorder publishes one.
    #[test]
    fn proposed_onchain_blocks_subscribe_on_chain_feeds_to_the_proposed_channel() {
        let mut config: Value = serde_json::from_str(runtime_config_json()).unwrap();
        config["onchain_blocks"] = serde_json::json!("proposed");
        let config = RuntimeConfig::from_json(&config.to_string()).unwrap();

        assert_eq!(
            shadow_subjects(&config, &[]).unwrap(),
            vec![
                "md.binance.xautusdtp.default".to_owned(),
                "md.kuru2.xaut0usdc.proposed".to_owned(),
                "md.okx.xauusdtp.default".to_owned(),
            ]
        );
    }

    #[test]
    fn status_line_includes_post_trade_metrics() {
        let mut stats = ShadowLiveStats {
            messages: 10,
            packets: 9,
            action_records: 2,
            ..ShadowLiveStats::default()
        };
        stats
            .last_event_ts_by_instrument
            .insert("KURU2.XAUT0USDC".to_owned(), 123);

        let line = stats.status_line(monte_post_trade::AsyncPostTradeMetrics {
            enqueued: 4,
            dropped_full: 1,
            dropped_disconnected: 2,
            write_errors: 3,
        });

        assert!(line.contains("post_trade_enqueued=4"));
        assert!(line.contains("post_trade_dropped_full=1"));
        assert!(line.contains("post_trade_dropped_disconnected=2"));
        assert!(line.contains("post_trade_write_errors=3"));
        assert!(line.contains("last_event_ts=[KURU2.XAUT0USDC:123]"));
        assert!(line.contains(" envelopes_timed=0 "), "{line}");
        assert!(line.contains(" delivery_timed=0 "), "{line}");
    }

    #[test]
    fn fatal_live_error_includes_successful_shutdown_summary() {
        let error = live_error_after_shutdown_result(
            CliError::Live("rpc send failed".to_owned()),
            Ok("live graceful shutdown reason=venue_error open_orders=0".to_owned()),
        );

        assert_eq!(
            error.to_string(),
            "fatal live error: rpc send failed; graceful shutdown completed: live graceful shutdown reason=venue_error open_orders=0"
        );
    }

    #[test]
    fn fatal_live_error_includes_shutdown_failure() {
        let error = live_error_after_shutdown_result(
            CliError::Live("rpc send failed".to_owned()),
            Err(CliError::Live("cancel failed".to_owned())),
        );

        assert_eq!(
            error.to_string(),
            "fatal live error: rpc send failed; graceful shutdown failed: cancel failed"
        );
    }

    #[test]
    fn shadow_venue_accepts_submits_and_cancels_without_venue_ids() {
        let mut venue = ShadowExecutionVenue::default();
        venue
            .submit(SubmitOrderRequest {
                timestamp: 10,
                internal_order_id: "client-1".into(),
                actor_id: "Quoter:q".into(),
                instrument: "KURU2.XAUT0USDC".into(),
                side: monte_core::Side::Buy,
                order_type: monte_core::OrderType::Limit,
                time_in_force: monte_core::TimeInForce::Gtc,
                price: 1.0,
                quantity: 2.0,
                post_only: false,
                reference_price: None,
            })
            .unwrap();

        assert_eq!(
            venue.poll(),
            vec![OrderEvent::Accepted {
                timestamp: 10,
                internal_order_id: "client-1".into(),
                venue_order_id: "shadow-1".into(),
                transaction_hash: None,
            }]
        );

        venue
            .cancel(CancelOrderRequest {
                timestamp: 11,
                internal_order_id: "client-1".into(),
                venue_order_id: None,
                actor_id: "Quoter:q".into(),
                instrument: "KURU2.XAUT0USDC".into(),
                side: monte_core::Side::Buy,
            })
            .unwrap();

        assert_eq!(
            venue.poll(),
            vec![OrderEvent::CancelAccepted {
                timestamp: 11,
                internal_order_id: "client-1".into(),
                transaction_hash: None,
            }]
        );
    }

    #[derive(Default)]
    struct RecordingKuruClient {
        cancels: Vec<KuruCancelOrderRequest>,
        events: VecDeque<KuruOrderEvent>,
        gone: Vec<VenueOrderId>,
    }

    impl KuruExecutionClient for RecordingKuruClient {
        fn submit_limit(&mut self, _request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
            Ok(())
        }

        fn submit_ioc(&mut self, _request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
            Ok(())
        }

        fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
            self.cancels.push(request);
            Ok(())
        }

        fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
            self.events.drain(..).collect()
        }

        fn on_venue_orders_gone(&mut self, venue_order_ids: &[VenueOrderId]) {
            self.gone.extend_from_slice(venue_order_ids);
        }
    }

    /// Unconfirmed market-data removals (and snapshots) do not free a KURU2
    /// slot; a slot is freed only after the strategy's own RPC confirms the
    /// order is no longer resting on chain.
    #[test]
    fn kuru_live_safety_venue_frees_slot_only_after_rpc_confirms_removal() {
        use monte_venues::kuru::v2::{
            Kuru2Context, Kuru2Gas, Kuru2SlotConfirmer, Kuru2SlotConfirmerConfig, Kuru2SlotReader,
            slots::{MAX_SLOTS, SlotBook},
        };
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicU32, Ordering},
        };

        struct FakeReader {
            slots: Arc<Mutex<[u64; MAX_SLOTS as usize]>>,
            reads: Arc<AtomicU32>,
        }
        impl Kuru2SlotReader for FakeReader {
            fn read_slot_order_id(
                &self,
                slot: u8,
            ) -> Result<u64, monte_venues::kuru::KuruClientError> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                Ok(self.slots.lock().unwrap()[usize::from(slot)])
            }
        }

        let chain_slots = Arc::new(Mutex::new([0u64; MAX_SLOTS as usize]));
        let reads = Arc::new(AtomicU32::new(0));
        chain_slots.lock().unwrap()[0] = 41;
        let ctx = Arc::new(Kuru2Context::new(
            54,
            "0xmarket",
            1,
            1,
            Kuru2Gas::default(),
            SlotBook::with_occupants(&[(0, 41)]),
        ));
        let confirmer = Kuru2SlotConfirmer::spawn(
            FakeReader {
                slots: Arc::clone(&chain_slots),
                reads: Arc::clone(&reads),
            },
            Arc::clone(&ctx),
            Kuru2SlotConfirmerConfig {
                retry_delay: Duration::from_millis(5),
                max_attempts: 2,
                cooldown: Duration::ZERO,
            },
        );
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::with_slot_confirmer(inner, confirmer);
        venue.live_venue_order_ids.insert("41".into());

        let trade_packet =
            MarketDataPacket::single(monte_engine::MarketDataUpdate::kuru2_trade_order(
                "KURU2.TEST",
                monte_engine::Kuru2TradeOrderUpdate {
                    order_book_update: monte_feed::OrderBookUpdate::new(
                        monte_feed::BookUpdate::new(11, monte_core::Side::Buy, 1.0, 2.0, 0.0),
                        "41",
                        0.0,
                    ),
                    trade_update: monte_feed::TradeUpdate::new(
                        11,
                        monte_core::Side::Sell,
                        1.0,
                        2.0,
                    ),
                    trade_id: 7,
                    order_id: 41,
                    maker_account_id: 54,
                    taker_account_id: 9,
                    maker_side: monte_core::Side::Buy,
                    taker_side: monte_core::Side::Sell,
                    price_raw: 10_000,
                    price: 1.0,
                    filled_size_raw: 2,
                    filled_size: 2.0,
                    remaining_size_raw: 0,
                    remaining_size: 0.0,
                    notional: 2.0,
                    maker_fee_pps: 0,
                    maker_fee_quote: 0.0,
                },
            ));
        let unrelated_packet =
            MarketDataPacket::single(monte_engine::MarketDataUpdate::kuru2_order_book_snapshot(
                monte_engine::BookSnapshot::new(
                    12,
                    "KURU2.TEST",
                    Vec::<monte_feed::FeedBookLevel>::new(),
                    Vec::<monte_feed::FeedBookLevel>::new(),
                ),
            ));

        // Chain still holds order 41 (forged or unfinalized removal): wait until
        // both RPC attempts complete, then verify slot is NOT freed.
        venue.apply_market_data_packet(&trade_packet);
        let deadline = Instant::now() + Duration::from_secs(1);
        while Instant::now() < deadline && reads.load(Ordering::Relaxed) < 2 {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(reads.load(Ordering::Relaxed) >= 2);
        venue.poll();
        assert!(venue.inner.client().gone.is_empty());
        assert!(
            venue
                .live_venue_order_ids
                .contains(&VenueOrderId::from("41"))
        );

        // An intervening market-data packet must NOT wipe filled_by_packet before RPC confirms.
        venue.apply_market_data_packet(&unrelated_packet);

        // Once chain clears slot 0 and market data reports removal, RPC confirms and frees it.
        chain_slots.lock().unwrap()[0] = 0;
        venue.apply_market_data_packet(&trade_packet);
        let deadline = Instant::now() + Duration::from_secs(1);
        while Instant::now() < deadline && venue.inner.client().gone.is_empty() {
            venue.poll();
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(venue.inner.client().gone, vec![VenueOrderId::from("41")]);
        assert!(
            !venue
                .live_venue_order_ids
                .contains(&VenueOrderId::from("41"))
        );

        // Canceling the now RPC-confirmed filled order is rejected as OrderAlreadyFilled,
        // not Expired, even though unrelated_packet arrived in between.
        let mut cancel = cancel_request("client-41", "41");
        cancel.instrument = "KURU2.TEST".into();
        venue.cancel(cancel).unwrap();
        assert_eq!(
            venue.poll(),
            vec![OrderEvent::CancelRejected {
                timestamp: 10,
                internal_order_id: "client-41".into(),
                reason: RejectReason::OrderAlreadyFilled,
                transaction_hash: None,
            }]
        );
        assert!(venue.check_health().is_ok());
    }

    #[test]
    fn live_runtimes_ignore_recorder_snapshots_of_seeded_feeds() {
        use monte_engine::MarketDataUpdate;
        let mut market_data = MarketDataEngine::from_signal_configs(
            &[],
            [
                InstrumentId::from("KURU2.TEST"),
                InstrumentId::from("COINBASE.TEST"),
                InstrumentId::from("BINANCE.TEST"),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let snapshot = |timestamp, price| {
            MarketDataUpdate::kuru2_order_book_snapshot(monte_engine::BookSnapshot::new(
                timestamp,
                "KURU2.TEST",
                vec![monte_feed::FeedBookLevel::new(
                    price,
                    vec![monte_feed::BookOrder::new("1", 1.0)],
                )],
                vec![monte_feed::FeedBookLevel::new(
                    price + 1.0,
                    vec![monte_feed::BookOrder::new("2", 1.0)],
                )],
            ))
        };
        let venue_snapshot = |timestamp, price| {
            MarketDataUpdate::book_snapshot(monte_engine::BookSnapshot::new(
                timestamp,
                "BINANCE.TEST",
                vec![monte_feed::FeedBookLevel::aggregate(price, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(price + 1.0, 1.0)],
            ))
        };
        let level = |timestamp| {
            MarketDataUpdate::book_update(
                "COINBASE.TEST",
                monte_feed::BookUpdate::new(timestamp, monte_core::Side::Buy, 1.0, 1.0, 0.0),
            )
        };

        let mut sequences = FeedSequences::default();
        // The first snapshot seeds the feed, so it passes through.
        let seed = MarketDataPacket::single(snapshot(10, 100.0));
        assert_eq!(
            without_seeded_recorder_snapshots(seed.clone(), &market_data, &mut sequences),
            Some(seed.clone())
        );
        market_data.on_packet(seed);
        assert!(market_data.feed_is_valid(&InstrumentId::from("KURU2.TEST")));

        // A venue snapshot is how Binance sends every book update, so it is
        // applied however long the feed has been seeded.
        let binance = MarketDataPacket::single(venue_snapshot(15, 50.0));
        market_data.on_packet(binance.clone());
        assert!(market_data.feed_is_valid(&InstrumentId::from("BINANCE.TEST")));
        let binance = MarketDataPacket::single(venue_snapshot(16, 51.0));
        assert_eq!(
            without_seeded_recorder_snapshots(binance.clone(), &market_data, &mut sequences),
            Some(binance)
        );

        // Later book snapshots of the seeded feed are dropped; everything
        // else is kept.
        assert_eq!(
            without_seeded_recorder_snapshots(
                MarketDataPacket::new(vec![snapshot(20, 200.0), level(20)]),
                &market_data,
                &mut sequences,
            ),
            Some(MarketDataPacket::single(level(20)))
        );
        assert_eq!(
            without_seeded_recorder_snapshots(
                MarketDataPacket::single(snapshot(30, 300.0)),
                &market_data,
                &mut sequences,
            ),
            None
        );

        // After its publisher session changes, the feed's next book snapshot
        // re-seeds it, once; those after are dropped again.
        sequences.mark_reseeding(InstrumentId::from("KURU2.TEST"));
        let reseed = MarketDataPacket::new(vec![level(40), snapshot(40, 400.0)]);
        assert_eq!(
            without_seeded_recorder_snapshots(reseed.clone(), &market_data, &mut sequences),
            Some(reseed)
        );
        assert!(sequences.reseeding().is_empty());
        assert_eq!(
            without_seeded_recorder_snapshots(
                MarketDataPacket::single(snapshot(50, 500.0)),
                &market_data,
                &mut sequences,
            ),
            None
        );

        // A venue snapshot of a seeded order-by-order feed did not come from
        // its recorder: it is dropped, never re-seeds, and is reported once.
        let foreign = |timestamp, price| {
            MarketDataUpdate::book_snapshot(monte_engine::BookSnapshot::new(
                timestamp,
                "KURU2.TEST",
                vec![monte_feed::FeedBookLevel::aggregate(price, 1.0)],
                vec![monte_feed::FeedBookLevel::aggregate(price + 1.0, 1.0)],
            ))
        };
        assert_eq!(
            without_seeded_recorder_snapshots(
                MarketDataPacket::new(vec![foreign(60, 1.0), level(60)]),
                &market_data,
                &mut sequences,
            ),
            Some(MarketDataPacket::single(level(60)))
        );
        assert_eq!(sequences.errors.len(), 1, "{:?}", sequences.errors);
        assert!(sequences.errors[0].contains("feed KURU2.TEST dropped a venue book snapshot"));
        sequences.mark_reseeding(InstrumentId::from("KURU2.TEST"));
        assert_eq!(
            without_seeded_recorder_snapshots(
                MarketDataPacket::single(foreign(70, 2.0)),
                &market_data,
                &mut sequences,
            ),
            None,
            "a venue snapshot never re-seeds an order-by-order feed"
        );
        assert_eq!(
            sequences.errors.len(),
            2,
            "reported again on the 2nd drop, then on the 4th, 8th, ..."
        );
        assert!(sequences.errors[1].contains("(2 so far)"));
    }

    /// Market data lags our receipts (the KURU2 recorder follows finalized
    /// blocks), so a snapshot can predate an order we already know is live.
    /// Dropping it would expire the cancel locally and orphan the order on
    /// chain.
    #[test]
    fn kuru_live_safety_venue_sends_cancel_for_order_missing_from_a_stale_snapshot() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue
            .inner
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 9,
                internal_order_id: "client-1".into(),
                venue_order_id: "443452".into(),
                transaction_hash: Some("0xsubmit".to_owned()),
            });
        venue.poll();

        venue.apply_market_data_packet(&MarketDataPacket::single(
            monte_engine::MarketDataUpdate::kuru2_order_book_snapshot(
                monte_engine::BookSnapshot::new(
                    11,
                    "KURU2.TEST",
                    vec![monte_feed::FeedBookLevel::new(
                        1.0,
                        vec![monte_feed::BookOrder::new("443400", 1.0)],
                    )],
                    Vec::<monte_feed::FeedBookLevel>::new(),
                ),
            ),
        ));
        let mut cancel = cancel_request("client-1", "443452");
        cancel.instrument = "KURU2.TEST".into();
        venue.cancel(cancel).unwrap();

        assert_eq!(venue.inner.client().cancels.len(), 1);
        assert_eq!(
            venue.inner.client().cancels[0].venue_order_id,
            VenueOrderId::from("443452")
        );
    }

    #[test]
    fn kuru_live_safety_venue_expires_cancel_missing_from_local_book() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);

        venue.cancel(cancel_request("client-1", "venue-1")).unwrap();

        assert!(venue.inner.client().cancels.is_empty());
        assert_eq!(
            venue.poll(),
            vec![OrderEvent::Expired {
                timestamp: 10,
                internal_order_id: "client-1".into(),
                transaction_hash: None,
            }]
        );
    }

    /// A shutdown's cancel-all passes through, less the cancels of orders
    /// already gone, which are answered here as for any cancel.
    #[test]
    fn kuru_live_safety_venue_passes_a_cancel_all_on_and_expires_absent_orders() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue
            .inner
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 9,
                internal_order_id: "client-1".into(),
                venue_order_id: "443452".into(),
                transaction_hash: Some("0xsubmit".to_owned()),
            });
        venue.poll();

        let mut live = cancel_request("client-1", "443452");
        live.instrument = "KURU2.TEST".into();
        venue
            .cancel_all(vec![live, cancel_request("client-2", "venue-2")])
            .unwrap();

        assert_eq!(venue.inner.client().cancels.len(), 1);
        assert_eq!(
            venue.inner.client().cancels[0].venue_order_id,
            VenueOrderId::from("443452")
        );
        assert_eq!(
            venue.poll(),
            vec![OrderEvent::Expired {
                timestamp: 10,
                internal_order_id: "client-2".into(),
                transaction_hash: None,
            }]
        );
    }

    /// Unconfirmed market-data removals (whether trade or order-removed) do
    /// not suppress cancels: cancels are sent to chain anyway, where
    /// `replaceBySlotPacked` is a no-op on an empty slot and cancels a real
    /// resting order if the market data was forged.
    #[test]
    fn kuru_live_safety_venue_sends_cancel_when_market_data_removal_is_unconfirmed() {
        use monte_core::Side;
        use monte_feed::{BookUpdate, OrderBookUpdate, TradeUpdate};
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue.live_venue_order_ids.insert("41".into());
        venue.live_venue_order_ids.insert("42".into());
        let filled = monte_engine::MarketDataUpdate::kuru2_trade_order(
            "KURU2.TEST",
            monte_engine::Kuru2TradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(11, Side::Sell, 2052.6, 0.0, 0.005),
                    "41",
                    0.0,
                ),
                trade_update: TradeUpdate::new(11, Side::Buy, 2052.6, 0.005),
                trade_id: 7,
                order_id: 41,
                maker_account_id: 54,
                taker_account_id: 9,
                maker_side: Side::Sell,
                taker_side: Side::Buy,
                price_raw: 205_260,
                price: 2052.6,
                filled_size_raw: 5,
                filled_size: 0.005,
                remaining_size_raw: 0,
                remaining_size: 0.0,
                notional: 10.263,
                maker_fee_pps: 1_000,
                maker_fee_quote: 0.001,
            },
        );
        let removed = monte_engine::MarketDataUpdate::kuru2_order_update(
            "KURU2.TEST",
            monte_engine::Kuru2SourceEventType::OrderRemoved,
            OrderBookUpdate::new(
                BookUpdate::new(11, Side::Sell, 2052.62, 1.0, 0.0),
                "42",
                0.0,
            ),
        );
        venue.apply_market_data_packet(&MarketDataPacket::new(vec![filled, removed]));

        for (client, venue_order_id) in [("client-41", "41"), ("client-42", "42")] {
            let mut cancel = cancel_request(client, venue_order_id);
            cancel.instrument = "KURU2.TEST".into();
            venue.cancel(cancel).unwrap();
        }

        // Both cancels go to chain because neither removal was confirmed via RPC.
        assert_eq!(venue.inner.client().cancels.len(), 2);
        assert!(venue.poll().is_empty());
    }

    #[test]
    fn batch_failure_preserves_locally_expired_cancel_timing() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue.live_venue_order_ids.insert("venue-2".into());
        let mut invalid = cancel_request("client-2", "venue-2");
        invalid.instrument = "WRONG.INSTRUMENT".into();
        let error = venue
            .send_batch(&[
                OrderRequest::Cancel(cancel_request("client-1", "venue-1")),
                OrderRequest::Cancel(invalid),
            ])
            .unwrap_err();
        assert_eq!(
            error.sent_internal_order_ids,
            vec![InternalOrderId::from("client-1")]
        );
        assert!(matches!(
            venue.poll().as_slice(),
            [OrderEvent::Expired { .. }]
        ));
        let timing = venue.poll_action_lifecycle_timestamps();
        assert_eq!(timing.len(), 1);
        assert_eq!(timing[0].internal_order_id.as_str(), "client-1");
    }

    fn held_fill(venue_order_id: &str, timestamp: u64, left_book: bool) -> Kuru2PassiveFill {
        Kuru2PassiveFill {
            venue_order_id: venue_order_id.into(),
            timestamp,
            fill_id: format!("kuru2:{venue_order_id}"),
            side: monte_core::Side::Buy,
            price: 1829.85,
            quantity: 0.006,
            fee_quote: 0.0,
            transaction_hash: Some("0xtrade".to_owned()),
            left_book,
        }
    }

    fn accepted(internal_order_id: &str, venue_order_id: &str) -> KuruOrderEvent {
        KuruOrderEvent::Accepted {
            timestamp: 20,
            internal_order_id: internal_order_id.into(),
            venue_order_id: venue_order_id.into(),
            transaction_hash: None,
        }
    }

    /// An order placed and filled in one block: market data reports the fill
    /// before the receipt names the order. The fill follows the acceptance,
    /// and the order's slot, which the receipt re-occupied, is freed again.
    #[test]
    fn kuru_live_safety_venue_applies_a_fill_reported_before_its_acceptance() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue.hold_fills(vec![held_fill("10", 15, true)], 15);
        venue.inner.client_mut().gone.clear();
        venue
            .inner
            .client_mut()
            .events
            .extend([accepted("client-1", "10"), accepted("client-2", "11")]);

        let events = venue.poll();

        assert_eq!(events.len(), 3);
        assert!(
            matches!(&events[0], OrderEvent::Accepted { internal_order_id, .. }
            if internal_order_id.as_str() == "client-1")
        );
        assert_eq!(
            events[1],
            OrderEvent::Filled {
                timestamp: 15,
                internal_order_id: "client-1".into(),
                fill_id: "kuru2:10".to_owned(),
                liquidity: FillLiquidity::Passive,
                side: monte_core::Side::Buy,
                price: 1829.85,
                quantity: 0.006,
                fee_quote: 0.0,
                transaction_hash: Some("0xtrade".to_owned()),
                left_book: true,
            }
        );
        assert!(
            matches!(&events[2], OrderEvent::Accepted { internal_order_id, .. }
            if internal_order_id.as_str() == "client-2")
        );
        // Without RPC confirmation, releasing a held fill does not free the slot
        // or mark the order absent from live_venue_order_ids.
        assert!(venue.inner.client().gone.is_empty());
        assert!(
            venue
                .live_venue_order_ids
                .contains(&VenueOrderId::from("10"))
        );
        assert!(
            venue
                .live_venue_order_ids
                .contains(&VenueOrderId::from("11"))
        );
        // Released once: a later acceptance of the same id gets nothing.
        venue
            .inner
            .client_mut()
            .events
            .push_back(accepted("client-3", "10"));
        assert_eq!(venue.poll().len(), 1);
    }

    #[test]
    fn kuru_live_safety_venue_keeps_a_partial_fill_resting_and_drops_stale_fills() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        // Even a forged future packet timestamp (u64::MAX) expires on wall-clock time.
        venue.hold_fills(vec![held_fill("10", u64::MAX, true)], 1);
        venue.hold_fills(vec![held_fill("11", 25_000_000_000, false)], 25_000_000_000);
        // 31s after the first fill on the local wall clock: it is dropped, the second still held.
        venue.hold_fills(Vec::new(), 31_000_000_001);
        venue
            .inner
            .client_mut()
            .events
            .extend([accepted("client-1", "10"), accepted("client-2", "11")]);

        let events = venue.poll();

        assert_eq!(events.len(), 3);
        assert!(
            matches!(&events[2], OrderEvent::Filled { internal_order_id, fill_id, .. }
            if internal_order_id.as_str() == "client-2" && fill_id == "kuru2:11")
        );
        // A partial fill leaves the order resting: its slot stays taken.
        assert!(venue.inner.client().gone.is_empty());
    }

    /// Without RPC confirmation, a cancel of an order that a held fill claimed
    /// emptied is still sent to chain rather than suppressed locally.
    #[test]
    fn kuru_live_safety_venue_sends_cancel_of_order_unconfirmed_held_fill_emptied() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        let removed = |order_id: &str, timestamp: u64| {
            MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::kuru2_order_update(
                "KURU2.TEST",
                monte_engine::Kuru2SourceEventType::OrderRemoved,
                monte_feed::OrderBookUpdate::new(
                    monte_feed::BookUpdate::new(
                        timestamp,
                        monte_core::Side::Buy,
                        1829.85,
                        0.0,
                        0.0,
                    ),
                    order_id,
                    0.0,
                ),
            )])
        };
        // The packet carrying the fill, before any receipt names order 10.
        venue.apply_market_data_packet(&removed("10", 15));
        venue.hold_fills(vec![held_fill("10", 15, true)], 15);
        venue.apply_market_data_packet(&removed("41", 16));
        venue
            .inner
            .client_mut()
            .events
            .push_back(accepted("client-1", "10"));

        let events = venue.poll();
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[1], OrderEvent::Filled { .. }));

        venue
            .cancel(CancelOrderRequest {
                timestamp: 21,
                internal_order_id: "client-1".into(),
                venue_order_id: Some(VenueOrderId::from("10")),
                actor_id: "Quoter:q".into(),
                instrument: "KURU2.TEST".into(),
                side: monte_core::Side::Buy,
            })
            .unwrap();

        // Cancel goes on chain because no RPC confirmation freed the order yet.
        assert_eq!(venue.inner.client().cancels.len(), 1);
        assert!(venue.poll().is_empty());
    }

    /// A GTC limit order that partially takes liquidity on arrival and rests
    /// the remainder emits `Accepted` followed by taker fills in its receipt.
    /// A passive maker fill for the resting remainder that arrived before the
    /// receipt must be released after those taker fills — keeping its
    /// `left_book` flag — so `OrderManager` applies all fills in chronological
    /// order without rejecting the taker fills as an invalid transition.
    #[test]
    fn kuru_live_safety_venue_releases_held_fills_after_receipt_taker_fills() {
        let mut manager = monte_execution::OrderManager::new("test-strategy");
        let requests = manager
            .apply_intents(
                [
                    monte_actors::OrderIntent::SubmitLimit {
                        actor_id: "Quoter:q".into(),
                        instrument: "KURU2.TEST".into(),
                        side: monte_core::Side::Buy,
                        price: 1829.85,
                        quantity: 0.010,
                        post_only: false,
                    },
                    monte_actors::OrderIntent::SubmitLimit {
                        actor_id: "Quoter:q".into(),
                        instrument: "KURU2.TEST".into(),
                        side: monte_core::Side::Buy,
                        price: 1829.85,
                        quantity: 0.010_001,
                        post_only: false,
                    },
                ],
                10,
            )
            .unwrap();
        let id1 = requests[0].internal_order_id().as_str().to_owned();
        let id2 = requests[1].internal_order_id().as_str().to_owned();

        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        let taker_fill =
            |internal_order_id: &str, fill_id: &str, quantity: f64| KuruOrderEvent::Filled {
                timestamp: 20,
                internal_order_id: internal_order_id.into(),
                fill_id: fill_id.to_owned(),
                side: monte_core::Side::Buy,
                price: 1829.85,
                quantity,
                fee_quote: 0.01,
                transaction_hash: Some("0xplace".to_owned()),
                left_book: false,
            };
        venue.hold_fills(
            vec![held_fill("10", 15, true), held_fill("11", 16, true)],
            16,
        );
        venue.inner.client_mut().gone.clear();
        venue.inner.client_mut().events.extend([
            accepted(&id1, "10"),
            taker_fill(&id1, "kuru2:taker-1", 0.002),
            taker_fill(&id1, "kuru2:taker-2", 0.002),
            accepted(&id2, "11"),
            taker_fill(&id2, "kuru2:taker-3", 0.004),
        ]);

        let events = venue.poll();

        assert_eq!(events.len(), 7);
        assert!(matches!(
            &events[0],
            OrderEvent::Accepted { internal_order_id, venue_order_id, .. }
                if internal_order_id.as_str() == id1 && venue_order_id.as_str() == "10"
        ));
        assert!(matches!(
            &events[1],
            OrderEvent::Filled { internal_order_id, fill_id, liquidity, left_book, .. }
                if internal_order_id.as_str() == id1
                    && fill_id == "kuru2:taker-1"
                    && *liquidity == FillLiquidity::Aggressive
                    && !*left_book
        ));
        assert!(matches!(
            &events[2],
            OrderEvent::Filled { internal_order_id, fill_id, liquidity, left_book, .. }
                if internal_order_id.as_str() == id1
                    && fill_id == "kuru2:taker-2"
                    && *liquidity == FillLiquidity::Aggressive
                    && !*left_book
        ));
        assert!(matches!(
            &events[3],
            OrderEvent::Filled { internal_order_id, fill_id, liquidity, left_book, .. }
                if internal_order_id.as_str() == id1
                    && fill_id == "kuru2:10"
                    && *liquidity == FillLiquidity::Passive
                    && *left_book
        ));
        assert!(matches!(
            &events[4],
            OrderEvent::Accepted { internal_order_id, venue_order_id, .. }
                if internal_order_id.as_str() == id2 && venue_order_id.as_str() == "11"
        ));
        assert!(matches!(
            &events[5],
            OrderEvent::Filled { internal_order_id, fill_id, liquidity, left_book, .. }
                if internal_order_id.as_str() == id2
                    && fill_id == "kuru2:taker-3"
                    && *liquidity == FillLiquidity::Aggressive
                    && !*left_book
        ));
        assert!(matches!(
            &events[6],
            OrderEvent::Filled { internal_order_id, fill_id, liquidity, left_book, .. }
                if internal_order_id.as_str() == id2
                    && fill_id == "kuru2:11"
                    && *liquidity == FillLiquidity::Passive
                    && *left_book
        ));
        assert!(venue.inner.client().gone.is_empty());
        assert!(
            venue
                .live_venue_order_ids
                .contains(&VenueOrderId::from("10"))
        );
        assert!(
            venue
                .live_venue_order_ids
                .contains(&VenueOrderId::from("11"))
        );

        // Feeding the polled events into OrderManager applies all taker and
        // maker fills cleanly, and `left_book: true` on the trailing passive
        // fill still closes an order with a sub-lot dust remainder.
        for event in events {
            manager.apply_order_event(event).unwrap();
        }
        for id in [&id1, &id2] {
            let order = manager
                .live_order(&InternalOrderId::from(id.as_str()))
                .unwrap();
            assert_eq!(order.status, monte_execution::OrderStatus::Filled);
            assert!((order.filled_quantity - 0.010).abs() < 1e-12);
            assert_eq!(order.remaining_quantity, 0.0);
        }
    }

    #[test]
    fn modify_reconciliation_and_rollbacks_do_not_count_as_cancel_failures() {
        let mut policy = CancelRejectPolicy::default();
        policy.record_applied_order_event(&cancel_rejected("old"));
        for outcome in [
            RejectReason::BatchRolledBack,
            RejectReason::ModifyOvertaken,
            RejectReason::ModifyFillPending,
        ] {
            for _ in 0..6 {
                let mut event = cancel_rejected("old");
                if let OrderEvent::CancelRejected { reason, .. } = &mut event {
                    *reason = outcome.clone();
                }
                policy.record_applied_order_event(&event);
            }
        }
        assert!(policy.take_shutdown_reason().is_none());
        assert!(policy.stop_reason().is_none());
        assert_eq!(policy.counts.get(&InternalOrderId::from("old")), Some(&1));
        policy.record_applied_order_event(&cancel_rejected("old"));
        policy.record_applied_order_event(&cancel_rejected("old"));
        assert!(policy.take_shutdown_reason().is_some());
        for _ in 0..3 {
            policy.record_applied_order_event(&cancel_rejected("old"));
        }
        assert!(policy.stop_reason().is_some());
    }

    /// The strategy's rate-limit backoff delays a venue's cancels and stops
    /// the strategy if they keep being refused, so a rate-limited cancel does
    /// not count here: a burst of them would shut down within milliseconds.
    /// Neither does one refused while the venue recovers its connection.
    #[test]
    fn rate_limited_and_reconnecting_cancel_rejects_are_left_to_the_backoff() {
        let mut policy = CancelRejectPolicy::default();
        for reason in [
            RejectReason::RateLimited("HelloTrade error 4029".into()),
            RejectReason::Reconnecting("Bybit is recovering its connection".into()),
        ] {
            for timestamp in [0, 8, 59, 64, 1_000] {
                policy.record_applied_order_event(&OrderEvent::CancelRejected {
                    timestamp,
                    internal_order_id: "burst".into(),
                    reason: reason.clone(),
                    transaction_hash: None,
                });
            }
        }
        assert!(policy.take_shutdown_reason().is_none());
        assert!(policy.stop_reason().is_none());
        assert!(policy.counts.is_empty());
    }

    #[test]
    fn already_filled_cancel_rejects_wait_for_the_fill_instead_of_counting() {
        let already_filled = |internal_order_id: &str| OrderEvent::CancelRejected {
            timestamp: 0,
            internal_order_id: internal_order_id.into(),
            reason: RejectReason::OrderAlreadyFilled,
            transaction_hash: Some("0xcancel".to_owned()),
        };
        let mut policy = CancelRejectPolicy::default();
        policy.record_applied_order_event(&already_filled("picked"));
        policy.record_applied_order_event(&already_filled("missed"));
        let start = Instant::now();
        assert!(policy.counts.is_empty());

        // A picked-off order whose fill arrives 16 s late, as KURU2's did,
        // leaves PendingFill and is forgotten.
        let waiting = |internal_order_id: &InternalOrderId| internal_order_id.as_str() == "missed";
        policy.check_filled_unconfirmed(start + Duration::from_secs(16), waiting);
        policy.check_filled_unconfirmed(start + Duration::from_secs(59), waiting);
        assert!(policy.take_shutdown_reason().is_none());

        // A fill that never arrives: the position is wrong, so shut down, even
        // though nothing about the order happens after the one reject.
        policy.check_filled_unconfirmed(start + Duration::from_secs(61), waiting);
        assert_eq!(
            policy.take_shutdown_reason(),
            Some("fill_unconfirmed internal_order_id=missed seconds=60".to_owned())
        );
        assert!(policy.stop_reason().is_none());
    }

    #[test]
    fn cancel_reject_policy_escalates_only_applied_rejects() {
        let mut policy = CancelRejectPolicy::default();
        policy.record_cycles(&[order_event_cycle(None)]);
        assert!(policy.take_shutdown_reason().is_none());

        policy.record_cycles(&[order_event_cycle(Some(cancel_rejected("client-1")))]);
        policy.record_cycles(&[order_event_cycle(Some(cancel_rejected("client-1")))]);
        assert!(policy.take_shutdown_reason().is_none());

        policy.record_cycles(&[order_event_cycle(Some(cancel_rejected("client-1")))]);
        assert_eq!(
            policy.take_shutdown_reason(),
            Some("cancel_rejected_threshold internal_order_id=client-1 rejects=3".to_owned())
        );
        assert!(policy.stop_reason().is_none());

        policy.record_cycles(&[
            order_event_cycle(Some(cancel_rejected("client-1"))),
            order_event_cycle(Some(cancel_rejected("client-1"))),
            order_event_cycle(Some(cancel_rejected("client-1"))),
        ]);
        assert_eq!(
            policy.stop_reason(),
            Some("cancel_rejected_limit internal_order_id=client-1 rejects=6".to_owned())
        );
    }

    #[test]
    fn order_event_diagnostics_count_applied_fills_and_rejects() {
        let filled = |price: f64, quantity: f64| OrderEvent::Filled {
            timestamp: 10,
            internal_order_id: "client-1".into(),
            fill_id: "fill-1".to_owned(),
            liquidity: monte_execution::FillLiquidity::Passive,
            side: monte_core::Side::Buy,
            price,
            quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        };
        let mut diagnostics = strategy_control::StrategyActionDiagnostics::default();
        for cycle in [
            order_event_cycle(Some(filled(2.0, 3.0))),
            order_event_cycle(None),
            order_event_cycle(Some(cancel_rejected("client-1"))),
            order_event_cycle(Some(OrderEvent::CancelRejected {
                timestamp: 10,
                internal_order_id: "client-1".into(),
                reason: RejectReason::BatchRolledBack,
                transaction_hash: None,
            })),
            order_event_cycle(Some(filled(4.0, 0.5))),
            order_event_cycle(Some(OrderEvent::Rejected {
                timestamp: 10,
                internal_order_id: "client-2".into(),
                reason: RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned()),
                transaction_hash: None,
            })),
        ] {
            record_order_event_diagnostics(&mut diagnostics, &cycle);
        }
        assert_eq!(diagnostics.fills, 2);
        assert_eq!(diagnostics.fill_volume_quote, 8.0);
        // A cancel the venue refused is not a rejected order.
        assert_eq!(diagnostics.rejects, 1);
        // It is a cancel reject, unless its batch rolled back.
        assert_eq!(diagnostics.cancel_rejects, 1);
    }

    /// Validation and a dry run must not need RPC, keys, or funding.
    #[test]
    fn crystal_config_validates_and_dry_runs_offline() {
        let dir = test_dir("crystal-dry-run");
        assert_validates_and_dry_runs_offline(
            &dir,
            &crystal_runtime_config_json(),
            &crystal_strategy_json(),
        );
    }

    /// Nor a connection to HelloTrade or a key.
    #[test]
    fn hellotrade_config_validates_and_dry_runs_offline() {
        let dir = test_dir("hellotrade-dry-run");
        let config = r#"{
              "strategy_id": "Strategy:hellotrade",
              "venue": {
                "type": "HelloTrade",
                "instrument": "HELLOTRADE.BTCUSDCP",
                "tick_size": 0.5,
                "native_id": "BTC",
                "leverage": 5,
                "max_order_quantity": 0.01,
                "max_order_quote_notional": 1000
              }
            }"#
        .to_string();
        let strategy = strategy_json().replace("KURU2.XAUT0USDC", "HELLOTRADE.BTCUSDCP");
        assert_validates_and_dry_runs_offline(&dir, &config, &strategy);
    }

    /// Nor a connection to Hyperliquid or a key.
    #[test]
    fn hyperliquid_config_validates_and_dry_runs_offline() {
        let dir = test_dir("hyperliquid-dry-run");
        let config = r#"{
              "strategy_id": "Strategy:hyperliquid",
              "venue": {
                "type": "Hyperliquid",
                "instrument": "HYPERLIQUID.BTCUSDCP",
                "tick_size": 1,
                "native_id": "BTC",
                "leverage": 5,
                "account_address": "0x19E7E376E7C213B7E7e7e46cc70A5dD086DAff2A",
                "max_order_quantity": 0.01,
                "max_order_quote_notional": 1000
              }
            }"#
        .to_string();
        let strategy = strategy_json().replace("KURU2.XAUT0USDC", "HYPERLIQUID.BTCUSDCP");
        assert_validates_and_dry_runs_offline(&dir, &config, &strategy);
    }

    /// Nor a connection to Lighter or a key.
    #[test]
    fn lighter_config_validates_and_dry_runs_offline() {
        let dir = test_dir("lighter-dry-run");
        let config = r#"{
              "strategy_id": "Strategy:lighter",
              "venue": {
                "type": "Lighter",
                "instrument": "LIGHTER.MONUSDCP",
                "tick_size": 0.00001,
                "market_index": 91,
                "account_index": 12345,
                "api_key_index": 4,
                "max_order_quantity": 5000,
                "max_order_quote_notional": 100
              }
            }"#;
        let strategy = strategy_json().replace("KURU2.XAUT0USDC", "LIGHTER.MONUSDCP");
        assert_validates_and_dry_runs_offline(&dir, config, &strategy);
    }

    /// Nor a connection to Bybit or API credentials.
    #[test]
    fn bybit_config_validates_and_dry_runs_offline() {
        let linear_dir = test_dir("bybit-linear-dry-run");
        let linear_config = r#"{
              "strategy_id": "Strategy:bybit-linear",
              "venue": {
                "type": "Bybit",
                "instrument": "BYBIT.BTCUSDTP",
                "category": "linear",
                "symbol": "BTCUSDT",
                "tick_size": 0.1,
                "leverage": 5,
                "max_order_quantity": 0.1,
                "max_order_quote_notional": 10000
              }
            }"#;
        let linear_strategy = strategy_json().replace("KURU2.XAUT0USDC", "BYBIT.BTCUSDTP");
        assert_validates_and_dry_runs_offline(&linear_dir, linear_config, &linear_strategy);

        let spot_dir = test_dir("bybit-spot-dry-run");
        let spot_config = r#"{
              "strategy_id": "Strategy:bybit-spot",
              "venue": {
                "type": "Bybit",
                "instrument": "BYBIT.BTCUSDT",
                "category": "spot",
                "symbol": "BTCUSDT",
                "tick_size": 0.1,
                "target_base_quantity": 0.05,
                "max_order_quantity": 0.1,
                "max_order_quote_notional": 10000
              }
            }"#;
        let spot_strategy = strategy_json().replace("KURU2.XAUT0USDC", "BYBIT.BTCUSDT");
        assert_validates_and_dry_runs_offline(&spot_dir, spot_config, &spot_strategy);
    }

    fn assert_validates_and_dry_runs_offline(
        dir: &std::path::Path,
        runtime_json: &str,
        strategy_json: &str,
    ) {
        let config = dir.join("runtime.json");
        let strategy = dir.join("strategy.json");
        fs::write(&config, runtime_json).unwrap();
        fs::write(&strategy, strategy_json).unwrap();
        let base = [
            "--config".to_owned(),
            config.to_string_lossy().into_owned(),
            "--strategy".to_owned(),
            strategy.to_string_lossy().into_owned(),
        ];
        for (mode, expected) in [
            ("--validate-only", "valid runtime config"),
            ("--dry-run", "dry-run runtime assembled"),
        ] {
            let output = run(base.iter().cloned().chain([mode.to_owned()])).unwrap();
            assert!(output.starts_with(expected), "{mode}: {output}");
        }
    }

    fn crystal_runtime_config_json() -> String {
        r#"{
              "strategy_id": "Strategy:crystal",
              "venue": {
                "type": "Crystal",
                "instrument": "CRYSTAL.MONUSDC",
                "tick_size": 0.000001,
                "market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc",
                "deposited_balances": true,
                "max_order_quantity": 500,
                "max_order_quote_notional": 20
              }
            }"#
        .to_string()
    }

    fn crystal_strategy_json() -> String {
        strategy_json()
            .replace("KURU2.XAUT0USDC", "CRYSTAL.MONUSDC")
            .replace(
                "\"price_change_mode\": \"cancel_and_submit\"",
                "\"price_change_mode\": \"cancel_and_submit\",\n              \"post_only\": true",
            )
    }

    fn cancel_request(
        internal_order_id: impl Into<InternalOrderId>,
        venue_order_id: impl Into<VenueOrderId>,
    ) -> CancelOrderRequest {
        CancelOrderRequest {
            timestamp: 10,
            internal_order_id: internal_order_id.into(),
            venue_order_id: Some(venue_order_id.into()),
            actor_id: "Quoter:q".into(),
            instrument: "KURU2.TEST".into(),
            side: monte_core::Side::Buy,
        }
    }

    fn cancel_rejected(internal_order_id: impl Into<InternalOrderId>) -> OrderEvent {
        OrderEvent::CancelRejected {
            timestamp: 10,
            internal_order_id: internal_order_id.into(),
            reason: RejectReason::Reverted("execution reverted".to_owned()),
            transaction_hash: Some("0xcancel".to_owned()),
        }
    }

    fn order_event_cycle(applied_order_event: Option<OrderEvent>) -> StrategyEngineOrderEventCycle {
        StrategyEngineOrderEventCycle {
            response_order_event: applied_order_event.clone(),
            applied_order_event,
            metrics: None,
            response_bbo: None,
            order_intents: Vec::new(),
            order_requests: Default::default(),
            action_records: Vec::new(),
            fill_record: None,
            filled_while_canceling: false,
        }
    }

    pub(super) fn runtime_config_json() -> &'static str {
        r#"
        {
          "strategy_id": "Strategy:test",
          "venue": {
            "type": "Kuru2",
            "instrument": "KURU2.XAUT0USDC",
            "tick_size": 0.000001,
            "market_address": "0xmarket",
            "order_entry": "direct"
          },
          "strategy": {
            "actors": [
              {
                "id": "Quoter:q",
                "type": "Quoter",
                "valuation": "Midpoint:fair",
                "instrument": "KURU2.XAUT0USDC",
                "quantity": 0.05,
                "iterations_widen": 4,
                "iterations_max": 8,
                "baseline_edge_bps": 2,
                "prop_skew_entry": 0.3,
                "prop_skew_exit": 0.15,
                "prop_maintain": 0.1,
                "price_change_mode": "cancel_and_submit"
              }
            ],
            "signals": [
              {
                "id": "Midpoint:fair",
                "type": "Midpoint",
                "instrument": "KURU2.XAUT0USDC"
              }
            ],
            "feeds": [
              {"instrument": "KURU2.XAUT0USDC"},
              {"instrument": "OKX.XAUUSDTP"},
              {"instrument": "BINANCE.XAUTUSDTP"}
            ],
            "pnl_mark_signal": "Midpoint:fair",
            "pnl_monitor_params": {
              "drawdown_reduce": 500,
              "drawdown_shutdown": 1000
            }
          }
        }
        "#
    }

    fn runtime_config_without_strategy_json() -> &'static str {
        r#"
        {
          "strategy_id": "Strategy:test",
          "venue": {
            "type": "Kuru2",
            "instrument": "KURU2.XAUT0USDC",
            "tick_size": 0.000001,
            "market_address": "0xmarket",
            "order_entry": "direct"
          }
        }
        "#
    }

    fn strategy_json() -> &'static str {
        r#"
        {
          "actors": [
            {
              "id": "Quoter:q",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU2.XAUT0USDC",
              "quantity": 0.05,
              "iterations_widen": 4,
              "iterations_max": 8,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.3,
              "prop_skew_exit": 0.15,
              "prop_maintain": 0.1,
              "price_change_mode": "cancel_and_submit"
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "KURU2.XAUT0USDC"
            }
          ],
          "feeds": [
            {"instrument": "KURU2.XAUT0USDC"},
            {"instrument": "OKX.XAUUSDTP"},
            {"instrument": "BINANCE.XAUTUSDTP"}
          ],
          "pnl_mark_signal": "Midpoint:fair",
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1000
          }
        }
        "#
    }

    pub(super) fn test_dir(name: &str) -> PathBuf {
        let id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("monte-{name}-{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
}
