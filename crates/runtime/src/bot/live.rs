//! The live loop every on-chain venue shares: NATS market data drives the
//! strategy, the venue sends its orders, and strategy control, status
//! publishing, the cancel-reject policy, and graceful shutdown work the same way
//! whatever the venue. A venue plugs in through [`LiveVenue`].

use super::*;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};

#[path = "backlog_recovery.rs"]
mod backlog_recovery;
use backlog_recovery::BacklogRecovery;
#[path = "direct_loss.rs"]
mod direct_loss;

/// Maximum delay before a due timed event preempts pending feed packets on
/// venues that opt in (such as `--live-sim`).
pub(super) const OVERDUE_TIMER_PREEMPT_NS: u64 = 100_000_000;

pub(super) fn overdue_timer_preempts_feed(
    prioritizes_overdue_timers: bool,
    next_event_ns: Option<u64>,
    now_ns: u64,
) -> bool {
    prioritizes_overdue_timers
        && next_event_ns.is_some_and(|next| now_ns.saturating_sub(next) >= OVERDUE_TIMER_PREEMPT_NS)
}

/// What the live loop needs from a venue beyond [`ExecutionVenue`].
pub(super) trait LiveVenue: ExecutionVenue + Sized {
    /// Names the venue in startup logs, e.g. `kuru`.
    fn venue_label(&self) -> String;

    /// MON the venue's transactions have paid for gas so far; zero on a
    /// venue that sends none.
    fn gas_spent_mon(&self) -> f64;

    /// Venue bookkeeping a market-data packet implies, applied before the
    /// strategy sees it. Returns the order-event cycles of any fills it
    /// derives, for venues that learn of passive fills from market data.
    fn on_market_data_packet(
        runner: &mut LiveRunner<Self>,
        packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError>;

    /// Inspect the applied book before another envelope or timer changes feed validity.
    #[cfg(test)]
    fn after_market_data_packet(&self, _engine: &StrategyEngine) {}

    /// Publish strategy positions and open orders to venues with background reconciliation.
    fn sync_positions(&mut self, _engine: &StrategyEngine) {}

    /// Earliest timestamp (ns) of a scheduled internal venue event, if any.
    fn next_event_ns(&self) -> Option<u64> {
        None
    }

    /// Whether due timed events preempt pending feed packets once overdue by
    /// [`OVERDUE_TIMER_PREEMPT_NS`], preventing starvation under continuously
    /// busy public feeds.
    fn prioritizes_overdue_timers(&self) -> bool {
        false
    }

    /// Maximum NATS delivery age (seconds) before draining stale backlog and
    /// requiring fresh full snapshots to resume. `None` disables backlog recovery.
    fn backlog_max_feed_age_seconds(&self) -> Option<f64> {
        None
    }

    /// Whether live telemetry should start wallet monitors for configured venues.
    fn starts_wallet_monitors(&self) -> bool {
        true
    }

    /// Called as graceful shutdown starts, before its cancels.
    fn begin_shutdown(&mut self) {}
    /// Added to the shutdown line when shutdown left something undone, such
    /// as a venue that failed while its cancels went out.
    fn shutdown_summary(&self) -> Option<String> {
        None
    }
    /// The venue's last step of a graceful shutdown, after the strategy's own
    /// cancels: cancel whatever the account still rests that the strategy
    /// does not know of. `unresolved` lists instruments that still have open
    /// orders (`None` when shutdown cancels were skipped or panicked and every
    /// venue with a sweep should run it). Returns a summary for the shutdown
    /// line, if it ran.
    fn sweep_after_shutdown(
        &mut self,
        _unresolved: Option<&BTreeSet<InstrumentId>>,
    ) -> Result<Option<String>, CliError> {
        Ok(None)
    }
}

/// Run a live venue: NATS market data in, venue orders out, until a signal,
/// `max_messages`, a fatal error, or the cancel-reject policy stops it.
/// `build` assembles the venue-specific runtime from the post-trade sink.
pub(super) fn run_live<V: LiveVenue>(
    config: &RuntimeConfig,
    config_path: &Path,
    prod_strategy_id: u64,
    settings: ShadowLiveSettings,
    output: RunOutput,
    extension: Option<monte_core::build_info::ExtensionBuildInfo<'_>>,
    build: impl FnOnce(RuntimePostTradeSink) -> Result<LiveRuntime<V>, CliError>,
) -> Result<String, CliError> {
    install_shutdown_signal_handlers();
    let sink = open_post_trade_sink(config, &output)?;
    let subjects = live_subjects(config, &settings.subjects)?;
    let mut runtime = build(sink)?;
    runtime.apply_initial_mode(settings.initial_strategy_mode);

    if settings.max_messages == Some(0) {
        return Ok(format!(
            "live runtime assembled: {} venue={} subjects={}",
            config_path.to_string_lossy(),
            runtime.runner.venue.venue_label(),
            subjects.describe()
        ));
    }

    let startup_line = monte_core::build_info::startup_line_with_extension(
        "monte_bot",
        env!("MONTE_GIT_COMMIT"),
        extension,
    );
    println!("{startup_line}");
    println!(
        "live venue={} connecting to {} subscribed to {}",
        runtime.runner.venue.venue_label(),
        settings.nats_label,
        subjects.describe()
    );
    // With every feed read from its recorder there is nothing to subscribe to.
    let mut client = (!subjects.nats.is_empty())
        .then(|| NatsClient::connect(&settings.nats_addr, "monte-live-bot", &subjects.nats))
        .transpose()
        .map_err(|error| CliError::Live(format!("{error:#}")))?;
    // Venue threads wake the loop when they queue an ack, fill, or failure, so
    // it need not wait for the next market data message to take it.
    if let Err(error) = live_wake::install() {
        eprintln!(
            "live venue events wait for the next market data message: cannot create the \
             loop's wake ({error})"
        );
    }
    let comms = start_strategy_comms(
        config,
        prod_strategy_id,
        &settings,
        &output,
        runtime.runner.venue.starts_wallet_monitors(),
    )?;
    if let (Some(client), true) = (&mut client, subjects.direct.is_empty()) {
        return drive_live(&mut runtime, client, &comms, &settings, &startup_line);
    }
    let reader_name = strategy_control::strategy_name(&strategy_id_for_config(config)?);
    let mut feed = DirectFeed::start(client, subjects.direct, &reader_name)
        .map_err(|error| CliError::Live(format!("{error:#}")))?;
    drive_live(&mut runtime, &mut feed, &comms, &settings, &startup_line)
}

pub(super) trait LiveFeed {
    #[cfg(test)]
    fn simulation_complete(&self) -> bool {
        false
    }

    fn has_pending_data(&mut self) -> anyhow::Result<bool>;

    fn next_message(&mut self, timeout: Duration, busy_poll: bool) -> anyhow::Result<LiveRead>;
}

impl LiveFeed for NatsClient {
    fn has_pending_data(&mut self) -> anyhow::Result<bool> {
        NatsClient::has_pending_data(self)
    }

    fn next_message(&mut self, timeout: Duration, busy_poll: bool) -> anyhow::Result<LiveRead> {
        next_live_message(self, timeout, busy_poll)
    }
}

pub(super) fn drive_live<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    feed: &mut impl LiveFeed,
    comms: &strategy_control::StrategyComms,
    settings: &ShadowLiveSettings,
    startup_line: &str,
) -> Result<String, CliError> {
    let mut stats = ShadowLiveStats::default();
    runtime.strategy_log.attach(comms);
    runtime
        .strategy_log
        .info(now_timestamp_ns(), format!("started {startup_line}"));
    runtime.publish_status_force(comms, now_timestamp_ns());
    pin_loop_thread(settings.pin_cpu)?;

    shut_down_on_panic(runtime, &mut stats, |runtime, stats| {
        live_loop(runtime, &mut *feed, comms, stats, settings)
    })
}

/// Run `run`, and if it panics, stop through the graceful shutdown as any
/// fatal error does: an unwind straight out of the process would leave the
/// quotes resting at their last prices with nothing managing them. The
/// runtime may be half-updated by then, but it can still request cancels,
/// and the venue sweep backs them up.
fn shut_down_on_panic<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
    run: impl FnOnce(&mut LiveRuntime<V>, &mut ShadowLiveStats) -> Result<String, CliError>,
) -> Result<String, CliError> {
    panic::catch_unwind(AssertUnwindSafe(|| run(&mut *runtime, &mut *stats))).unwrap_or_else(
        |payload| {
            // A simulated kill, which like a real one runs no shutdown.
            #[cfg(test)]
            if payload.is::<simulation_test::Crashed>() {
                panic::resume_unwind(payload);
            }
            let error = CliError::Live(format!("panic: {}", panic_message(payload.as_ref())));
            Err(stop_after_error(runtime, stats, "panic", error))
        },
    )
}

/// The text a panic was raised with.
fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// The loop itself: returns only through a graceful shutdown, or with an
/// error after one, unless the cancel-reject policy stops it at once.
fn live_loop<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    feed: &mut impl LiveFeed,
    comms: &strategy_control::StrategyComms,
    stats: &mut ShadowLiveStats,
    settings: &ShadowLiveSettings,
) -> Result<String, CliError> {
    const MAX_CONSECUTIVE_BAD_ENVELOPES: u64 = 50;
    let mut consecutive_bad_envelopes: u64 = 0;
    let mut parser = monte_market_data::live_consume::MarketDataParser::default();
    loop {
        if shutdown_requested() {
            return graceful_shutdown(runtime, stats, "signal");
        }
        if let Some(summary) = between_messages(runtime, comms, stats)? {
            return Ok(summary);
        }

        // A timed event that has come due runs once no packet is waiting. On
        // venues that opt in (e.g. `--live-sim`), overdue strategy clock/markout
        // timers and engine deadlines preempt pending feed packets without
        // running feed-silence checks while packets are waiting on the socket.
        let now = now_timestamp_ns();
        let preempted = overdue_timer_preempts_feed(
            runtime.runner.venue.prioritizes_overdue_timers(),
            runtime.next_preemptible_timer_ns(),
            now,
        );
        let event_runs = preempted
            || (live_event_due(runtime.next_timed_event_ns(), now)
                && match feed.has_pending_data() {
                    Ok(waiting) => !waiting,
                    Err(error) => return Err(stop_after_feed_error(runtime, stats, error)),
                });
        if event_runs {
            let cycles = match runtime.on_timed_event_with_silence_check(now, !preempted) {
                Ok(cycles) => cycles,
                Err(error) => {
                    return Err(stop_after_error(runtime, stats, "time_clock_error", error));
                }
            };
            stats.busy.ran_clock_event();
            if let Some(summary) = after_strategy_cycles(runtime, comms, stats, &cycles)? {
                return Ok(summary);
            }
            continue;
        }

        #[cfg(test)]
        if feed.simulation_complete() {
            return graceful_shutdown(runtime, stats, "simulation end");
        }
        let timeout = live_poll_timeout(runtime.next_wakeup_ns(), now);
        stats.busy.finish(&mut stats.busy_timings);
        let (message, direct) = match feed.next_message(timeout, settings.busy_poll) {
            Ok(LiveRead::Message(message)) => (message, false),
            Ok(LiveRead::DirectMessage(message)) => (message, true),
            Ok(LiveRead::Direct(event)) => {
                stats.busy.begin(
                    Instant::now(),
                    envelope_timing::BusyCause::DirectConnection,
                    &mut stats.busy_timings,
                );
                let cycles = match runtime.on_direct_event(event, now_timestamp_ns()) {
                    Ok(cycles) => cycles,
                    Err(error) => {
                        return Err(stop_after_error(runtime, stats, "market_data_error", error));
                    }
                };
                if let Some(summary) = after_strategy_cycles(runtime, comms, stats, &cycles)? {
                    return Ok(summary);
                }
                continue;
            }
            Ok(LiveRead::VenueWoke) => {
                stats.busy.begin(
                    Instant::now(),
                    envelope_timing::BusyCause::Venue,
                    &mut stats.busy_timings,
                );
                continue;
            }
            Ok(LiveRead::Idle) => {
                stats.busy.begin(
                    Instant::now(),
                    envelope_timing::BusyCause::Timeout,
                    &mut stats.busy_timings,
                );
                continue;
            }
            Err(_) if shutdown_requested() => {
                return graceful_shutdown(runtime, stats, "signal");
            }
            Err(error) => return Err(stop_after_feed_error(runtime, stats, error)),
        };
        let packet_receive_ts = now_timestamp_ns();
        let received_at = Instant::now();
        stats.busy.begin(
            received_at,
            envelope_timing::BusyCause::BadEnvelope,
            &mut stats.busy_timings,
        );
        stats.messages += 1;

        let preview = monte_market_data::live_consume::recorder_image_preview(&message.payload);
        let deferred = preview.as_ref().map(|_| message.payload.as_slice());
        match preview.map_or_else(|| parser.parse(&message.payload), |e| Ok(Some(e))) {
            Ok(Some(envelope)) => {
                let instrument = envelope.meta.instrument.clone();
                let recovery = match runtime.backlog_delivery_gate(&envelope, packet_receive_ts) {
                    Ok(recovery) => recovery,
                    Err(error) => {
                        return Err(stop_after_error(
                            runtime,
                            stats,
                            "backlog_recovery_error",
                            error,
                        ));
                    }
                };
                if let Some(cycles) = recovery {
                    if let Some(summary) = after_strategy_cycles(runtime, comms, stats, &cycles)? {
                        return Ok(summary);
                    }
                    stats
                        .busy
                        .set_cause(envelope_timing::BusyCause::Envelope(instrument));
                    consecutive_bad_envelopes = 0;
                } else {
                    stats.record_meta(&envelope.meta);
                    if direct {
                        &mut stats.direct_delivery_timings
                    } else {
                        &mut stats.delivery_timings
                    }
                    .record_delivery(envelope.meta.published_ts_ns, packet_receive_ts);
                    stats.packets += u64::from(envelope.packet.is_some());
                    // Every envelope goes to the runtime, with or without a
                    // packet: one that normalizes to nothing still accounts for
                    // its publisher sequence, and the cancels a gap forces have
                    // to reach the venue like any others.
                    let cycles =
                        match runtime.process_envelope(envelope, packet_receive_ts, deferred) {
                            Ok(cycles) => cycles,
                            Err(error) => {
                                return Err(stop_after_error(
                                    runtime,
                                    stats,
                                    "market_data_error",
                                    error,
                                ));
                            }
                        };
                    if let Some(summary) = after_strategy_cycles(runtime, comms, stats, &cycles)? {
                        return Ok(summary);
                    }
                    stats
                        .envelope_timings
                        .record(received_at.elapsed(), instrument.as_str());
                    stats
                        .busy
                        .set_cause(envelope_timing::BusyCause::Envelope(instrument));
                    consecutive_bad_envelopes = 0;
                }
            }
            Ok(None) => {
                stats.heartbeats += 1;
                stats.busy.set_cause(envelope_timing::BusyCause::Heartbeat);
                consecutive_bad_envelopes = 0;
            }
            Err(error) => {
                stats.bad_envelopes += 1;
                consecutive_bad_envelopes += 1;
                monte_venues::events::market_data_parse_failed(
                    &message.subject,
                    format_args!("{error:#}"),
                );
                if consecutive_bad_envelopes >= MAX_CONSECUTIVE_BAD_ENVELOPES {
                    return Err(stop_after_feed_error(
                        runtime,
                        stats,
                        anyhow::anyhow!(
                            "{consecutive_bad_envelopes} consecutive malformed market data envelopes on {}: {error:#}",
                            message.subject
                        ),
                    ));
                }
            }
        }

        if settings.status_every_messages > 0
            && stats
                .messages
                .is_multiple_of(settings.status_every_messages)
        {
            println!(
                "{}{}",
                stats.status_line(runtime.post_trade_metrics()),
                runtime.waiting_for_feeds_suffix()
            );
        }

        if settings
            .max_messages
            .is_some_and(|max_messages| stats.messages >= max_messages)
        {
            runtime.publish_status_force(comms, now_timestamp_ns());
            return graceful_shutdown(runtime, stats, "max_messages");
        }

        if shutdown_requested() {
            return graceful_shutdown(runtime, stats, "signal");
        }
    }
}

/// What follows the cycles a packet or clock tick ran: count them, take the
/// venue's replies to the orders they sent, apply the cancel-reject policy,
/// and publish status. Returns a summary when the policy ends the run.
fn after_strategy_cycles<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    comms: &strategy_control::StrategyComms,
    stats: &mut ShadowLiveStats,
    cycles: &[StrategyEngineCycle],
) -> Result<Option<String>, CliError> {
    stats.record_market_cycles(cycles);
    let packet_order_events = runtime.take_packet_order_event_cycles();
    if !packet_order_events.is_empty() {
        stats.record_order_event_cycles(&packet_order_events);
    }
    if let Err(error) = drain_venue(runtime, stats) {
        return Err(stop_after_error(runtime, stats, "venue_error", error));
    }
    if let Some(summary) = maybe_handle_cancel_reject_policy(runtime, stats)? {
        return Ok(Some(summary));
    }
    runtime.log_mode_and_feed_changes(now_timestamp_ns());
    runtime.publish_status_if_due(comms, now_timestamp_ns());
    Ok(None)
}

/// The work each pass of the loop does before waiting for the next message,
/// so it also runs at least every `LIVE_NATS_POLL_TIMEOUT` while the feed is
/// quiet: the venue's fills, acks, and failures arrive on its own threads, and
/// waiting for the next packet to take them would hold them back as long as
/// the feed stays quiet. Returns a summary when the cancel-reject policy ends the run.
pub(super) fn between_messages<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    comms: &strategy_control::StrategyComms,
    stats: &mut ShadowLiveStats,
) -> Result<Option<String>, CliError> {
    if let Err(error) = drain_controls(runtime, comms, stats) {
        return Err(stop_after_error(runtime, stats, "control_error", error));
    }
    match drain_venue(runtime, stats) {
        Ok(true) => runtime.publish_status_if_due(comms, now_timestamp_ns()),
        Ok(false) => {}
        Err(error) => return Err(stop_after_error(runtime, stats, "venue_error", error)),
    }
    if let Some(summary) = maybe_handle_cancel_reject_policy(runtime, stats)? {
        return Ok(Some(summary));
    }
    if runtime.release_expired_feed_holds(now_timestamp_ns()) {
        runtime.publish_status_if_due(comms, now_timestamp_ns());
    }
    runtime.log_mode_and_feed_changes(now_timestamp_ns());
    Ok(None)
}

/// The NATS connection failed, for example because the server restarted.
/// Stop the way any other failure does, cancelling every resting order and
/// sweeping the venue: an exit straight from here would leave the quotes
/// resting at their last prices with nothing managing them.
fn stop_after_feed_error<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
    error: anyhow::Error,
) -> CliError {
    let error = CliError::Live(format!("{error:#}"));
    stop_after_error(runtime, stats, "nats_error", error)
}

fn stop_after_error<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
    reason: &str,
    error: CliError,
) -> CliError {
    monte_venues::events::process_fatal_error(reason, &error);
    runtime
        .strategy_log
        .error(now_timestamp_ns(), format!("fatal {reason}: {error}"));
    let shutdown_result = graceful_shutdown(runtime, stats, reason);
    live_error_after_shutdown_result(error, shutdown_result)
}

pub(super) fn live_error_after_shutdown_result(
    error: CliError,
    shutdown_result: Result<String, CliError>,
) -> CliError {
    let original = error.to_string();
    match shutdown_result {
        Ok(summary) => CliError::Live(format!(
            "fatal live error: {original}; graceful shutdown completed: {summary}"
        )),
        Err(shutdown_error) => CliError::Live(format!(
            "fatal live error: {original}; graceful shutdown failed: {shutdown_error}"
        )),
    }
}

/// Every live exit runs through here, so this is the one place that has to get
/// the shutdown's own log entries out before the process goes away.
pub(super) fn graceful_shutdown<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
    reason: &str,
) -> Result<String, CliError> {
    runtime.runner.venue.begin_shutdown();
    // A panic in the cancels, such as from state a panic in the loop left
    // half-updated, must still reach the sweep.
    let (result, unresolved) = match panic::catch_unwind(AssertUnwindSafe(|| {
        let result = cancel_open_orders_for_shutdown(runtime, stats, reason);
        let open_instruments = runtime.open_order_instruments();
        (result, open_instruments)
    })) {
        Ok((result, open_instruments)) => (result, (reason != "panic").then_some(open_instruments)),
        Err(payload) => (
            Err(CliError::Live(format!(
                "shutdown cancels panicked: {}",
                panic_message(payload.as_ref())
            ))),
            None,
        ),
    };
    // Include terminal events delivered by the sweep in the final counters.
    let sweep = finish_shutdown(runtime, stats, unresolved.as_ref());
    let result = result.and_then(|failure| {
        let summary = format!(
            "live graceful shutdown reason={reason} open_orders={} {}",
            runtime.open_order_count(),
            stats.status_line(runtime.post_trade_metrics())
        );
        match failure {
            None => Ok(summary),
            Some(error) => Err(CliError::Live(format!("{error}; {summary}"))),
        }
    });
    // A venue that failed during the cancels fails the shutdown, though the
    // others' cancels went out.
    let result = match (result, runtime.runner.venue.shutdown_summary()) {
        (Ok(summary), Some(undone)) => Err(CliError::Live(format!("{summary} {undone}"))),
        (Err(error), Some(undone)) => Err(CliError::Live(format!("{error} {undone}"))),
        (result, None) => result,
    };
    if let Err(error) = &sweep {
        runtime
            .strategy_log
            .error(now_timestamp_ns(), format!("shutdown sweep: {error}"));
    }
    // Includes the shutdown's own change to `Stopped`, and any change the
    // last cycle made before the exit that brought us here.
    runtime.log_mode_and_feed_changes(now_timestamp_ns());
    runtime.strategy_log.flush();
    shutdown_outcome(result, sweep)
}

/// Combine the shutdown cancels' result with the venue sweep's. Neither is
/// dropped: the cancels' summary carries the run's final stats.
fn shutdown_outcome(
    cancels: Result<String, CliError>,
    sweep: Result<Option<String>, CliError>,
) -> Result<String, CliError> {
    match (cancels, sweep) {
        (Ok(summary), Ok(None)) => Ok(summary),
        (Ok(summary), Ok(Some(swept))) => Ok(format!("{summary} {swept}")),
        (Ok(summary), Err(error)) => Err(CliError::Live(format!(
            "{summary}; shutdown sweep: {error}"
        ))),
        (Err(error), Ok(_)) => Err(error),
        (Err(error), Err(sweep_error)) => Err(CliError::Live(format!(
            "{error}; shutdown sweep: {sweep_error}"
        ))),
    }
}

/// Cancel every open order until none is open or the grace runs out. A
/// failed round does not end it: the next takes the venue's replies the
/// failure left, and cancels orders acknowledged since. The first error is
/// returned once it ends. It ends at once only when the venue reports itself
/// unhealthy, since it then takes no cancels and returns no events; the venue
/// sweep comes next either way. With several venues, one that fails is set
/// aside instead (`MultiLiveVenue::begin_shutdown`).
fn cancel_open_orders_for_shutdown<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
    reason: &str,
) -> Result<Option<String>, CliError> {
    let grace = runtime.shutdown_grace();
    monte_venues::events::process_stopping(reason, grace);
    let deadline = instant_now() + grace;
    let mut first_error: Option<String> = None;
    let mut last_logged: Option<String> = None;
    loop {
        if let Some(reason) = runtime.cancel_reject_stop_reason() {
            return Err(CliError::Live(reason));
        }
        let round = shutdown_cancel_round(runtime, stats);
        if let Some(reason) = runtime.cancel_reject_stop_reason() {
            return Err(CliError::Live(reason));
        }
        let venue_down = match round {
            Ok(()) => false,
            Err(error) => {
                let error = error.to_string();
                // The same error again next round adds nothing to the log.
                if last_logged.as_deref() != Some(error.as_str()) {
                    monte_venues::events::order_cancel_failed(None, None, &error);
                    runtime
                        .strategy_log
                        .error(now_timestamp_ns(), format!("shutdown cancels: {error}"));
                    last_logged = Some(error.clone());
                }
                first_error.get_or_insert(error);
                runtime.runner.venue.check_health().is_err()
            }
        };

        let open_orders = runtime.open_order_count();
        if open_orders == 0 || venue_down || instant_now() >= deadline {
            return Ok(first_error);
        }

        monte_core::clock::sleep(SHUTDOWN_POLL_INTERVAL);
    }
}

/// Request cancels for every cancelable order and take the venue's replies.
fn shutdown_cancel_round<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    let cancel_result = runtime.request_shutdown_cancels(now_timestamp_ns());
    if let Ok(cycle) = &cancel_result {
        stats.record_market_cycles(std::slice::from_ref(cycle));
    }
    let drain_result = account_shutdown_events(runtime, stats);
    runtime
        .runner
        .venue
        .check_health()
        .map_err(|error| CliError::Live(error.to_string()))?;
    cancel_result?;
    drain_result?;
    Ok(())
}

fn account_shutdown_events<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    let cycles = runtime
        .runner
        .drain_for_shutdown()
        .map_err(|error| CliError::Live(format!("{error:?}")))?;
    runtime.record_order_event_cycles(&cycles);
    stats.record_order_event_cycles(&cycles);
    runtime.runner.venue.sync_positions(&runtime.runner.engine);
    Ok(())
}

fn finish_shutdown<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
    unresolved: Option<&BTreeSet<InstrumentId>>,
) -> Result<Option<String>, CliError> {
    let sweep = runtime.runner.venue.sweep_after_shutdown(unresolved);
    // Workers may have enqueued fills between the last poll and termination.
    let accounting = account_shutdown_events(runtime, stats);
    match (sweep, accounting) {
        (Err(sweep), Err(accounting)) => Err(CliError::Live(format!("{sweep}, {accounting}"))),
        (sweep, Ok(())) => sweep,
        (_, Err(error)) => Err(error),
    }
}

fn maybe_handle_cancel_reject_policy<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
) -> Result<Option<String>, CliError> {
    if let Some(reason) = runtime.cancel_reject_stop_reason() {
        runtime
            .strategy_log
            .error(now_timestamp_ns(), format!("stopping: {reason}"));
        let sweep = finish_shutdown(runtime, stats, None);
        if let Err(error) = &sweep {
            runtime
                .strategy_log
                .error(now_timestamp_ns(), format!("shutdown sweep: {error}"));
        }
        runtime.log_mode_and_feed_changes(now_timestamp_ns());
        runtime.strategy_log.flush();
        return shutdown_outcome(Err(CliError::Live(reason)), sweep).map(Some);
    }
    if let Some(reason) = runtime.take_cancel_reject_shutdown_reason() {
        runtime
            .strategy_log
            .error(now_timestamp_ns(), format!("graceful shutdown: {reason}"));
        return graceful_shutdown(runtime, stats, &reason).map(Some);
    }
    Ok(None)
}

/// Returns whether the venue had any events.
fn drain_venue<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
    stats: &mut ShadowLiveStats,
) -> Result<bool, CliError> {
    // Before draining, never after: what a venue thread queues from here on
    // is either drained below or leaves the wake set for the next wait.
    if let Some(wake) = live_wake::installed() {
        wake.take();
    }
    let mut took_events = false;
    loop {
        let cycles = runtime
            .poll_venue()
            .map_err(|error| CliError::Live(format!("{error:?}")))?;
        if cycles.is_empty() {
            runtime.runner.venue.sync_positions(&runtime.runner.engine);
            return Ok(took_events);
        }
        took_events = true;
        stats.record_order_event_cycles(&cycles);
    }
}

fn drain_controls<V: LiveVenue>(
    runtime: &mut LiveRuntime<V>,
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
        drain_venue(runtime, stats)?;
        runtime.publish_status_if_due(comms, now_timestamp_ns());
    }
}

#[path = "cancel_reject_policy.rs"]
mod cancel_reject_policy;
pub(super) use cancel_reject_policy::CancelRejectPolicy;

pub(super) type LiveRunner<V> = StrategyRunner<V, RuntimePostTradeSink>;

/// The strategy runner plus what the live loop tracks around it: the clock-
/// driven event loop, status publishing, and the cancel-reject policy.
pub(super) struct LiveRuntime<V: LiveVenue> {
    pub(super) runner: LiveRunner<V>,
    event_loop: VenueEventLoop,
    last_metrics: Option<StrategyMetrics>,
    status_sequence: u64,
    last_status_publish: Option<Instant>,
    status_dirty: bool,
    action_diagnostics: strategy_control::StrategyActionDiagnostics,
    fill_markouts: strategy_control::FillMarkouts,
    cancel_reject_policy: CancelRejectPolicy,
    pub(super) shutdown_grace: Duration,
    /// Validity as of the last packet, so the seeded transition is logged once.
    feeds_valid: bool,
    pub(super) strategy_log: strategy_control::StrategyLog,
    feed_log: strategy_control::FeedLog,
    feed_sequences: FeedSequences,
    feed_silence: FeedSilence,
    packet_order_event_cycles: Vec<StrategyEngineOrderEventCycle>,
    pub(super) backlog_recovery: BacklogRecovery,
}

impl<V: LiveVenue> LiveRuntime<V> {
    /// Wrap a runner whose venue is ready to trade. Lifecycle timestamps come
    /// from the wall clock, as every live venue reports them.
    /// `shutdown_grace` bounds how long graceful shutdown waits for its cancels
    /// to be confirmed.
    pub(super) fn new(
        mut runner: LiveRunner<V>,
        config: &RuntimeConfig,
        shutdown_grace: Duration,
    ) -> Result<Self, CliError> {
        crate::configure_signal_graph(&mut runner.engine);
        runner.enable_wall_clock_lifecycle_timestamps();
        runner.engine.market_data.record_stale_order_removals();
        let clock_config = EventLoopClockConfig::from_signal_configs(&config.strategy.signals)
            .and_then(|clock_config| {
                clock_config.with_timer_clock(
                    strategy_control::MARKOUT_TIMER_TOKEN,
                    strategy_control::MARKOUT_TIMER_INTERVAL_NS,
                    None,
                )
            })
            .map_err(RuntimeBuildError::from)?;
        let fill_markouts = strategy_control::FillMarkouts::for_engine(&runner.engine);
        Ok(Self {
            runner,
            event_loop: VenueEventLoop::live(clock_config),
            last_metrics: None,
            status_sequence: 0,
            last_status_publish: None,
            status_dirty: false,
            action_diagnostics: strategy_control::StrategyActionDiagnostics::default(),
            fill_markouts,
            cancel_reject_policy: CancelRejectPolicy::default(),
            shutdown_grace,
            feeds_valid: false,
            strategy_log: strategy_control::StrategyLog::disabled(),
            feed_log: strategy_control::FeedLog::default(),
            feed_sequences: FeedSequences::default(),
            feed_silence: FeedSilence::from_config(config),
            packet_order_event_cycles: Vec::new(),
            backlog_recovery: BacklogRecovery::default(),
        })
    }

    /// Report when the strategy first meets its feed requirements.
    fn report_feed_validity(&mut self) {
        if self.feeds_valid {
            return;
        }
        if self.runner.engine.feeds_valid() {
            self.feeds_valid = true;
            self.status_dirty = true;
            println!("live feed requirements met");
        }
    }

    /// Appended to the periodic status line while the strategy is held back,
    /// and empty while all feed requirements are met.
    fn waiting_for_feeds_suffix(&self) -> String {
        let waiting = self
            .runner
            .engine
            .unseeded_feeds()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        if waiting.is_empty() {
            String::new()
        } else {
            format!(" waiting_for_feeds=[{}]", waiting.join(","))
        }
    }

    fn shutdown_grace(&self) -> Duration {
        self.shutdown_grace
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
                "live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now_ns,
            );
        }
        for instrument in self.feed_sequences.overdue_restarts(now_ns) {
            self.report_direct_problem(
                Some(&instrument),
                DataLostReason::Restarted,
                format!(
                    "feed {instrument} has been receiving for two minutes since its recorder \
                     was lost, without its whole book or a new value; holding until then. If \
                     its market is empty, restart the strategy"
                ),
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
                "live",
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
                .map_err(|error| CliError::Live(format!("{error:?}")))?,
        ];
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }

    /// Take one envelope: account for its publisher sequence, then apply the
    /// packet it carries, if any. The sequence belongs to the envelope rather
    /// than to the packet, and an envelope whose updates normalize to nothing
    /// carries no packet while still having consumed one, so the loop hands
    /// every envelope here and nothing else reads the sequence.
    #[cfg(test)]
    pub(super) fn on_envelope(
        &mut self,
        envelope: ParsedEnvelope,
        packet_receive_ts: u64,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        self.process_envelope(envelope, packet_receive_ts, None)
    }

    fn process_envelope(
        &mut self,
        envelope: ParsedEnvelope,
        packet_receive_ts: u64,
        deferred: Option<&[u8]>,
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
                "live",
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
                    .map_err(|error| CliError::Live(format!("{error:?}")))?,
            );
            self.record_market_cycles(&cycles);
        }
        self.feed_silence
            .heard_envelope(&self.runner.engine.market_data, &envelope, now);
        let Some(packet) = envelope.packet else {
            return Ok(cycles);
        };
        cycles.extend(self.process_market_data_packet(
            packet,
            now,
            action_lifecycle_from_envelope(&envelope.meta, packet_receive_ts),
            Some(&envelope.meta),
            deferred,
        )?);
        Ok(cycles)
    }

    #[cfg(test)]
    pub(super) fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
        received_ns: u64,
        action_lifecycle_timestamps: ActionLifecycleTimestamps,
        envelope: Option<&EnvelopeMeta>,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        self.process_market_data_packet(
            packet,
            received_ns,
            action_lifecycle_timestamps,
            envelope,
            None,
        )
    }

    fn process_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
        received_ns: u64,
        action_lifecycle_timestamps: ActionLifecycleTimestamps,
        envelope: Option<&EnvelopeMeta>,
        deferred: Option<&[u8]>,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let mut cycles = Vec::new();
        // The packet's `now_ns`, cycles, feed checks and logs all read this
        // one time, not the recorder's clock the packet carries.
        let now = self.runner.engine.market_data.set_live_now_ns(received_ns);
        let crossed_before = self.runner.engine.crossed_feeds().clone();
        let instrument = packet.instrument().clone();
        let gapped_before = self.runner.engine.market_data.feed_is_gapped(&instrument);
        // Marked before the packet is applied, so data the strategy cannot
        // trust never prices an order, and recovering releases the hold in the
        // same cycle. Strictly older out-of-order off-chain packets are dropped
        // before mutating the book, while repeated timestamps (minute images)
        // and unexpected venue snapshots skip feed-age checks.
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
                    println!("live {message}");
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
                "live",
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
                    .map_err(|error| CliError::Live(format!("{error:?}")))?,
            );
        }
        if let Some(hold) = self.feed_sequences.restarted_feed_change(
            &self.runner.engine.market_data,
            &instrument,
            gapped_before,
        ) && let Some(trigger) = report_feed_hold(
            &hold,
            "live",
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
                    .map_err(|error| CliError::Live(format!("{error:?}")))?,
            );
        }
        if !unexpected_snapshots.is_empty() {
            report_snapshot_drops(
                &unexpected_snapshots,
                "live",
                &mut self.strategy_log,
                &mut self.status_dirty,
                now,
            );
        }
        if let Some(packet) = packet {
            let instrument = packet.instrument().clone();
            let recovered =
                (self.feed_sequences).recover_from(&mut self.runner.engine.market_data, &packet);
            // Health checks may retain a recorder image after a gap, a
            // restart or an age change. Never apply the preview to the book.
            let packet = if let Some(payload) = deferred {
                monte_market_data::live_consume::parse_market_data_envelope(payload)
                    .map_err(|error| CliError::Live(error.to_string()))?
                    .and_then(|full| full.packet)
                    .ok_or_else(|| CliError::Live("missing deferred recorder image".into()))?
            } else {
                packet
            };
            let mut handler = LiveRuntimeLoopHandler {
                runner: &mut self.runner,
                fill_markouts: &mut self.fill_markouts,
                action_lifecycle_timestamps,
                envelope,
                cycles: Vec::new(),
                order_event_cycles: Vec::new(),
            };
            self.event_loop
                .process_live_packet(packet, now, &mut handler)
                .map_err(|error| CliError::Live(format!("{error:?}")))?;
            let order_event_cycles = handler.order_event_cycles;
            cycles.extend(handler.cycles);
            self.record_order_event_cycles(&order_event_cycles);
            self.packet_order_event_cycles.extend(order_event_cycles);
            let recovered = recovered.or_else(|| {
                (self.feed_sequences)
                    .recover_seeded(&mut self.runner.engine.market_data, &instrument)
            });
            if let Some(hold) = recovered {
                report_feed_hold(
                    &hold,
                    "live",
                    &mut self.strategy_log,
                    &mut self.status_dirty,
                    now,
                );
            }
        } else if fresh_again {
            // The recorder snapshot that made its feed fresh again is not
            // applied, so no cycle priced against the feed: owe one, as a
            // released gap hold does.
            self.feed_sequences.release_cycle_due = true;
        }
        log_stale_order_removals(&mut self.runner.engine, &mut self.strategy_log, "live", now);
        for change in feed_cross_changes(&self.runner.engine, &crossed_before, envelope) {
            println!("live {}", change.message());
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

    /// Subset of timed events allowed to preempt pending feed packets when
    /// overdue on venues that opt in (`prioritizes_overdue_timers()`).
    /// Excludes `feed_silence` (must not judge a feed silent while its packets
    /// are waiting on the socket) and `release_cycle_due` (`Some(0)` sentinel).
    pub(super) fn next_preemptible_timer_ns(&self) -> Option<u64> {
        earliest_ns([
            self.event_loop.next_live_clock_ns(),
            self.runner.engine.next_deadline_ns(),
        ])
    }

    /// When the loop has to wake even with no message: its next timed event,
    /// a feed hold running out, or a scheduled venue event coming due.
    fn next_wakeup_ns(&self) -> Option<u64> {
        earliest_ns([
            self.next_timed_event_ns(),
            self.feed_sequences.next_hold_expiry_ns(),
            self.runner.venue.next_event_ns(),
        ])
    }

    /// Run the timed event due by `now`, the wall clock: holding any feed gone
    /// silent (when `check_silence` is true, i.e., no packet is waiting on the
    /// feed), then a clock event, whose cycle may also do what the others are
    /// for, then the cycle a released feed hold is owed, then a PnL-mark
    /// resume or trading hours boundary.
    #[cfg(test)]
    pub(super) fn on_timed_event(
        &mut self,
        now: u64,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        self.on_timed_event_with_silence_check(now, true)
    }

    fn on_timed_event_with_silence_check(
        &mut self,
        now: u64,
        check_silence: bool,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let mut cycles = if check_silence {
            self.hold_silent_feeds(now)?
        } else {
            Vec::new()
        };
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
        let trigger = if check_silence && std::mem::take(&mut self.feed_sequences.release_cycle_due)
        {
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
            .map_err(|error| CliError::Live(format!("{error:?}")))?;
        self.record_market_cycles(std::slice::from_ref(&cycle));
        cycles.push(cycle);
        Ok(cycles)
    }

    /// Fire the earliest clock tick due by `now`, the wall clock, if any. Its
    /// `now_ns` and cycles read `now`.
    fn on_live_clock(&mut self, now: u64) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let now = self.runner.engine.market_data.set_live_now_ns(now);
        let mut handler = LiveRuntimeLoopHandler {
            runner: &mut self.runner,
            fill_markouts: &mut self.fill_markouts,
            action_lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            envelope: None,
            cycles: Vec::new(),
            order_event_cycles: Vec::new(),
        };
        self.event_loop
            .process_live_clock(now, &mut handler)
            .map_err(|error| CliError::Live(format!("{error:?}")))?;
        let cycles = handler.cycles;
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }

    pub(super) fn take_packet_order_event_cycles(&mut self) -> Vec<StrategyEngineOrderEventCycle> {
        std::mem::take(&mut self.packet_order_event_cycles)
    }

    fn poll_venue(&mut self) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        // A worker failure can coincide with late fills for pruned orders.
        // Their reconciliation details are only available in this poll.
        let poll = self.runner.poll_venue_all();
        for payment in &poll.funding {
            let action = if payment.quote < 0.0 {
                "paid"
            } else {
                "received"
            };
            self.strategy_log.info(
                payment.timestamp,
                format!(
                    "{action} {} funding on {}",
                    payment.quote.abs(),
                    payment.instrument
                ),
            );
        }
        match poll.errors.as_slice() {
            [] => {
                self.record_order_event_cycles(&poll.cycles);
                Ok(poll.cycles)
            }
            [error] => Err(CliError::Live(format!("{error:?}"))),
            errors => Err(CliError::Live(format!("{errors:?}"))),
        }
    }

    fn request_shutdown_cancels(
        &mut self,
        timestamp: u64,
    ) -> Result<StrategyEngineCycle, CliError> {
        self.runner
            .request_shutdown_cancels(timestamp)
            .inspect(|cycle| {
                self.record_market_cycles(std::slice::from_ref(cycle));
            })
            .map_err(|error| CliError::Live(format!("{error:?}")))
    }

    pub(super) fn open_order_count(&self) -> usize {
        self.runner
            .engine
            .order_manager
            .unordered_values()
            .filter(|order| order.is_open())
            .count()
    }

    fn open_order_instruments(&self) -> BTreeSet<InstrumentId> {
        self.runner
            .engine
            .order_manager
            .unordered_values()
            .filter(|order| order.is_open())
            .map(|order| order.instrument.clone())
            .collect()
    }

    fn post_trade_metrics(&self) -> monte_post_trade::AsyncPostTradeMetrics {
        self.runner.post_trade_sink.metrics()
    }

    pub(super) fn apply_initial_mode(&mut self, mode: Option<StrategyMode>) {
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
        if log_mode_changes(&mut self.runner.engine, &mut self.strategy_log, "live", now) {
            self.status_dirty = true;
        }
        self.feed_log
            .log_changes(&self.runner.engine.market_data, &mut self.strategy_log, now);
    }

    /// The counts kept here, with the gas the venue has spent as of now.
    fn status_diagnostics(&self) -> strategy_control::StrategyActionDiagnostics {
        strategy_control::StrategyActionDiagnostics {
            gas_spent_mon: self.runner.venue.gas_spent_mon(),
            ..self.action_diagnostics
        }
    }

    fn publish_status_force(&mut self, comms: &strategy_control::StrategyComms, timestamp: u64) {
        let diagnostics = self.status_diagnostics();
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            diagnostics,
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
        let diagnostics = self.status_diagnostics();
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            diagnostics,
            &self.fill_markouts,
        );
        Ok((
            strategy_control::accepted_response(message, snapshot),
            cycle,
        ))
    }

    fn record_market_cycles(&mut self, cycles: &[StrategyEngineCycle]) {
        self.report_feed_validity();
        // After every cycle, whether a packet or a timer ran it, and only then.
        if !cycles.is_empty() {
            log_order_minimum_notices(
                &mut self.runner.engine,
                &mut self.strategy_log,
                "live",
                now_timestamp_ns(),
            );
        }
        if market_cycles_change_order_state(cycles) {
            self.status_dirty = true;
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
        for cycle in cycles {
            if let Some(OrderEvent::FillReversed {
                internal_order_id,
                fill_id,
                ..
            }) = &cycle.applied_order_event
            {
                fill_reversed(internal_order_id, fill_id);
            }
        }
        self.cancel_reject_policy.record_cycles(cycles);
    }

    fn take_cancel_reject_shutdown_reason(&mut self) -> Option<String> {
        let orders = &self.runner.engine.order_manager;
        self.cancel_reject_policy
            .check_filled_unconfirmed(instant_now(), |internal_order_id| {
                orders
                    .live_order(internal_order_id)
                    .is_some_and(|order| order.status == monte_execution::OrderStatus::PendingFill)
            });
        self.cancel_reject_policy.take_shutdown_reason()
    }

    fn cancel_reject_stop_reason(&self) -> Option<String> {
        self.cancel_reject_policy.stop_reason()
    }
}

struct LiveRuntimeLoopHandler<'a, V: LiveVenue> {
    runner: &'a mut LiveRunner<V>,
    fill_markouts: &'a mut strategy_control::FillMarkouts,
    action_lifecycle_timestamps: ActionLifecycleTimestamps,
    envelope: Option<&'a EnvelopeMeta>,
    cycles: Vec<StrategyEngineCycle>,
    order_event_cycles: Vec<StrategyEngineOrderEventCycle>,
}

impl<V: LiveVenue> EventLoopHandler for LiveRuntimeLoopHandler<'_, V> {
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
                    .map_err(|error| CliError::Live(format!("{error:?}")))?,
            );
        }
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
        self.order_event_cycles
            .extend(V::on_market_data_packet(self.runner, &packet)?);
        self.cycles.push(
            self.runner
                .on_market_data_packet_with_trigger(
                    packet,
                    self.action_lifecycle_timestamps,
                    || self.envelope.map(EnvelopeMeta::market_data_trigger),
                )
                .map_err(|error| CliError::Live(format!("{error:?}")))?,
        );
        #[cfg(test)]
        self.runner
            .venue
            .after_market_data_packet(&self.runner.engine);
        Ok(())
    }
}

#[cfg(test)]
#[path = "live_tests.rs"]
pub(super) mod tests;

#[cfg(test)]
#[path = "feed_silence_tests.rs"]
mod feed_silence_tests;

#[cfg(test)]
#[path = "simulation_test/mod.rs"]
mod simulation_test;
