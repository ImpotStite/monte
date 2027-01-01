use super::gas::{Gas, add_gas_to_summary, check_gas_marks};
#[cfg(feature = "profiling")]
use super::output::SimulationOutputCounts;
#[cfg(feature = "profiling")]
use super::profile::{SimulationProfile, profile_start, record_profile_counter};
use super::records::SimulationStateRecord;
use super::venue_stream::VenueTimeCursor;
use super::{
    batch::MultiSimulationReplayHandler,
    csv::write_state_csv_log,
    event_groups::{EventGroups, OriginalIds, original_id},
    feed_silence::{ReplayFeedSilence, silence_limit_ns},
    handler::{SimulationReplayHandler, SimulationStrategyCase},
    holder_rewards::HolderRewards,
    lookahead::{
        LookaheadReplayHandler, SimulatorLookaheadCursor, run_replay_with_simulator_lookahead,
        run_streaming_replay_with_venue_time,
    },
    order_quota::{case_order_quota, total_quota_cost},
    output::SimulationPostTradeSink,
    spec::{SimulationSpec, SimulationStrategyCaseSpec},
    summary::{
        SimulationRunSummary, SimulationSummary, final_pnl_marks, final_pnl_marks_from_snapshots,
        missing_books,
    },
};
use crate::markouts::FillMarkouts;
use anyhow::{Context, Result, anyhow, bail};
use monte_config::{ArchiveSource, FeedSettings, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId, Timestamp};
use monte_engine::live_feed_health::independent_depth;
use monte_engine::{
    EventLoopClockConfig, FeedPolicyOverride, MarketDataEngine, MarketDataPacket,
    ResolvedFeedPolicy, VenueEventLoop, feed_policy_overrides_from_settings,
};
use monte_market_data::instrument_metadata::is_external_venue;
use monte_market_data::replay::{
    CONTINUOUS_REPLAY_WINDOW_NS, HistoricalArchiveSource, HistoricalFeedSource,
    HistoricalMarketDataReader, HistoricalReplayRun,
};
use monte_signals::SignalRegistry;
use monte_simulator::{
    MultiInstrumentOrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig, SimulatorTimeline,
    venue_time_packets,
};
use monte_strategy::{
    RuntimeBuildOptions, StrategyEngine, StrategyRunner, cancel_identifier_for_instrument,
    pnl_mark::with_default_pnl_mark_signals,
};
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

const DEFAULT_INIT_LOOKBACK_NS: Timestamp = 10 * 1_000_000_000;

pub(crate) fn run_simulation(
    spec: SimulationSpec,
    profile_enabled: bool,
    registry: &SignalRegistry,
) -> Result<SimulationRunSummary> {
    if spec.strategy_cases.len() == 1 {
        let case = &spec.strategy_cases[0];
        let summary = run_single_simulation(&spec, case, profile_enabled, registry)?;
        write_summary_json(&case.output, &summary)?;
        return Ok(SimulationRunSummary::Single(summary));
    }

    let strategies = run_multi_simulation(&spec, profile_enabled, registry)?;
    for case in &spec.strategy_cases {
        write_summary_json(&case.output, &strategies[&case.name])?;
    }
    Ok(SimulationRunSummary::Multi { strategies })
}

/// Writes a case's summary to its `summary_json`, if it names one: the same
/// summary the run prints, so it outlives the process that ran it.
fn write_summary_json(output: &super::spec::OutputSpec, summary: &SimulationSummary) -> Result<()> {
    let Some(path) = &output.summary_json else {
        return Ok(());
    };
    let mut json = serde_json::to_string_pretty(summary)?;
    json.push('\n');
    std::fs::write(path, json)
        .with_context(|| format!("failed to write simulation summary {}", path.display()))
}

fn run_single_simulation(
    spec: &SimulationSpec,
    case: &SimulationStrategyCaseSpec,
    profile_enabled: bool,
    registry: &SignalRegistry,
) -> Result<SimulationSummary> {
    #[cfg(not(feature = "profiling"))]
    let _ = profile_enabled;
    #[cfg(feature = "profiling")]
    let mut profile = {
        let mut profile = SimulationProfile::default();
        profile.set_enabled(profile_enabled);
        profile
    };
    #[cfg(feature = "profiling")]
    let total_start = profile_start(profile.enabled());

    let init_ns = init_ns(spec);
    let options = runtime_options(spec, case);
    let strategy = strategy_for_run(case)?;

    #[cfg(feature = "profiling")]
    let strategy_build_start = profile_start(profile.enabled());
    let engine = StrategyEngine::from_config(&strategy, &options, registry)?;
    #[cfg(feature = "profiling")]
    let engine = {
        let mut engine = engine;
        record_profile_counter(&mut profile.strategy_build, strategy_build_start);
        engine.set_profiling_enabled(profile.enabled());
        engine
    };

    let markouts = spec
        .include_markouts
        .then(|| FillMarkouts::for_engine(&engine));
    let timelines = simulator_timelines(spec);
    let mut simulator = simulator_from_spec(spec, case, &engine)?;
    simulator.set_log_retention(false);
    let mut post_trade_sink =
        SimulationPostTradeSink::create(&case.output, &engine, OriginalIds::new())
            .with_context(|| "failed to open simulation post-trade CSV logs")?;
    // The engine has no feed for an instrument the strategy does not read.
    let instruments: Vec<_> = spec
        .instruments
        .iter()
        .filter(|&instrument| engine.market_data.feeds.contains_key(instrument))
        .cloned()
        .collect();
    post_trade_sink.holder_rewards = HolderRewards::new(spec, &case.starting_positions)?;
    let runner = StrategyRunner::new(engine, simulator, post_trade_sink);
    let replay =
        replay_for_instruments(spec, &instruments, init_ns, replay_end_ns(spec, &timelines))?;
    #[cfg(feature = "profiling")]
    let replay = {
        let mut replay = replay;
        replay.set_profiling_enabled(profile.enabled());
        replay
    };
    let mut event_loop = VenueEventLoop::new(
        init_ns,
        spec.end_ns,
        EventLoopClockConfig::from_signal_configs(&strategy.signals)?,
    )?;
    let mut handler =
        SimulationReplayHandler::new(runner, spec.start_ns, profile_enabled, markouts);
    handler.pnl_periods = spec.pnl_periods.clone();
    handler.feed_silence = replay_feed_silence(spec)?;
    handler.settlements = spec.settlements.clone();
    let run_summary = if timelines.only_receive_time_without_lookahead() {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let mut packet_stream =
            replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = event_loop.run_replay(&mut packet_stream, &mut handler)?;
        packet_stream.take_error()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packet_stream.packet_count() as u64;
            profile.updates_loaded = packet_stream.update_count() as u64;
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        handler.runner.venue.advance_to(spec.end_ns);
        handler.poll_venue_and_record("at end", spec.end_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    } else if timelines.only_venue_time() {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        // Check all feeds for end coverage before matching scans any untimed prefix.
        let mut packet_stream =
            replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        let mut cursors =
            timelines.streaming_venue_cursors(std::slice::from_ref(&timelines), spec, init_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = run_streaming_replay_with_venue_time(
            &mut event_loop,
            &mut packet_stream,
            &mut cursors,
            &mut handler,
        )?;
        packet_stream.take_error()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packet_stream.packet_count() as u64;
            profile.updates_loaded = packet_stream.update_count() as u64;
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        for cursor in cursors {
            cursor.finish(spec.end_ns, &mut handler)?;
        }
        handler.poll_simulator_until("at end", spec.end_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    } else {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let packets = replay.load_packets()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packets.len() as u64;
            profile.updates_loaded = packets.iter().map(|packet| packet.len() as u64).sum();
            record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        }
        let mut cursor = timelines.cursor(&packets, spec.end_ns);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = run_replay_with_simulator_lookahead(
            &mut event_loop,
            &packets,
            std::slice::from_mut(&mut cursor),
            &mut handler,
        )?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        cursor.advance_simulator_to_public_time(
            &packets,
            spec.end_ns,
            packets.len(),
            &mut handler,
        )?;
        handler.poll_simulator_until("at end", spec.end_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    };
    handler.finish_markouts(spec.end_ns);
    handler.feed_silence.finish(spec.end_ns);
    replay.write_provenance_if_configured()?;

    if run_summary.packets_seen == 0 {
        bail!("historical replay loaded no packets");
    }
    if handler.packets_in_window == 0 {
        bail!("historical replay loaded no packets in the requested simulation window");
    }
    warn_of_missing_trades([&handler.runner.venue]);
    let engine = &handler.runner.engine;
    ensure_feeds_seeded(
        "the strategy",
        engine.feeds_never_seeded_in(&engine.market_data),
    )?;

    #[cfg(feature = "profiling")]
    let mut summary = summarize_single_case(&mut handler, &case.output, &spec.gas, &mut profile)?;
    #[cfg(not(feature = "profiling"))]
    let mut summary = summarize_single_case(&mut handler, &case.output, &spec.gas)?;

    #[cfg(feature = "profiling")]
    if profile.enabled() {
        record_profile_counter(&mut profile.total, total_start);
        let mut summary_text = profile.summary();
        summary_text.push_str(&replay.profiling_summary());
        summary_text.push_str(&handler.profile.summary());
        summary_text.push_str(&handler.runner.engine.profiling_summary());
        summary_text.push_str(&handler.runner.engine.market_data.profiling_summary());
        eprint!("{summary_text}");
    }

    let state = &handler.runner.engine.strategy.state;
    summary.funding_quote = spec.include_funding.then_some(state.funding_quote);
    summary.yield_quote = spec.include_yield.then_some(state.yield_quote);
    summary.maker_rewards_quote = spec
        .maker_rewards
        .as_ref()
        .map(|rewards| rewards.quote(&handler.runner.venue));
    summary.order_quota =
        case_order_quota(&spec.order_quota, &case.simulators, &handler.runner.venue);
    summary.order_quota_quote = total_quota_cost(&summary.order_quota);
    let rewards = &handler.runner.post_trade_sink.holder_rewards;
    summary.holder_rewards_quote = rewards.as_ref().map(HolderRewards::total_quote);
    summary.ignore_drawdown_limits = spec.ignore_drawdown_limits;
    summary.silent_feeds = handler.feed_silence.stats(|_| true);
    summary.missing_books = missing_books(&handler.runner.engine);
    Ok(summary)
}

fn replay_feed_silence(spec: &SimulationSpec) -> Result<ReplayFeedSilence> {
    Ok(ReplayFeedSilence::new(
        combined_silence_limits_ns(&spec.strategy_cases, &spec.instruments)?,
        external_feeds(&spec.strategy_cases, &spec.instruments)?,
        spec.start_ns,
    ))
}

/// The instruments replayed from an external archive, chosen by the strategy or,
/// for an `EXT*` venue, by default.
fn external_feeds(
    cases: &[SimulationStrategyCaseSpec],
    instruments: &[InstrumentId],
) -> Result<BTreeSet<InstrumentId>> {
    let sources = combined_feed_sources(cases, instruments)?;
    let is_external = |instrument: &InstrumentId| match sources.get(instrument) {
        Some(feed) => feed.source == HistoricalArchiveSource::External,
        None => {
            (instrument.as_str().split_once('.')).is_some_and(|(venue, _)| is_external_venue(venue))
        }
    };
    Ok(cases
        .iter()
        .flat_map(|case| case_instruments(case, instruments))
        .filter(is_external)
        .collect())
}

/// Each instrument's silence limit, in nanoseconds. Cases that read the same
/// feed must agree on it: they share one `MarketDataEngine`, and with it the
/// mark that says the feed is silent.
fn combined_silence_limits_ns(
    cases: &[SimulationStrategyCaseSpec],
    spec_instruments: &[InstrumentId],
) -> Result<BTreeMap<InstrumentId, u64>> {
    let mut seen: BTreeMap<InstrumentId, (&str, u64)> = BTreeMap::new();
    for case in cases {
        for instrument in case_instruments(case, spec_instruments) {
            let seconds = (case.strategy.feed_settings.get(&instrument))
                .and_then(|settings| settings.max_feed_silence_seconds);
            let limit_ns = silence_limit_ns(&instrument, seconds);
            let (first_name, first_ns) = *seen
                .entry(instrument.clone())
                .or_insert((case.name.as_str(), limit_ns));
            if first_ns != limit_ns {
                bail!(
                    "strategy case {} has a different feed_settings.{instrument}.max_feed_silence_seconds \
                     than strategy case {first_name}; run them separately",
                    case.name
                );
            }
        }
    }
    Ok(seen
        .into_iter()
        .map(|(instrument, (_, limit_ns))| (instrument, limit_ns))
        .collect())
}

fn run_multi_simulation(
    spec: &SimulationSpec,
    profile_enabled: bool,
    registry: &SignalRegistry,
) -> Result<BTreeMap<String, SimulationSummary>> {
    #[cfg(not(feature = "profiling"))]
    let _ = profile_enabled;
    #[cfg(feature = "profiling")]
    let mut profile = {
        let mut profile = SimulationProfile::default();
        profile.set_enabled(profile_enabled);
        profile
    };
    #[cfg(feature = "profiling")]
    let total_start = profile_start(profile.enabled());

    let init_ns = init_ns(spec);
    let mut case_strategies: Vec<StrategyConfig> = spec
        .strategy_cases
        .iter()
        .map(strategy_for_run)
        .collect::<Result<_>>()?;
    // Cases must agree on a signal they share, which the copies would hide.
    combined_signal_configs_from_strategies(&spec.strategy_cases, &case_strategies)?;
    let event_groups = EventGroups::split(
        spec.strategy_cases.iter().map(|case| case.name.clone()),
        &mut case_strategies,
        &spec.instruments,
        registry,
    )?;
    let feeds = event_groups.feeds(&spec.instruments);
    let signal_configs =
        combined_signal_configs_from_strategies(&spec.strategy_cases, &case_strategies)?;
    let feed_policy_overrides =
        combined_feed_policy_overrides(&spec.strategy_cases, &spec.instruments)?;
    let mut market_data =
        MarketDataEngine::from_signal_configs(&signal_configs, feeds.clone(), registry)?;
    event_groups.scope_signals(&mut market_data);
    market_data.set_feed_policy_overrides(feed_policy_overrides);
    #[cfg(feature = "profiling")]
    market_data.set_profiling_enabled(profile.enabled());

    let mut book_depths = BTreeMap::new();
    let mut scalar_only = BTreeMap::new();
    let mut groups: Vec<_> = event_groups
        .events
        .iter()
        .map(|events| (events.clone(), Vec::new()))
        .collect();
    for ((case, strategy), &group) in
        (spec.strategy_cases.iter().zip(&case_strategies)).zip(&event_groups.of_case)
    {
        let options = runtime_options(spec, case);
        let engine = StrategyEngine::from_config(strategy, &options, registry)
            .with_context(|| format!("failed to build strategy case {}", case.name))?;
        add_book_depths(&mut book_depths, &case.name, &engine)?;
        check_freshness_rules(&mut scalar_only, &case.name, &engine)?;
        // A scalar seeds a shared feed only when it would for every case that
        // has the feed, so a feed valid here is valid for each of them.
        for (instrument, feed) in engine.market_data.feeds.iter() {
            if !feed.seed_on_scalar() {
                market_data.set_feed_seed_on_scalar(instrument, false);
            }
        }
        #[cfg(feature = "profiling")]
        let engine = {
            let mut engine = engine;
            engine.set_profiling_enabled(profile.enabled());
            engine
        };
        let markouts = spec
            .include_markouts
            .then(|| FillMarkouts::for_engine(&engine));
        let mut simulator = simulator_from_spec(spec, case, &engine)?;
        simulator.set_log_retention(false);
        let mut post_trade_sink = SimulationPostTradeSink::create(
            &case.output,
            &engine,
            event_groups.copies[group].clone(),
        )
        .with_context(|| format!("failed to open post-trade CSV logs for {}", case.name))?;
        post_trade_sink.holder_rewards = HolderRewards::new(spec, &case.starting_positions)?;
        let runner = StrategyRunner::new(engine, simulator, post_trade_sink);
        let mut replayed = SimulationStrategyCase::new(case.name.clone(), runner, markouts);
        replayed.pnl_periods = spec.pnl_periods.clone();
        groups[group].1.push(replayed);
    }
    market_data.set_max_book_depth_bps(
        book_depths
            .into_iter()
            .map(|(instrument, (_, depth))| (instrument, depth))
            .collect(),
    );

    let timelines = simulator_timelines(spec);
    let group_timelines: Vec<_> = (0..event_groups.events.len())
        .map(|group| {
            let cases = spec.strategy_cases.iter().zip(&event_groups.of_case);
            timelines_of(
                spec,
                cases.filter(|(_, of)| **of == group).map(|(case, _)| case),
            )
        })
        .collect();
    let replay = replay_for_instruments(spec, &feeds, init_ns, replay_end_ns(spec, &timelines))?;
    #[cfg(feature = "profiling")]
    let replay = {
        let mut replay = replay;
        replay.set_profiling_enabled(profile.enabled());
        replay
    };
    let mut event_loop = VenueEventLoop::new(
        init_ns,
        spec.end_ns,
        EventLoopClockConfig::from_signal_configs(&signal_configs)?,
    )?;
    let mut handler = MultiSimulationReplayHandler::new(
        market_data,
        groups,
        spec.start_ns,
        profile_enabled,
        timelines.only_venue_time() || timelines.only_receive_time_without_lookahead(),
    );
    handler.feed_silence = replay_feed_silence(spec)?;
    handler.settlements = spec.settlements.clone();
    let run_summary = if timelines.only_receive_time_without_lookahead() {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let mut packet_stream =
            replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = event_loop.run_replay(&mut packet_stream, &mut handler)?;
        packet_stream.take_error()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packet_stream.packet_count() as u64;
            profile.updates_loaded = packet_stream.update_count() as u64;
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        handler.finish_venues(spec.end_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    } else if timelines.only_venue_time() {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        // Check all feeds for end coverage before matching scans any untimed prefix.
        let mut packet_stream =
            replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
        let mut cursors = timelines.streaming_venue_cursors(&group_timelines, spec, init_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = run_streaming_replay_with_venue_time(
            &mut event_loop,
            &mut packet_stream,
            &mut cursors,
            &mut handler,
        )?;
        packet_stream.take_error()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packet_stream.packet_count() as u64;
            profile.updates_loaded = packet_stream.update_count() as u64;
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        for (group, cursor) in cursors.into_iter().enumerate() {
            handler.select(group);
            cursor.finish(spec.end_ns, &mut handler)?;
            handler.poll_simulator_until("at end", spec.end_ns)?;
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    } else {
        #[cfg(feature = "profiling")]
        let replay_load_start = profile_start(profile.enabled());
        let packets = replay.load_packets()?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_loaded = packets.len() as u64;
            profile.updates_loaded = packets.iter().map(|packet| packet.len() as u64).sum();
            record_profile_counter(&mut profile.replay_load_total, replay_load_start);
        }
        let mut cursors: Vec<_> = group_timelines
            .iter()
            .zip(&event_groups.events)
            .map(|(timelines, events)| {
                let cursor = timelines.cursor(&packets, spec.end_ns);
                match &*event_groups.events {
                    [_] => cursor,
                    _ => cursor.with_feeds(events.feeds.clone(), &packets),
                }
            })
            .collect();
        #[cfg(feature = "profiling")]
        let event_loop_start = profile_start(profile.enabled());
        let run_summary = run_replay_with_simulator_lookahead(
            &mut event_loop,
            &packets,
            &mut cursors,
            &mut handler,
        )?;
        #[cfg(feature = "profiling")]
        {
            profile.packets_seen = run_summary.packets_seen as u64;
            profile.packets_in_window = run_summary.packets_in_window as u64;
            record_profile_counter(&mut profile.event_loop, event_loop_start);
        }

        #[cfg(feature = "profiling")]
        let final_poll_start = profile_start(profile.enabled());
        for (group, cursor) in cursors.iter_mut().enumerate() {
            handler.select(group);
            cursor.advance_simulator_to_public_time(
                &packets,
                spec.end_ns,
                packets.len(),
                &mut handler,
            )?;
            handler.poll_simulator_until("at end", spec.end_ns)?;
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut profile.final_venue_poll, final_poll_start);
        run_summary
    };
    handler.finish_markouts(spec.end_ns);
    handler.feed_silence.finish(spec.end_ns);
    replay.write_provenance_if_configured()?;

    if run_summary.packets_seen == 0 {
        bail!("historical replay loaded no packets");
    }
    if (handler.groups.iter()).any(|group| group.packets_in_window == 0) {
        bail!("historical replay loaded no packets in the requested simulation window");
    }

    for case in handler.cases() {
        let unseeded = case
            .runner
            .engine
            .feeds_never_seeded_in(&handler.shared.market_data);
        ensure_feeds_seeded(&format!("strategy case {}", case.name), unseeded)?;
    }
    warn_of_missing_trades(handler.cases().map(|case| &case.runner.venue));

    let mut summaries = BTreeMap::new();
    let specs: BTreeMap<_, _> = (spec.strategy_cases.iter())
        .map(|case| (case.name.as_str(), case))
        .collect();
    let feed_silence = &handler.feed_silence;
    for (group, original_ids) in handler.groups.iter_mut().zip(&event_groups.copies) {
        let final_fair_values = group.fair_value_snapshots(&handler.shared);
        for (case, fair_values) in group.cases_with_final_signals(&final_fair_values) {
            let case_spec = specs[case.name.as_str()];
            #[cfg(feature = "profiling")]
            let summary =
                summarize_multi_case(case, case_spec, fair_values, &spec.gas, &mut profile)?;
            #[cfg(not(feature = "profiling"))]
            let summary = summarize_multi_case(case, case_spec, fair_values, &spec.gas)?;
            let mut summary = summary;
            let state = &case.runner.engine.strategy.state;
            summary.funding_quote = spec.include_funding.then_some(state.funding_quote);
            summary.yield_quote = spec.include_yield.then_some(state.yield_quote);
            summary.maker_rewards_quote = spec
                .maker_rewards
                .as_ref()
                .map(|rewards| rewards.quote(&case.runner.venue));
            summary.order_quota =
                case_order_quota(&spec.order_quota, &case_spec.simulators, &case.runner.venue);
            summary.order_quota_quote = total_quota_cost(&summary.order_quota);
            let rewards = &case.runner.post_trade_sink.holder_rewards;
            summary.holder_rewards_quote = rewards.as_ref().map(HolderRewards::total_quote);
            summary.ignore_drawdown_limits = spec.ignore_drawdown_limits;
            summary.silent_feeds = feed_silence.stats(|instrument| case.reads_feed(instrument));
            summary.missing_books = missing_books(&case.runner.engine);
            for stats in summary.instr_stats.values_mut() {
                if let Some(id) = &mut stats.pnl_mark_signal {
                    original_id(original_ids, id);
                }
            }
            summaries.insert(case.name.clone(), summary);
        }
    }

    #[cfg(feature = "profiling")]
    if profile.enabled() {
        record_profile_counter(&mut profile.total, total_start);
        let mut summary_text = profile.summary();
        summary_text.push_str(&replay.profiling_summary());
        summary_text.push_str(&handler.shared.profile.summary());
        summary_text.push_str(&handler.shared.market_data.profiling_summary());
        for case in handler.cases() {
            summary_text.push_str(&case.runner.engine.profiling_summary());
        }
        eprint!("{summary_text}");
    }

    Ok(summaries)
}

/// Warn once per instrument, whatever the number of cases, when its resting
/// orders could not fill for lack of any trade in the replay.
fn warn_of_missing_trades<'a>(
    venues: impl IntoIterator<Item = &'a MultiInstrumentOrderBookExchangeSimulator>,
) {
    let instruments: BTreeSet<_> = venues
        .into_iter()
        .flat_map(MultiInstrumentOrderBookExchangeSimulator::rested_without_trades)
        .collect();
    for instrument in instruments {
        eprintln!(
            "MONTE_SIM_WARNING: {instrument} has no trades in this replay, so none of its \
             resting orders could fill. Either nobody traded, or its recorder ran without an \
             RPC for the chain and recorded only the book (see \"Enabling fill ingestion\" in \
             docs/venues/market-data/pendle-lob.md)"
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn summarize_case(
    case_name: &str,
    runner: &mut StrategyRunner<MultiInstrumentOrderBookExchangeSimulator, SimulationPostTradeSink>,
    state_records: &[SimulationStateRecord],
    states_csv: Option<&std::path::Path>,
    submitted_orders: usize,
    cancel_requests: usize,
    filled_orders: usize,
    gas: &BTreeMap<InstrumentId, Gas>,
    #[cfg(feature = "profiling")] profile: &mut SimulationProfile,
    ending_mark_prices: impl FnOnce(&StrategyEngine) -> Result<BTreeMap<InstrumentId, f64>>,
) -> Result<SimulationSummary> {
    let simulator_submitted_orders = runner.venue.submitted_order_count();
    let simulator_fills = runner.venue.fill_count();
    let output_counts = runner.post_trade_sink.counts();
    #[cfg(feature = "profiling")]
    record_output_counts(profile, output_counts, state_records);
    #[cfg(feature = "profiling")]
    let csv_start = profile_start(profile.enabled());
    runner.post_trade_sink.flush()?;
    if let Some(path) = states_csv {
        write_state_csv_log(state_records, path)?;
    }
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.csv_write, csv_start);
    #[cfg(feature = "profiling")]
    let validation_start = profile_start(profile.enabled());
    validate_case_counts(
        case_name,
        submitted_orders,
        cancel_requests,
        filled_orders,
        simulator_submitted_orders,
        simulator_fills,
        output_counts.action_submits,
        output_counts.action_cancels,
        output_counts.post_trade_fills,
        output_counts.response_fills,
    )?;
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.summary_validation, validation_start);

    #[cfg(feature = "profiling")]
    let summary_start = profile_start(profile.enabled());
    let ending_mark_prices = ending_mark_prices(&runner.engine)?;

    let mut summary = runner
        .post_trade_sink
        .summary(&runner.engine, &ending_mark_prices)?;
    add_gas_to_summary(&mut summary, gas, runner.venue.gas(), &ending_mark_prices)?;
    for (instrument, stats) in &mut summary.instr_stats {
        let fills = runner.venue.book_cross_fills(instrument);
        stats.num_book_cross_fills = fills.map(|fills| fills.count);
        stats.book_cross_volume = fills.map(|fills| fills.quantity);
    }
    #[cfg(feature = "profiling")]
    record_profile_counter(&mut profile.summary_generation, summary_start);
    Ok(summary)
}

fn summarize_single_case(
    handler: &mut SimulationReplayHandler,
    output: &super::spec::OutputSpec,
    gas: &BTreeMap<InstrumentId, Gas>,
    #[cfg(feature = "profiling")] profile: &mut SimulationProfile,
) -> Result<SimulationSummary> {
    let last_pnl_marks = handler.last_pnl_marks.as_ref();
    let last_metrics = handler.last_metrics;
    let mut summary = summarize_case(
        "default",
        &mut handler.runner,
        &handler.state_records,
        output.states_csv.as_deref(),
        handler.submitted_orders,
        handler.cancel_requests,
        handler.filled_orders,
        gas,
        #[cfg(feature = "profiling")]
        profile,
        |engine| final_pnl_marks(engine, last_pnl_marks, last_metrics),
    )?;
    summary.max_drawdown = handler.max_drawdown;
    summary.pnl_periods = (handler.pnl_periods.take()).map(|periods| periods.finish(summary.pnl));
    attach_markouts(&mut summary, handler.markouts.as_ref());
    Ok(summary)
}

fn summarize_multi_case(
    case: &mut SimulationStrategyCase,
    case_spec: &SimulationStrategyCaseSpec,
    final_fair_values: &BTreeMap<SignalId, monte_signals::SignalSnapshot>,
    gas: &BTreeMap<InstrumentId, Gas>,
    #[cfg(feature = "profiling")] profile: &mut SimulationProfile,
) -> Result<SimulationSummary> {
    let last_pnl_marks = case.last_pnl_marks.as_ref();
    let last_metrics = case.last_metrics;
    let mut summary = summarize_case(
        &case.name,
        &mut case.runner,
        &case.state_records,
        case_spec.output.states_csv.as_deref(),
        case.submitted_orders,
        case.cancel_requests,
        case.filled_orders,
        gas,
        #[cfg(feature = "profiling")]
        profile,
        |engine| {
            final_pnl_marks_from_snapshots(engine, final_fair_values, last_pnl_marks, last_metrics)
        },
    )?;
    summary.max_drawdown = case.max_drawdown;
    summary.pnl_periods = (case.pnl_periods.take()).map(|periods| periods.finish(summary.pnl));
    attach_markouts(&mut summary, case.markouts.as_ref());
    Ok(summary)
}

fn attach_markouts(summary: &mut SimulationSummary, markouts: Option<&FillMarkouts>) {
    let Some(markouts) = markouts else {
        return;
    };
    let by_instrument = markouts.per_instrument_summaries();
    for (instrument, stats) in &mut summary.instr_stats {
        if let Some(horizons) = by_instrument.get(instrument) {
            stats.markouts = Some(horizons.clone());
            stats.pnl_mark_signal = markouts.mark_signals().get(instrument).cloned();
        }
    }
}

/// The case's strategy with its default PnL mark signals, if it needs them,
/// so a batch's shared engine computes them too.
fn strategy_for_run(case: &SimulationStrategyCaseSpec) -> Result<StrategyConfig> {
    with_default_pnl_mark_signals(&case.strategy, case.starting_positions.keys())
        .map_err(|error| anyhow!("strategy case {}: {error}", case.name))
}

#[cfg(feature = "profiling")]
fn record_output_counts(
    profile: &mut SimulationProfile,
    counts: SimulationOutputCounts,
    states: &[SimulationStateRecord],
) {
    profile.action_records += counts.actions as u64;
    profile.responses += counts.responses as u64;
    profile.state_records += states.len() as u64;
}

#[allow(clippy::too_many_arguments)]
fn validate_case_counts(
    case_name: &str,
    submitted_orders: usize,
    cancel_requests: usize,
    filled_orders: usize,
    simulator_submitted_orders: usize,
    simulator_fills: usize,
    action_submits: usize,
    action_cancels: usize,
    post_trade_fills: usize,
    response_fills: usize,
) -> Result<()> {
    if submitted_orders != simulator_submitted_orders {
        bail!(
            "strategy case {case_name} submitted {submitted_orders} orders but simulator logged {simulator_submitted_orders}"
        );
    }
    if submitted_orders != action_submits {
        bail!(
            "strategy case {case_name} submitted {submitted_orders} orders but wrote {action_submits} submit actions"
        );
    }
    if cancel_requests != action_cancels {
        bail!(
            "strategy case {case_name} requested {cancel_requests} cancels but wrote {action_cancels} cancel actions"
        );
    }
    if filled_orders != post_trade_fills
        || simulator_fills != post_trade_fills
        || response_fills != post_trade_fills
    {
        bail!(
            "strategy case {case_name} fill count mismatch: strategy={filled_orders} simulator={simulator_fills} post_trade={post_trade_fills} responses={response_fills}"
        );
    }
    Ok(())
}

/// A feed that never seeded holds the strategy for the whole run, so the
/// result would be flat and empty rather than a failure. Either the window is
/// too quiet to reach `LEVEL_UPDATES_TO_SEED`, or an order-keyed feed's
/// archived snapshot stream does not cover it.
/// A feed that seeded and then lost its book, such as in a recording gap that
/// lasts to the end of the window, is not one: the run traded until then.
fn ensure_feeds_seeded(owner: &str, unseeded: Vec<&InstrumentId>) -> Result<()> {
    if unseeded.is_empty() {
        return Ok(());
    }
    bail!(
        "historical replay never seeded {} for {owner}: no snapshot before the window, and too few level updates in it",
        unseeded
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    );
}

fn init_ns(spec: &SimulationSpec) -> Timestamp {
    spec.init_ns
        .unwrap_or_else(|| spec.start_ns.saturating_sub(DEFAULT_INIT_LOOKBACK_NS))
}

fn runtime_options(
    spec: &SimulationSpec,
    case: &SimulationStrategyCaseSpec,
) -> RuntimeBuildOptions {
    let mut options = RuntimeBuildOptions::new(spec.default_tick_size).with_simulated_execution();
    options.starting_positions = case.starting_positions.clone();
    for (instrument, tick_size) in &spec.tick_sizes {
        options = options.with_tick_size(instrument.clone(), *tick_size);
    }
    // Size orders by each instrument's venue rules, as live trading does
    // from the venue's startup reads.
    for (instrument, rules) in &spec.order_rules {
        options = options.with_order_rules(instrument.clone(), *rules);
    }
    // Cancel each simulated instrument the way its live venue does: Kuru,
    // KURU2 and Coinbase only by the venue order ID an ack carries.
    for simulator in &spec.simulators {
        options = options.with_cancel_identifier_for_instrument(
            simulator.instrument.clone(),
            cancel_identifier_for_instrument(&simulator.instrument),
        );
    }
    options
}

/// The simulator for a case whose strategy is `engine`, which must mark every
/// instrument a `gas` entry prices MON by.
fn simulator_from_spec(
    spec: &SimulationSpec,
    case: &SimulationStrategyCaseSpec,
    engine: &StrategyEngine,
) -> Result<MultiInstrumentOrderBookExchangeSimulator> {
    check_gas_marks(&spec.gas, engine.pnl_mark_signals.keys())?;
    let mut simulator =
        MultiInstrumentOrderBookExchangeSimulator::new(simulator_configs(spec, case))?;
    for (instrument, gas) in &spec.gas {
        simulator = simulator.with_gas_limits(instrument.clone(), gas.limits())?;
    }
    if let Some(rewards) = &spec.maker_rewards {
        simulator = rewards.meter(simulator)?;
    }
    if !spec.order_quota.is_empty() {
        simulator = simulator.with_activity();
    }
    for configured in &case.simulators {
        if let Some(trace) = &configured.latency_trace {
            simulator = simulator.with_latency_trace(&configured.instrument, trace.clone())?;
        }
    }
    Ok(simulator)
}

fn simulator_configs<'a>(
    spec: &'a SimulationSpec,
    case: &'a SimulationStrategyCaseSpec,
) -> impl Iterator<Item = (InstrumentId, OrderBookExchangeSimulatorConfig)> + 'a {
    case.simulators.iter().map(|simulator| {
        let fees = case.fees[&simulator.instrument];
        let config = OrderBookExchangeSimulatorConfig {
            fees: fees.flat,
            taker_fee_per_year_bps: fees.taker_per_year,
            pendle_lob_pt_decimals: spec
                .pendle_lob_pt_decimals
                .get(&simulator.instrument)
                .copied(),
            split_maker_taker: simulator.order_entry_mode
                == super::spec::OrderEntryMode::SplitMakerTaker,
            lighter_account_type: simulator.account_type.map(Into::into),
            kraken_futures: spec.kraken_futures.get(&simulator.instrument).copied(),
            ..simulator.timing
        };
        (simulator.instrument.clone(), config)
    })
}

fn replay_for_instruments(
    spec: &SimulationSpec,
    instruments: &[InstrumentId],
    init_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<HistoricalReplayRun> {
    let feed_sources = combined_feed_sources(&spec.strategy_cases, instruments)?;
    Ok(HistoricalReplayRun::new(
        HistoricalMarketDataReader::new(Some(spec.market_data_root.clone()))?
            .with_feed_sources(feed_sources),
        instruments.to_vec(),
        init_ns,
        end_ns,
    )?
    .with_end_coverage_required())
}

/// The timelines the run's simulators match on; see `SimulatorTimeline`.
struct SimulatorTimelines {
    timelines: Vec<SimulatorTimeline>,
    venue_time_instruments: BTreeSet<InstrumentId>,
}

fn simulator_timelines(spec: &SimulationSpec) -> SimulatorTimelines {
    timelines_of(spec, spec.strategy_cases.iter())
}

fn timelines_of<'a>(
    spec: &'a SimulationSpec,
    cases: impl Iterator<Item = &'a SimulationStrategyCaseSpec>,
) -> SimulatorTimelines {
    let mut timelines = BTreeSet::new();
    let mut venue_time_instruments = BTreeSet::new();
    for (instrument, config) in cases.flat_map(|case| simulator_configs(spec, case)) {
        if config.timeline() == SimulatorTimeline::Venue {
            venue_time_instruments.insert(instrument);
        }
        timelines.insert(config.timeline());
    }
    SimulatorTimelines {
        timelines: timelines.into_iter().collect(),
        venue_time_instruments,
    }
}

impl SimulatorTimelines {
    /// Whether every simulator takes each packet as the strategy does, so
    /// replay can stream packets rather than hold them all for a cursor.
    fn only_receive_time_without_lookahead(&self) -> bool {
        self.timelines
            .iter()
            .all(|timeline| *timeline == SimulatorTimeline::Receive { lookahead_ns: 0 })
    }

    /// Whether matching and strategy replay can stream independently on
    /// venue time and receive time respectively.
    fn only_venue_time(&self) -> bool {
        !self.venue_time_instruments.is_empty()
            && self
                .timelines
                .iter()
                .all(|timeline| *timeline == SimulatorTimeline::Venue)
    }

    fn max_receive_lookahead_ns(&self) -> Timestamp {
        self.timelines
            .iter()
            .map(|timeline| match timeline {
                SimulatorTimeline::Receive { lookahead_ns } => *lookahead_ns,
                SimulatorTimeline::Venue => 0,
            })
            .max()
            .unwrap_or(0)
    }

    /// A cursor over replay's `packets` for a run ending at `end_ns`.
    fn cursor(&self, packets: &[MarketDataPacket], end_ns: Timestamp) -> SimulatorLookaheadCursor {
        let venue_time = if self.venue_time_instruments.is_empty() {
            Vec::new()
        } else {
            // Another timeline's lookahead can load packets received later. They
            // need not all come last: a feed replays in file order, in which
            // its receive times can step back.
            let received: Vec<_> = packets
                .iter()
                .filter(|packet| {
                    packet.timestamp() < end_ns
                        && self.venue_time_instruments.contains(packet.instrument())
                })
                .cloned()
                .collect();
            venue_time_packets(&received, |_| true)
        };
        SimulatorLookaheadCursor::new(self.timelines.clone(), venue_time).ending_at(end_ns, packets)
    }

    fn venue_feeds(&self, instruments: &[InstrumentId]) -> Vec<InstrumentId> {
        // Replay breaks timestamp ties in configured feed order.
        instruments
            .iter()
            .filter(|instrument| self.venue_time_instruments.contains(*instrument))
            .cloned()
            .collect()
    }

    /// A cursor over the venue-time packets of each of `groups`, which
    /// together have these timelines.
    fn streaming_venue_cursors(
        &self,
        groups: &[SimulatorTimelines],
        spec: &SimulationSpec,
        init_ns: Timestamp,
    ) -> Result<Vec<VenueTimeCursor>> {
        let replays = (self.venue_feeds(&spec.instruments).into_iter())
            .map(|instrument| {
                let feed = std::slice::from_ref(&instrument);
                let replay = replay_for_instruments(spec, feed, init_ns, spec.end_ns)?;
                Ok((instrument, replay))
            })
            .collect::<Result<_>>()?;
        let groups: Vec<_> = groups
            .iter()
            .map(|group| &group.venue_time_instruments)
            .collect();
        VenueTimeCursor::for_groups(replays, &groups)
    }
}

/// Include warmup and every packet the simulator can read ahead.
pub(super) fn replay_window(spec: &SimulationSpec) -> (Timestamp, Timestamp) {
    (
        init_ns(spec),
        replay_end_ns(spec, &simulator_timelines(spec)),
    )
}

fn replay_end_ns(spec: &SimulationSpec, timelines: &SimulatorTimelines) -> Timestamp {
    spec.end_ns
        .saturating_add(timelines.max_receive_lookahead_ns())
}

/// Each book's depth in a batch, with the first case to read it.
type BatchBookDepths = BTreeMap<InstrumentId, (String, Option<f64>)>;

/// Add the depth `case` keeps of each book it reads. Cases share one book per
/// instrument, so one that keeps a different depth is refused: it would
/// price against a book it did not ask for.
fn add_book_depths(
    depths: &mut BatchBookDepths,
    case: &str,
    engine: &StrategyEngine,
) -> Result<()> {
    let describe =
        |depth: Option<f64>| depth.map_or("every level".to_owned(), |bps| format!("{bps} bps"));
    for (instrument, feed) in engine.market_data.feeds.iter() {
        let depth = feed.max_book_depth_bps();
        match depths.entry(instrument.clone()) {
            Entry::Vacant(entry) => {
                entry.insert((case.to_owned(), depth));
            }
            Entry::Occupied(entry) => {
                let (first_case, first_depth) = entry.get();
                if *first_depth != depth {
                    bail!(
                        "strategy case {case} keeps {} of the {instrument} book, but strategy \
                         case {first_case} keeps {}: a batch shares one book per instrument, so \
                         give every case the same feed_settings.{instrument}.max_book_depth_bps, \
                         or run them in separate batches",
                        describe(depth),
                        describe(*first_depth),
                    );
                }
            }
        }
    }
    Ok(())
}

/// Refuse cases that would judge a feed's freshness by different updates. On
/// some venues only a book update shows the feed is current, except to a
/// strategy that reads only its scalars, and a batch keeps one silence timer
/// per feed.
fn check_freshness_rules(
    scalar_only: &mut BTreeMap<InstrumentId, (String, bool)>,
    case: &str,
    engine: &StrategyEngine,
) -> Result<()> {
    for (instrument, feed) in engine.market_data.feeds.iter() {
        if !independent_depth(instrument) {
            continue;
        }
        let only_scalars = feed.seed_on_scalar();
        let (first_case, first) = scalar_only
            .entry(instrument.clone())
            .or_insert_with(|| (case.to_owned(), only_scalars));
        if *first != only_scalars {
            let (scalars, other) = match only_scalars {
                true => (case, first_case.as_str()),
                false => (first_case.as_str(), case),
            };
            bail!(
                "strategy case {scalars} reads only scalars from {instrument}, but strategy case \
                 {other} does not: a batch keeps one silence timer per feed, and only {other} \
                 needs book updates to reset it, so run them in separate batches"
            );
        }
    }
    Ok(())
}

fn case_instruments(
    case: &SimulationStrategyCaseSpec,
    spec_instruments: &[InstrumentId],
) -> BTreeSet<InstrumentId> {
    let mut case_instruments: BTreeSet<InstrumentId> = case
        .strategy
        .feeds
        .iter()
        .filter_map(|feed| {
            feed.params
                .get("instrument")
                .and_then(serde_json::Value::as_str)
                .map(InstrumentId::from)
        })
        .collect();
    if case_instruments.is_empty() {
        case_instruments.extend(spec_instruments.iter().cloned());
    } else {
        case_instruments.extend(
            case.strategy
                .actors
                .iter()
                .map(|actor| actor.instrument().clone()),
        );
        case_instruments.extend(case.strategy.signals.iter().filter_map(|signal| {
            signal
                .params
                .get("instrument")
                .and_then(serde_json::Value::as_str)
                .map(InstrumentId::from)
        }));
        case_instruments.extend(case.strategy.feed_settings.keys().cloned());
    }
    case_instruments
}

fn combined_signal_configs_from_strategies(
    cases: &[SimulationStrategyCaseSpec],
    strategies: &[StrategyConfig],
) -> Result<Vec<SignalConfig>> {
    let mut keyed = BTreeMap::new();
    let mut unkeyed = Vec::new();
    for (case, strategy) in cases.iter().zip(strategies) {
        for signal in &strategy.signals {
            let Some(id) = &signal.id else {
                unkeyed.push(signal.clone());
                continue;
            };
            match keyed.entry(id.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(signal.clone());
                }
                Entry::Occupied(entry) if entry.get() == signal => {}
                Entry::Occupied(_) => {
                    bail!(
                        "strategy case {} defines signal {id} differently from another case",
                        case.name
                    );
                }
            }
        }
    }
    let mut signals = keyed.into_values().collect::<Vec<_>>();
    signals.extend(unkeyed);
    Ok(signals)
}

/// Each instrument's feed policy overrides across multi-case simulations.
/// All cases subscribing to the same instrument must resolve to the same
/// effective `seeding_mode`, `trades_lead_the_book`, and `caps_book_depth`
/// because they share one `MarketDataEngine`.
fn combined_feed_policy_overrides(
    cases: &[SimulationStrategyCaseSpec],
    spec_instruments: &[InstrumentId],
) -> Result<BTreeMap<InstrumentId, FeedPolicyOverride>> {
    let mut seen: BTreeMap<InstrumentId, (&str, ResolvedFeedPolicy, FeedPolicyOverride)> =
        BTreeMap::new();
    for case in cases {
        let overrides = feed_policy_overrides_from_settings(&case.strategy.feed_settings);
        for instrument in case_instruments(case, spec_instruments) {
            let policy = overrides.get(&instrument).copied().unwrap_or_default();
            let resolved = policy.resolve_for(&instrument);
            match seen.entry(instrument.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert((case.name.as_str(), resolved, policy));
                }
                Entry::Occupied(entry) => {
                    let (first_name, first_resolved, _) = entry.get();
                    if *first_resolved != resolved {
                        bail!(
                            "strategy case {} configures feed_settings policy for {instrument} \
                             differently from strategy case {first_name}",
                            case.name
                        );
                    }
                }
            }
        }
    }
    Ok(seen
        .into_iter()
        .filter_map(|(instrument, (_, _, policy))| {
            (!policy.is_empty()).then_some((instrument, policy))
        })
        .collect())
}

fn historical_feed_source_from_settings(settings: &FeedSettings) -> Option<HistoricalFeedSource> {
    match settings.archive_source {
        Some(ArchiveSource::Native) => Some(HistoricalFeedSource {
            source: HistoricalArchiveSource::Native,
            channel: settings.archive_channel.clone(),
        }),
        Some(ArchiveSource::External) => Some(HistoricalFeedSource::external(
            settings.archive_channel.clone(),
        )),
        None => settings
            .archive_channel
            .clone()
            .map(|channel| HistoricalFeedSource::external(Some(channel))),
    }
}

pub(super) fn combined_feed_sources(
    cases: &[SimulationStrategyCaseSpec],
    instruments: &[InstrumentId],
) -> Result<BTreeMap<InstrumentId, HistoricalFeedSource>> {
    let mut configured: BTreeMap<InstrumentId, Option<HistoricalFeedSource>> = BTreeMap::new();
    for case in cases {
        let mut case_instruments: BTreeSet<InstrumentId> = case
            .strategy
            .feeds
            .iter()
            .filter_map(|feed| feed.params.get("instrument").and_then(|v| v.as_str()))
            .map(InstrumentId::from)
            .collect();
        if case_instruments.is_empty() {
            case_instruments.extend(instruments.iter().cloned());
        }
        case_instruments.extend(
            case.strategy
                .actors
                .iter()
                .map(|actor| actor.instrument().clone()),
        );
        case_instruments.extend(case.strategy.signals.iter().filter_map(|signal| {
            signal
                .params
                .get("instrument")
                .and_then(serde_json::Value::as_str)
                .map(InstrumentId::from)
        }));
        case_instruments.extend(case.strategy.feed_settings.keys().cloned());
        for instrument in case_instruments {
            let source = case
                .strategy
                .feed_settings
                .get(&instrument)
                .and_then(historical_feed_source_from_settings);
            match configured.entry(instrument.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(source);
                }
                Entry::Occupied(entry) if *entry.get() == source => {}
                Entry::Occupied(_) => {
                    bail!(
                        "strategy case {} configures archive source for {instrument} differently from another case",
                        case.name
                    );
                }
            }
        }
    }
    Ok(configured
        .into_iter()
        .filter_map(|(instrument, source)| source.map(|source| (instrument, source)))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy_simulation::spec::OutputSpec;
    use monte_config::{FeedSeedingMode, StrategyConfig};
    use monte_core::Side;
    use monte_engine::BookSnapshot;
    use monte_feed::{BookUpdate, FeedBookLevel, TradeUpdate};
    use serde_json::json;

    fn make_case(
        name: &str,
        feeds: &[&str],
        feed_settings: serde_json::Value,
    ) -> SimulationStrategyCaseSpec {
        let mut signals = vec![json!({
            "id": "Midpoint:kuru",
            "type": "Midpoint",
            "instrument": "KURU2.MONUSDC"
        })];
        for instr in feeds {
            if *instr != "KURU2.MONUSDC" {
                signals.push(json!({
                    "id": format!("Midpoint:{}", instr.replace('.', "_")),
                    "type": "Midpoint",
                    "instrument": instr
                }));
            }
        }
        let strategy = StrategyConfig::from_json(
            &json!({
                "actors": [{
                    "id": "Quoter:q1",
                    "type": "Quoter",
                    "instrument": "KURU2.MONUSDC",
                    "valuation": "Midpoint:kuru",
                    "baseline_edge_bps": 10.0,
                    "quantity": 1.0,
                    "iterations_max": 5,
                    "iterations_widen": 3,
                    "prop_skew_entry": 0.5,
                    "prop_skew_exit": 0.25,
                    "prop_skew_entry_widen": 0.0,
                    "prop_maintain": 0.3
                }],
                "signals": signals,
                "feeds": feeds.iter().map(|i| json!({"instrument": i})).collect::<Vec<_>>(),
                "feed_settings": feed_settings,
                "pnl_mark_signal": "Midpoint:kuru",
                "pnl_monitor_params": {
                    "drawdown_reduce": 100.0,
                    "drawdown_shutdown": 200.0
                }
            })
            .to_string(),
        )
        .unwrap();
        SimulationStrategyCaseSpec {
            name: name.to_owned(),
            strategy,
            output: OutputSpec::default(),
            starting_positions: BTreeMap::new(),
            simulators: Vec::new(),
            fees: BTreeMap::new(),
        }
    }

    /// The simulator fills in the default mark before the engine sees the
    /// config, so it has to refuse a missing book itself.
    #[test]
    fn a_default_pnl_mark_without_its_book_is_refused() {
        let mut case = make_case("no_book", &["COINBASE.MONUSD"], json!({}));
        assert_eq!(strategy_for_run(&case).unwrap(), case.strategy);
        case.strategy.pnl_mark_signal = None;
        let error = strategy_for_run(&case).unwrap_err().to_string();
        assert!(error.contains("no_book"), "{error}");
        assert!(error.contains("KURU2.MONUSDC"), "{error}");

        let mut case = make_case("booked", &["KURU2.MONUSDC"], json!({}));
        case.strategy.pnl_mark_signal = None;
        let strategy = strategy_for_run(&case).unwrap();
        assert_eq!(strategy.signals.len(), case.strategy.signals.len() + 1);
    }

    #[test]
    fn venue_stream_keeps_only_requested_feeds_in_replay_order() {
        let bybit = InstrumentId::from("BYBIT.BTCUSDTP");
        let binance = InstrumentId::from("BINANCE.BTCUSDTP");
        let reference = InstrumentId::from("COINBASE.BTCUSD");
        let timelines = SimulatorTimelines {
            timelines: vec![SimulatorTimeline::Venue],
            venue_time_instruments: BTreeSet::from([
                binance.clone(),
                bybit.clone(),
                InstrumentId::from("OKX.BTCUSDTP"),
            ]),
        };
        assert!(
            timelines
                .venue_feeds(std::slice::from_ref(&reference))
                .is_empty()
        );
        assert_eq!(
            timelines.venue_feeds(&[bybit.clone(), reference, binance.clone()]),
            [bybit, binance]
        );
    }

    #[test]
    fn single_case_strategy_engine_applies_feed_settings_policies() {
        let case = make_case(
            "single",
            &["KURU2.MONUSDC", "BINANCE.BTCUSDT"],
            json!({
                "BINANCE.BTCUSDT": {
                    "seeding_mode": "immediate",
                    "trades_lead_the_book": false,
                    "caps_book_depth": false
                }
            }),
        );
        let options = RuntimeBuildOptions::new(0.01);
        let mut engine =
            StrategyEngine::from_config(&case.strategy, &options, &SignalRegistry::with_builtins())
                .unwrap();

        let btc = InstrumentId::from("BINANCE.BTCUSDT");
        engine.market_data.on_book_update(
            btc.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 5.0),
        );
        assert!(engine.market_data.feed_is_valid(&btc));

        let bids: Vec<FeedBookLevel> = (0..30)
            .map(|i| FeedBookLevel::aggregate(99.9 - i as f64 * 0.5, 10.0))
            .collect();
        let asks: Vec<FeedBookLevel> = (0..30)
            .map(|i| FeedBookLevel::aggregate(100.1 + i as f64 * 0.5, 10.0))
            .collect();
        engine
            .market_data
            .on_book_snapshot(BookSnapshot::new(200, "BINANCE.BTCUSDT", bids, asks));
        assert_eq!(engine.market_data.feeds[&btc].buy_book().levels().len(), 30);

        engine
            .market_data
            .on_trade_update(btc.clone(), TradeUpdate::new(300, Side::Buy, 100.1, 4.0));
        assert_eq!(
            engine.market_data.feeds[&btc].best_ask().unwrap().quantity,
            10.0
        );
    }

    #[test]
    fn a_batch_refuses_cases_that_judge_freshness_by_different_updates() {
        let check = |instrument: &str| -> Result<(), String> {
            let reads_book = make_case("book", &["KURU2.MONUSDC", instrument], json!({}));
            let mut reads_scalar = make_case("scalar", &["KURU2.MONUSDC"], json!({}));
            let scalar = json!({
                "id": "ExternalScalar:fair", "type": "ExternalScalar",
                "instrument": instrument, "key": "fair",
            });
            let strategy = &mut reads_scalar.strategy;
            strategy
                .signals
                .push(serde_json::from_value(scalar).unwrap());
            let feed = json!({"instrument": instrument});
            strategy.feeds.push(serde_json::from_value(feed).unwrap());
            let mut rules = BTreeMap::new();
            for case in [&reads_scalar, &reads_scalar, &reads_book] {
                let options = RuntimeBuildOptions::new(0.01);
                let registry = SignalRegistry::with_builtins();
                let engine =
                    StrategyEngine::from_config(&case.strategy, &options, &registry).unwrap();
                check_freshness_rules(&mut rules, &case.name, &engine)
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        };
        let error = check("ASTER.MONUSDTP").unwrap_err();
        assert!(
            error.starts_with(
                "strategy case scalar reads only scalars from ASTER.MONUSDTP, but strategy case \
                 book does not"
            ),
            "{error}"
        );
        // Any update shows this venue's feed is current.
        assert_eq!(check("COINBASE.MONUSD"), Ok(()));
    }

    #[test]
    fn a_batch_refuses_cases_that_keep_different_depths_of_a_book() {
        let reads_btc =
            |name, settings| make_case(name, &["KURU2.MONUSDC", "COINBASE.BTCUSD"], settings);
        let capped_at = |name, bps: f64| {
            reads_btc(
                name,
                json!({"COINBASE.BTCUSD": {"max_book_depth_bps": bps}}),
            )
        };
        let check = |cases: &[SimulationStrategyCaseSpec]| -> Result<(), String> {
            let options = RuntimeBuildOptions::new(0.01);
            let registry = SignalRegistry::with_builtins();
            let mut depths = BTreeMap::new();
            for case in cases {
                let engine =
                    StrategyEngine::from_config(&case.strategy, &options, &registry).unwrap();
                add_book_depths(&mut depths, &case.name, &engine)
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        };

        // A case that sets no depth keeps the default 200 bps.
        let unset = reads_btc("unset", json!({}));
        assert_eq!(check(&[unset.clone(), capped_at("200", 200.0)]), Ok(()));
        assert_eq!(
            check(&[unset.clone(), capped_at("5", 5.0)]).unwrap_err(),
            "strategy case 5 keeps 5 bps of the COINBASE.BTCUSD book, but strategy case unset \
             keeps 200 bps: a batch shares one book per instrument, so give every case the same \
             feed_settings.COINBASE.BTCUSD.max_book_depth_bps, or run them in separate batches"
        );
        let error = check(&[capped_at("all", 0.0), unset.clone()]).unwrap_err();
        assert!(error.contains("case all keeps every level"), "{error}");

        // A case that does not read the book has no say in its depth, and a
        // venue whose feeds are never trimmed ignores the setting.
        let kuru_only = make_case("kuru_only", &["KURU2.MONUSDC"], json!({}));
        assert_eq!(check(&[capped_at("5", 5.0), kuru_only]), Ok(()));
        let kuru_set = reads_btc(
            "kuru_set",
            json!({"KURU2.MONUSDC": {"max_book_depth_bps": 5}}),
        );
        assert_eq!(check(&[unset, kuru_set]), Ok(()));
    }

    #[test]
    fn cases_reading_one_feed_must_agree_on_its_silence_limit() {
        let feed = InstrumentId::from("BINANCE.BTCUSDT");
        let instruments = [feed.clone(), InstrumentId::from("OKX.BTCUSDT")];
        let limit = |seconds: f64| serde_json::json!({"BINANCE.BTCUSDT": {"max_feed_silence_seconds": seconds}});
        let two = make_case("two", &["BINANCE.BTCUSDT"], limit(2.0));
        let thirty = make_case("thirty", &["BINANCE.BTCUSDT"], limit(30.0));
        let unset = make_case("unset", &["BINANCE.BTCUSDT"], serde_json::json!({}));
        let other_feed = make_case("other", &["OKX.BTCUSDT"], serde_json::json!({}));

        let combined =
            combined_silence_limits_ns(&[two.clone(), other_feed], &instruments).unwrap();
        assert_eq!(combined[&feed], 2_000_000_000);
        // Setting the default is the same as leaving it out.
        combined_silence_limits_ns(&[thirty, unset.clone()], &instruments).unwrap();
        let error = combined_silence_limits_ns(&[two, unset], &instruments).unwrap_err();
        assert!(
            error.to_string().contains(
                "strategy case unset has a different \
                 feed_settings.BINANCE.BTCUSDT.max_feed_silence_seconds than strategy case two"
            ),
            "{error}"
        );
    }

    #[test]
    fn combined_feed_policy_overrides_merges_consistent_cases_and_rejects_conflicts() {
        let instruments = vec![
            InstrumentId::from("KURU2.MONUSDC"),
            InstrumentId::from("BINANCE.BTCUSDT"),
        ];

        // Consistent overrides across cases succeed.
        let c1 = make_case(
            "case_a",
            &["KURU2.MONUSDC", "BINANCE.BTCUSDT"],
            json!({
                "BINANCE.BTCUSDT": {
                    "seeding_mode": "immediate",
                    "trades_lead_the_book": false,
                    "caps_book_depth": false
                }
            }),
        );
        let c2 = make_case(
            "case_b",
            &["KURU2.MONUSDC", "BINANCE.BTCUSDT"],
            json!({
                "BINANCE.BTCUSDT": {
                    "seeding_mode": "immediate",
                    "trades_lead_the_book": false,
                    "caps_book_depth": false
                }
            }),
        );
        let combined = combined_feed_policy_overrides(&[c1.clone(), c2], &instruments).unwrap();
        assert_eq!(
            combined[&InstrumentId::from("BINANCE.BTCUSDT")],
            FeedPolicyOverride {
                seeding_mode: Some(FeedSeedingMode::Immediate),
                trades_lead_the_book: Some(false),
                caps_book_depth: Some(false),
            }
        );

        // Explicit venue default matches omitted policy cleanly.
        let default_explicit = make_case(
            "explicit_default",
            &["KURU2.MONUSDC", "BINANCE.BTCUSDT"],
            json!({
                "BINANCE.BTCUSDT": {
                    "seeding_mode": "wait_for_snapshot",
                    "trades_lead_the_book": false,
                    "caps_book_depth": true
                }
            }),
        );
        let default_omitted =
            make_case("omitted", &["KURU2.MONUSDC", "BINANCE.BTCUSDT"], json!({}));
        assert!(
            combined_feed_policy_overrides(
                &[default_explicit, default_omitted.clone()],
                &instruments
            )
            .is_ok()
        );

        // A case that does not subscribe to BINANCE.BTCUSDT does not conflict with one that overrides it.
        let disjoint = make_case("kuru_only", &["KURU2.MONUSDC"], json!({}));
        let merged_disjoint =
            combined_feed_policy_overrides(&[disjoint, c1.clone()], &instruments).unwrap();
        assert_eq!(
            merged_disjoint[&InstrumentId::from("BINANCE.BTCUSDT")].seeding_mode,
            Some(FeedSeedingMode::Immediate)
        );

        // Conflicting policies on a shared instrument are rejected clearly.
        let err = combined_feed_policy_overrides(&[c1.clone(), default_omitted], &instruments)
            .unwrap_err()
            .to_string();
        assert!(err.contains("BINANCE.BTCUSDT"), "{err}");
        assert!(err.contains("case_a"), "{err}");
        assert!(err.contains("omitted"), "{err}");

        // A case referencing BINANCE.BTCUSDT only through strategy.signals also conflicts.
        let mut signal_only = make_case("signal_only", &["KURU2.MONUSDC"], json!({}));
        signal_only
            .strategy
            .signals
            .push(monte_config::SignalConfig {
                id: Some("Midpoint:btc_mid".into()),
                signal_type: Some("Midpoint".to_owned()),
                params: serde_json::from_value(json!({"instrument": "BINANCE.BTCUSDT"})).unwrap(),
            });
        let err = combined_feed_policy_overrides(&[c1, signal_only], &instruments)
            .unwrap_err()
            .to_string();
        assert!(err.contains("BINANCE.BTCUSDT"), "{err}");
        assert!(err.contains("case_a"), "{err}");
        assert!(err.contains("signal_only"), "{err}");
    }

    #[test]
    fn external_feeds_are_those_replayed_from_an_external_archive() {
        let case = make_case(
            "case",
            &[
                "KURU2.MONUSDC",
                "CRYSTAL.MONUSDC",
                "COINBASE.MONUSD",
                "EXT_MODEL.MONUSDC",
            ],
            json!({
                "KURU2.MONUSDC": {"archive_source": "external"},
                "COINBASE.MONUSD": {"archive_channel": "bbo"},
            }),
        );
        let external = ["KURU2.MONUSDC", "COINBASE.MONUSD", "EXT_MODEL.MONUSDC"];
        assert_eq!(
            external_feeds(&[case], &[]).unwrap(),
            external.map(InstrumentId::from).into()
        );
    }

    #[test]
    fn implicit_feeds_cannot_inherit_another_cases_archive() {
        let instruments = [InstrumentId::from("BINANCE.BTCUSDT")];
        for omitted in [true, false] {
            let external = make_case(
                "external",
                &["BINANCE.BTCUSDT"],
                json!({
                    "BINANCE.BTCUSDT": {"archive_source": "external"}
                }),
            );
            let mut native = make_case("native", &["KURU2.MONUSDC", "BINANCE.BTCUSDT"], json!({}));
            if omitted {
                native.strategy.feeds.clear();
                native.strategy.signals.truncate(1);
            } else {
                native.strategy.feeds.truncate(1);
            }
            let err = combined_feed_sources(&[external, native], &instruments).unwrap_err();
            assert!(err.to_string().contains("BINANCE.BTCUSDT"));
        }
    }

    #[test]
    fn per_case_simulators_in_one_batch_match_separate_runs() {
        use std::path::Path;
        use std::time::{SystemTime, UNIX_EPOCH};

        let registry = SignalRegistry::with_builtins();

        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let sim_fixtures = repo_root.join("tests/fixtures/simulations");
        let id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let scratch = std::env::temp_dir().join(format!("monte-per-case-batch-{id}"));
        std::fs::create_dir_all(&scratch).unwrap();

        let recorded_venue = |latency_ms: u64| {
            json!({"instrument": "BYBIT.BTCUSDTP", "latency_model": {
                "type": "recorded_venue",
                "alo_submit": [[1_792_981_830_000_000_000_u64, latency_ms * 1_000_000]],
                "fallback_non_alo_submit_ms": latency_ms,
                "fallback_cancel_ms": latency_ms,
                "fallback_response_ms": 5,
            }})
        };
        let cases_to_verify: Vec<(&str, &str, Vec<(&str, serde_json::Value)>)> = vec![
            // Level venue + mixed receive time and venue time in one batch.
            (
                "bybit_level_and_mixed_clocks",
                "bybit_btcusdtp_2026-10-26_023020_023120",
                vec![
                    (
                        "recv_power",
                        json!({"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50}}),
                    ),
                    (
                        "recv_risk_averse",
                        json!({"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50}, "level_queue_model": {"type": "risk_averse"}}),
                    ),
                    (
                        "venue_power",
                        json!({"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_venue", "alo_submit_ms": 45, "non_alo_submit_ms": 45, "cancel_ms": 45, "response_ms": 5}}),
                    ),
                ],
            ),
            // Order-by-order venue (KURU2).
            (
                "kuru2_order_by_order",
                "kuru2_monusdc_20261204",
                vec![
                    (
                        "fast",
                        json!({"instrument": "KURU2.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50}}),
                    ),
                    (
                        "slow",
                        json!({"instrument": "KURU2.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 400, "non_alo_submit_ms": 400, "cancel_ms": 400}}),
                    ),
                ],
            ),
            // A peer's private packets must not wake a zero-latency case, nor
            // one with another lookahead.
            (
                "kuru2_zero_latency_and_lookaheads",
                "kuru2_monusdc_20261204",
                vec![
                    (
                        "instant",
                        json!({"instrument": "KURU2.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0, "fill_delta_vs_md_ms": 0}}),
                    ),
                    (
                        "ahead_50",
                        json!({"instrument": "KURU2.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50, "fill_delta_vs_md_ms": -50}}),
                    ),
                    (
                        "ahead_200",
                        json!({"instrument": "KURU2.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 200, "non_alo_submit_ms": 200, "cancel_ms": 200, "fill_delta_vs_md_ms": -200}}),
                    ),
                ],
            ),
            // Each case replays its own recorded latency, not the batch's.
            (
                "bybit_recorded_latency",
                "bybit_btcusdtp_2026-10-26_023020_023120",
                vec![
                    ("recorded_fast", recorded_venue(5)),
                    ("recorded_slow", recorded_venue(400)),
                    (
                        "instant",
                        json!({"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}),
                    ),
                ],
            ),
            // Kraken Futures.
            (
                "kraken_futures",
                "kraken_futures_btcusdp_2026-12-20",
                vec![
                    (
                        "fast",
                        json!({"instrument": "KRAKEN.BTCUSDP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 20, "non_alo_submit_ms": 20, "cancel_ms": 20}}),
                    ),
                    (
                        "cautious",
                        json!({"instrument": "KRAKEN.BTCUSDP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 150, "non_alo_submit_ms": 150, "cancel_ms": 150}, "level_queue_model": {"type": "risk_averse"}}),
                    ),
                ],
            ),
        ];

        for (label, fixture_name, scenarios) in cases_to_verify {
            let fixture_dir = sim_fixtures.join(fixture_name);
            let mut base_spec: serde_json::Value = serde_json::from_str(
                &std::fs::read_to_string(fixture_dir.join("simulation.json")).unwrap(),
            )
            .unwrap();
            let strategy_path = fixture_dir.join(base_spec["strategy_path"].as_str().unwrap());
            let market_data_root = repo_root.join(base_spec["market_data_root"].as_str().unwrap());
            base_spec["market_data_root"] = json!(market_data_root.to_str().unwrap());

            let run_dir = scratch.join(label);
            std::fs::create_dir_all(&run_dir).unwrap();

            // Build one mixed batch.
            let mut batch_spec = base_spec.clone();
            batch_spec.as_object_mut().unwrap().remove("strategy_path");
            batch_spec.as_object_mut().unwrap().remove("output");
            batch_spec.as_object_mut().unwrap().remove("simulator");
            batch_spec["simulators"] = json!([scenarios[0].1.clone()]);
            let mut strategy_cases = Vec::new();
            for (name, sim) in &scenarios {
                let out_dir = run_dir.join("batch").join(name);
                std::fs::create_dir_all(&out_dir).unwrap();
                strategy_cases.push(json!({
                    "name": name,
                    "strategy_path": strategy_path.to_str().unwrap(),
                    "simulators": [sim],
                    "output": {
                        "fills_csv": out_dir.join("fills.csv").to_str().unwrap(),
                        "responses_csv": out_dir.join("responses.csv").to_str().unwrap(),
                        "summary_json": out_dir.join("summary.json").to_str().unwrap(),
                    }
                }));
            }
            batch_spec["strategy_cases"] = json!(strategy_cases);
            let batch_path = run_dir.join("batch_simulation.json");
            std::fs::write(
                &batch_path,
                serde_json::to_string_pretty(&batch_spec).unwrap(),
            )
            .unwrap();
            let batch_summary = run_simulation(
                SimulationSpec::from_path(&batch_path).unwrap(),
                false,
                &registry,
            )
            .unwrap();

            // Run each scenario separately and compare every output byte-for-byte.
            for (name, sim) in &scenarios {
                let out_dir = run_dir.join("separate").join(name);
                std::fs::create_dir_all(&out_dir).unwrap();
                let mut single_spec = base_spec.clone();
                single_spec["strategy_path"] = json!(strategy_path.to_str().unwrap());
                single_spec.as_object_mut().unwrap().remove("simulators");
                single_spec["simulator"] = sim.clone();
                single_spec["output"] = json!({
                    "fills_csv": out_dir.join("fills.csv").to_str().unwrap(),
                    "responses_csv": out_dir.join("responses.csv").to_str().unwrap(),
                    "summary_json": out_dir.join("summary.json").to_str().unwrap(),
                });
                let single_path = run_dir.join(format!("single_{name}.json"));
                std::fs::write(
                    &single_path,
                    serde_json::to_string_pretty(&single_spec).unwrap(),
                )
                .unwrap();
                let single_summary = run_simulation(
                    SimulationSpec::from_path(&single_path).unwrap(),
                    false,
                    &registry,
                )
                .unwrap();

                let batch_dir = run_dir.join("batch").join(name);
                for file in ["fills.csv", "responses.csv", "summary.json"] {
                    let expected = std::fs::read_to_string(out_dir.join(file)).unwrap();
                    let actual = std::fs::read_to_string(batch_dir.join(file)).unwrap();
                    assert_eq!(actual, expected, "{label}/{name}/{file} differed");
                }
                let batch_json: serde_json::Value = serde_json::to_value(&batch_summary).unwrap();
                let single_json: serde_json::Value = serde_json::to_value(&single_summary).unwrap();
                assert_eq!(
                    batch_json["strategies"][*name], single_json,
                    "{label}/{name} summary differed"
                );
            }
        }

        std::fs::remove_dir_all(scratch).unwrap();
    }

    /// Alone, a case does not run at a peer's deadline, so its signals keep the
    /// values of its last packet until the next one.
    #[test]
    fn a_peers_deadline_does_not_move_another_cases_valuation() {
        use std::path::Path;

        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let fixture =
            repo.join("tests/fixtures/simulations/bybit_btcusdtp_2026-10-26_023020_023120");
        let read = |name: &str| -> serde_json::Value {
            serde_json::from_str(&std::fs::read_to_string(fixture.join(name)).unwrap()).unwrap()
        };
        let dir = std::env::temp_dir().join(format!("monte-peer-deadline-{}", std::process::id()));

        let mut lagged = read("strategy.json");
        let mid = lagged["actors"][0]["valuation"].clone();
        lagged["signals"].as_array_mut().unwrap().push(
            json!({"id": "TimeLag:mid", "type": "TimeLag", "input": mid, "lag_seconds": 0.05}),
        );
        lagged["actors"][0]["valuation"] = json!("TimeLag:mid");
        lagged["pnl_mark_signal"] = json!("TimeLag:mid");
        // An order reply reaches the lagged case between this deadline and the
        // next packet, while the mid it reads is changing.
        let mut peer = lagged.clone();
        peer["trading_hours"] = json!({"time_zone": "UTC", "start": "02:00", "end": "02:30:21"});

        let results = |cases: &[(&str, &serde_json::Value)], end_ns: Option<u64>| {
            std::fs::create_dir_all(&dir).unwrap();
            let mut spec = read("simulation.json");
            if let Some(end_ns) = end_ns {
                spec["end_ns"] = json!(end_ns);
            }
            spec["include_markouts"] = json!(true);
            let fields = spec.as_object_mut().unwrap();
            fields.remove("strategy_path");
            fields.remove("output");
            let mut simulator = fields.remove("simulator").unwrap();
            for latency in ["alo_submit_ms", "non_alo_submit_ms", "cancel_ms"] {
                simulator["latency_model"][latency] = json!(20);
            }
            spec["simulators"] = json!([simulator]);
            spec["market_data_root"] = json!(repo.join("tests/fixtures/market_data"));
            spec["strategy_cases"] = cases
                .iter()
                .map(|(name, strategy)| {
                    let path = dir.join(format!("{name}.json"));
                    std::fs::write(&path, strategy.to_string()).unwrap();
                    json!({"name": name, "strategy_path": path, "output": {
                        "actions_csv": dir.join(format!("{name}.csv")),
                        "summary_json": dir.join(format!("{name}.summary.json")),
                    }})
                })
                .collect();
            let path = dir.join("simulation.json");
            std::fs::write(&path, spec.to_string()).unwrap();
            let spec = SimulationSpec::from_path(&path).unwrap();
            run_simulation(spec, false, &SignalRegistry::with_builtins()).unwrap();
            let output = ["lagged.csv", "lagged.summary.json"]
                .map(|name| std::fs::read_to_string(dir.join(name)).unwrap());
            std::fs::remove_dir_all(&dir).unwrap();
            output
        };
        // The second run ends right after the deadline, while the case waits.
        for end_ns in [None, Some(1_792_981_821_000_000_001)] {
            let [actions, summary] = results(&[("lagged", &lagged), ("peer", &peer)], end_ns);
            let [actions_alone, summary_alone] = results(&[("lagged", &lagged)], end_ns);
            assert!(actions == actions_alone, "the batch traded differently");
            assert_eq!(summary, summary_alone);
        }
    }

    #[test]
    fn per_case_lighter_account_types_charge_different_fees_and_quota_in_one_batch() {
        use std::path::Path;
        use std::time::{SystemTime, UNIX_EPOCH};

        let registry = SignalRegistry::with_builtins();
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let fixture_dir =
            repo_root.join("tests/fixtures/simulations/lighter_btcusdcp_2026-10-26_023020_023120");
        let mut base_spec: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(fixture_dir.join("simulation.json")).unwrap(),
        )
        .unwrap();
        let strategy_path = fixture_dir.join(base_spec["strategy_path"].as_str().unwrap());
        let market_data_root = repo_root.join(base_spec["market_data_root"].as_str().unwrap());
        base_spec["market_data_root"] = json!(market_data_root.to_str().unwrap());

        let id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let scratch = std::env::temp_dir().join(format!("monte-lighter-per-case-fees-{id}"));
        std::fs::create_dir_all(&scratch).unwrap();

        // Use explicit ALO/non-ALO latencies so both account types have identical
        // timings and differ ONLY in their fee tier (standard = 0 bps vs premium > 0).
        let standard_sim = json!({
            "instrument": "LIGHTER.BTCUSDCP",
            "latency_model": {
                "type": "constant_receive",
                "alo_submit_ms": 50,
                "non_alo_submit_ms": 50,
                "cancel_ms": 50
            },
            "account_type": "standard"
        });
        let premium_sim = json!({
            "instrument": "LIGHTER.BTCUSDCP",
            "latency_model": {
                "type": "constant_receive",
                "alo_submit_ms": 50,
                "non_alo_submit_ms": 50,
                "cancel_ms": 50
            },
            "account_type": "premium"
        });

        let mut batch_spec = base_spec.clone();
        batch_spec.as_object_mut().unwrap().remove("strategy_path");
        batch_spec.as_object_mut().unwrap().remove("output");
        batch_spec.as_object_mut().unwrap().remove("simulator");
        batch_spec["simulators"] = json!([standard_sim.clone()]);
        batch_spec["order_quota"] =
            json!({"LIGHTER": {"earned_per_quote": 0, "price_quote": 0.0005}});
        batch_spec["strategy_cases"] = json!([
            {
                "name": "standard",
                "strategy_path": strategy_path.to_str().unwrap(),
                "simulators": [standard_sim.clone()],
                "output": {
                    "fills_csv": scratch.join("standard/fills.csv").to_str().unwrap(),
                    "summary_json": scratch.join("standard/summary.json").to_str().unwrap(),
                }
            },
            {
                "name": "premium",
                "strategy_path": strategy_path.to_str().unwrap(),
                "simulators": [premium_sim.clone()],
                "output": {
                    "fills_csv": scratch.join("premium/fills.csv").to_str().unwrap(),
                    "summary_json": scratch.join("premium/summary.json").to_str().unwrap(),
                }
            }
        ]);
        std::fs::create_dir_all(scratch.join("standard")).unwrap();
        std::fs::create_dir_all(scratch.join("premium")).unwrap();
        let batch_path = scratch.join("batch.json");
        std::fs::write(
            &batch_path,
            serde_json::to_string_pretty(&batch_spec).unwrap(),
        )
        .unwrap();

        let summary = run_simulation(
            SimulationSpec::from_path(&batch_path).unwrap(),
            false,
            &registry,
        )
        .unwrap();
        let summary_json = serde_json::to_value(&summary).unwrap();
        let std_pnl = summary_json["strategies"]["standard"]["pnl"]
            .as_f64()
            .unwrap();
        let prem_pnl = summary_json["strategies"]["premium"]["pnl"]
            .as_f64()
            .unwrap();
        let std_fills = std::fs::read_to_string(scratch.join("standard/fills.csv")).unwrap();
        let prem_fills = std::fs::read_to_string(scratch.join("premium/fills.csv")).unwrap();

        // Both cases must actually fill, and premium must pay fees that standard does not,
        // so both fills.csv and pnl differ even though latencies are identical.
        assert!(
            std_fills.lines().count() > 1,
            "expected fills on Lighter fixture"
        );
        assert_ne!(
            std_fills, prem_fills,
            "expected different fee_quote in fills.csv"
        );
        assert!(
            (std_pnl - prem_pnl).abs() > 1e-6,
            "expected different PnL for standard ({std_pnl}) vs premium ({prem_pnl})"
        );
        // Only Premium has a volume quota to pay for.
        let quota_cost = |case: &str| {
            summary_json["strategies"][case]["order_quota_quote"]
                .as_f64()
                .unwrap()
        };
        assert_eq!(quota_cost("standard"), 0.0);
        assert!(quota_cost("premium") > 0.0);

        std::fs::remove_dir_all(scratch).unwrap();
    }
}
