//! Silent feeds, on real recorded market data.
//!
//! Each test replays committed fixture segments through a `LiveRuntime` as
//! the live stream would deliver them, on a clock the test controls: every
//! packet arrives shortly after the time it describes, an on-chain market's
//! recorder also publishes its whole book at every minute of block time, and
//! between arrivals the runtime's timed events run when they come due, as the
//! live loop runs them while no message is waiting. Cutting a feed is just
//! dropping its envelopes for a while.
use super::*;
use monte_market_data::replay::HistoricalReplayRun;

const SECOND: u64 = 1_000_000_000;

/// How long after the time it describes a packet reaches the strategy.
const DELIVERY_NS: u64 = 20_000_000;

/// How long after a minute of block time an on-chain recorder publishes the
/// book it snapshots there: the block that crosses the minute is finalized
/// about a second later.
const ONCHAIN_SNAPSHOT_DELAY_NS: u64 = SECOND;

/// 2026-12-04 15:00:00 to 15:14:59 UTC, which every feed below covers.
const MON_START_NS: u64 = 1_796_396_400_000_000_000;
const MON_END_NS: u64 = 1_796_397_299_000_000_000;

/// The live venue here is the shadow one: it accepts every order at once.
impl LiveVenue for ShadowExecutionVenue {
    fn venue_label(&self) -> String {
        "shadow".to_owned()
    }

    fn gas_spent_mon(&self) -> f64 {
        0.0
    }

    fn on_market_data_packet(
        _runner: &mut LiveRunner<Self>,
        _packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        Ok(Vec::new())
    }
}

fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data")
}

fn replay_packets(instrument: &str, start_ns: u64, end_ns: u64) -> Vec<MarketDataPacket> {
    HistoricalReplayRun::from_paths(
        Some(fixture_root()),
        [InstrumentId::from(instrument)],
        start_ns,
        end_ns,
    )
    .unwrap()
    .load_packets()
    .unwrap()
}

/// One envelope as the live stream delivers it, with when it arrives.
#[derive(Clone)]
struct Arrival {
    at_ns: u64,
    envelope: ParsedEnvelope,
}

impl Arrival {
    fn instrument(&self) -> &InstrumentId {
        &self.envelope.meta.instrument
    }

    fn is_recorder_snapshot(&self) -> bool {
        self.envelope
            .packet
            .as_ref()
            .is_some_and(|packet| packet.updates()[0].is_recorder_book_snapshot())
    }
}

fn arrival(at_ns: u64, packet: MarketDataPacket) -> Arrival {
    let instrument = packet.instrument().clone();
    let (exchange, _) = instrument.as_str().split_once('.').unwrap();
    Arrival {
        at_ns,
        envelope: ParsedEnvelope {
            meta: EnvelopeMeta {
                feed_id: format!("{instrument}.default"),
                exchange: exchange.to_owned(),
                instrument,
                channel: "default".to_owned(),
                market_type: None,
                source_sequence: None,
                publisher_sequence: None,
                publisher_session_id: None,
                event_ts_ns: None,
                received_ts_ns: Some(packet.timestamp()),
                normalized_ts_ns: None,
                published_ts_ns: None,
            },
            packet: Some(packet),
        },
    }
}

/// Every envelope the live stream carries for `instruments` over
/// `start_ns..end_ns`, in arrival order: each replayed packet, plus, for an
/// on-chain market, the book its recorder publishes at each minute of block
/// time. That book is the archived minute snapshot, which is what a replay
/// starting on that minute seeds from.
fn live_stream(instruments: &[&str], start_ns: u64, end_ns: u64) -> Vec<Arrival> {
    let mut arrivals = Vec::new();
    for instrument in instruments {
        for packet in replay_packets(instrument, start_ns, end_ns) {
            arrivals.push(arrival(packet.timestamp() + DELIVERY_NS, packet));
        }
        if !SourceExchange::from_instrument(&InstrumentId::from(*instrument)).is_onchain() {
            continue;
        }
        let first_minute = start_ns.div_ceil(60 * SECOND) * 60 * SECOND;
        for minute in (first_minute..end_ns).step_by(60 * SECOND as usize) {
            let seed = replay_packets(instrument, minute, minute + 1).remove(0);
            assert!(seed.updates()[0].is_recorder_book_snapshot());
            assert_eq!(
                seed.timestamp(),
                minute,
                "{instrument} has a minute snapshot"
            );
            arrivals.push(arrival(minute + ONCHAIN_SNAPSHOT_DELAY_NS, seed));
        }
    }
    arrivals.sort_by_key(|arrival| arrival.at_ns);
    arrivals
}

/// The longest stretch over which `instrument` sends nothing, counting only
/// its updates (not its recorder's minute snapshots) when `updates_only`.
fn longest_quiet_ns(arrivals: &[Arrival], instrument: &str, updates_only: bool) -> u64 {
    let times = arrivals
        .iter()
        .filter(|arrival| arrival.instrument().as_str() == instrument)
        .filter(|arrival| !(updates_only && arrival.is_recorder_snapshot()))
        .map(|arrival| arrival.at_ns)
        .collect::<Vec<_>>();
    times
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap()
}

fn config(venue: &str, strategy: &str, overrides: &str) -> RuntimeConfig {
    RuntimeConfig::from_json(&format!(
        r#"{{"strategy_id": "Strategy:silence", "venue": {venue}, "strategy": {strategy}{overrides}}}"#
    ))
    .unwrap()
}

/// A runtime for `strategy` on `venue`, in normal mode.
fn runtime(venue: &str, strategy: &str, overrides: &str) -> LiveRuntime<ShadowExecutionVenue> {
    live_runtime(&config(venue, strategy, overrides))
}

fn live_runtime(config: &RuntimeConfig) -> LiveRuntime<ShadowExecutionVenue> {
    let config = config.clone();
    let engine =
        build_strategy_engine_with_prod_strategy_id(&config, &SignalRegistry::with_builtins(), 0)
            .unwrap();
    let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
    let runner = StrategyRunner::new(engine, ShadowExecutionVenue::default(), sink);
    let mut runtime = LiveRuntime::new(runner, &config, Duration::ZERO).unwrap();
    runtime.apply_initial_mode(Some(StrategyMode::Normal));
    runtime
}

/// A Quoter on KURU2's MON market priced from Coinbase's MON book: one
/// off-chain venue feed and one on-chain one.
/// `overrides` is added to the runtime JSON.
fn mon_runtime(overrides: &str) -> LiveRuntime<ShadowExecutionVenue> {
    live_runtime(&mon_config(overrides))
}

fn mon_config(overrides: &str) -> RuntimeConfig {
    fair_config(overrides, "COINBASE.MONUSD")
}

fn fair_config(overrides: &str, instrument: &str) -> RuntimeConfig {
    config(
        r#"{"type": "Kuru2", "instrument": "KURU2.MONUSDC", "tick_size": 0.000001,
            "market_address": "0xc9de998e272d59a19cea3783c8dd44f87a86405d",
            "order_entry": "direct",
            "max_order_quantity": 100000, "max_order_quote_notional": 100000}"#,
        &r#"{
          "actors": [{"id": "Quoter:q", "type": "Quoter", "valuation": "Midpoint:fair",
                      "instrument": "KURU2.MONUSDC", "quantity": 1000, "post_only": true,
                      "iterations_widen": 100, "iterations_max": 100, "baseline_edge_bps": 5,
                      "prop_skew_entry": 0.1, "prop_skew_exit": 0, "prop_maintain": 0.1,
                      "price_change_mode": "cancel_and_submit"}],
          "signals": [{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}],
          "feeds": [{"instrument": "COINBASE.MONUSD"}, {"instrument": "KURU2.MONUSDC"}],
          "pnl_mark_signal": "Midpoint:fair",
          "pnl_monitor_params": {"drawdown_reduce": 1000000, "drawdown_shutdown": 2000000,
                                 "pnl_mark_resume_delay_seconds": 0}
        }"#
        .replace("COINBASE.MONUSD", instrument),
        overrides,
    )
}

fn mon_stream() -> Vec<Arrival> {
    static STREAM: std::sync::OnceLock<Vec<Arrival>> = std::sync::OnceLock::new();
    STREAM
        .get_or_init(|| {
            live_stream(
                &["COINBASE.MONUSD", "KURU2.MONUSDC"],
                MON_START_NS,
                MON_END_NS,
            )
        })
        .clone()
}

/// What the strategy did, by the time it did it.
#[derive(Default)]
struct Run {
    /// Every action the strategy took: when, and on what trigger.
    actions: Vec<(u64, ActionTriggerType)>,
    /// Open orders after each arrival or timed event, and when.
    open_orders: Vec<(u64, usize)>,
    /// When each feed changed between stale and fresh.
    stale_changes: Vec<(u64, InstrumentId, bool)>,
    stale: BTreeSet<InstrumentId>,
}

impl Run {
    fn stale_cancels(&self) -> Vec<u64> {
        self.actions
            .iter()
            .filter(|(_, trigger)| *trigger == ActionTriggerType::StaleFeed)
            .map(|(at_ns, _)| *at_ns)
            .collect()
    }

    fn open_orders_at(&self, at_ns: u64) -> usize {
        self.open_orders
            .iter()
            .take_while(|(when, _)| *when <= at_ns)
            .last()
            .map_or(0, |(_, open)| *open)
    }

    fn quoted_between(&self, from_ns: u64, to_ns: u64) -> bool {
        self.open_orders
            .iter()
            .any(|(when, open)| (from_ns..to_ns).contains(when) && *open > 0)
    }
}

/// What the replay drives: the live runtime, or the shadow-live one, which
/// holds silent feeds the same way.
trait LiveLoop {
    fn next_timed_event_ns(&self) -> Option<u64>;
    fn on_timed_event(&mut self, now: u64) -> Vec<StrategyEngineCycle>;
    fn on_envelope(&mut self, envelope: ParsedEnvelope, now: u64) -> Vec<StrategyEngineCycle>;
    /// Take the venue's replies, then count the open orders.
    fn settle(&mut self) -> usize;
    fn market_data(&self) -> &MarketDataEngine;
}

impl LiveLoop for LiveRuntime<ShadowExecutionVenue> {
    fn next_timed_event_ns(&self) -> Option<u64> {
        LiveRuntime::next_timed_event_ns(self)
    }

    fn on_timed_event(&mut self, now: u64) -> Vec<StrategyEngineCycle> {
        LiveRuntime::on_timed_event(self, now).unwrap()
    }

    fn on_envelope(&mut self, envelope: ParsedEnvelope, now: u64) -> Vec<StrategyEngineCycle> {
        LiveRuntime::on_envelope(self, envelope, now).unwrap()
    }

    fn settle(&mut self) -> usize {
        while !self.poll_venue().unwrap().is_empty() {}
        self.open_order_count()
    }

    fn market_data(&self) -> &MarketDataEngine {
        &self.runner.engine.market_data
    }
}

impl LiveLoop for ShadowRuntime {
    fn next_timed_event_ns(&self) -> Option<u64> {
        ShadowRuntime::next_timed_event_ns(self)
    }

    fn on_timed_event(&mut self, now: u64) -> Vec<StrategyEngineCycle> {
        ShadowRuntime::on_timed_event(self, now).unwrap()
    }

    fn on_envelope(&mut self, envelope: ParsedEnvelope, now: u64) -> Vec<StrategyEngineCycle> {
        ShadowRuntime::on_envelope(self, envelope, now).unwrap()
    }

    fn settle(&mut self) -> usize {
        while !self.poll_venue().unwrap().is_empty() {}
        let orders = self.runner.engine.order_manager.orders();
        orders.values().filter(|order| order.is_open()).count()
    }

    fn market_data(&self) -> &MarketDataEngine {
        &self.runner.engine.market_data
    }
}

/// Deliver `arrivals` to `runtime` as the live loop would, running each timed
/// event when it comes due between them, then run on to `end_ns` with
/// nothing arriving.
fn deliver(
    runtime: &mut impl LiveLoop,
    arrivals: impl IntoIterator<Item = Arrival>,
    end_ns: u64,
) -> Run {
    let mut run = Run::default();
    let mut clock = 0;
    for arrival in arrivals {
        run_timed_events(runtime, arrival.at_ns, &mut clock, &mut run);
        clock = arrival.at_ns.max(clock);
        let cycles = runtime.on_envelope(arrival.envelope, clock);
        run.record(runtime, clock, &cycles);
    }
    run_timed_events(runtime, end_ns, &mut clock, &mut run);
    run
}

fn run_timed_events(runtime: &mut impl LiveLoop, until_ns: u64, clock: &mut u64, run: &mut Run) {
    while let Some(due_ns) = runtime.next_timed_event_ns()
        && due_ns <= until_ns
    {
        *clock = due_ns.max(*clock);
        let cycles = runtime.on_timed_event(*clock);
        run.record(runtime, *clock, &cycles);
    }
}

impl Run {
    /// Take the venue's replies to `cycles`, run at `at_ns`, and note what
    /// they did.
    fn record(&mut self, runtime: &mut impl LiveLoop, at_ns: u64, cycles: &[StrategyEngineCycle]) {
        let open_orders = runtime.settle();
        for record in cycles.iter().flat_map(|cycle| &cycle.action_records) {
            self.actions.push((at_ns, record.trigger_type));
        }
        self.open_orders.push((at_ns, open_orders));
        let market_data = runtime.market_data();
        for instrument in market_data.feeds.keys() {
            let stale = market_data.feed_is_stale(instrument);
            if stale != self.stale.contains(instrument) {
                self.stale_changes.push((at_ns, instrument.clone(), stale));
                if stale {
                    self.stale.insert(instrument.clone());
                } else {
                    self.stale.remove(instrument);
                }
            }
        }
    }
}

/// The stream with `instrument`'s envelopes dropped over `from_ns..to_ns`, as
/// if its recorder were down then, and when it was last heard from before.
fn cut(arrivals: Vec<Arrival>, instrument: &str, from_ns: u64, to_ns: u64) -> (Vec<Arrival>, u64) {
    let last_heard_ns = arrivals
        .iter()
        .filter(|arrival| arrival.instrument().as_str() == instrument && arrival.at_ns < from_ns)
        .map(|arrival| arrival.at_ns)
        .max()
        .unwrap();
    let delivered = arrivals
        .into_iter()
        .filter(|arrival| {
            arrival.instrument().as_str() != instrument
                || !(from_ns..to_ns).contains(&arrival.at_ns)
        })
        .collect();
    (delivered, last_heard_ns)
}

/// The first envelope for `instrument` at or after `from_ns`.
fn first_after<'a>(arrivals: &'a [Arrival], instrument: &str, from_ns: u64) -> &'a Arrival {
    arrivals
        .iter()
        .find(|arrival| arrival.instrument().as_str() == instrument && arrival.at_ns >= from_ns)
        .unwrap()
}

/// The most important property: on a real, healthy stream nothing is pulled.
/// Over these 15 minutes the longest any feed goes without an envelope is
/// about 11 s (Coinbase), well inside the limits.
#[test]
fn healthy_recorded_feeds_are_never_held_for_silence() {
    let arrivals = mon_stream();
    let quiet_s = |instrument| longest_quiet_ns(&arrivals, instrument, false) / SECOND;
    assert!(
        quiet_s("COINBASE.MONUSD") < 15,
        "{}",
        quiet_s("COINBASE.MONUSD")
    );
    assert!(
        quiet_s("KURU2.MONUSDC") < 15,
        "{}",
        quiet_s("KURU2.MONUSDC")
    );

    let mut runtime = mon_runtime("");
    let run = deliver(&mut runtime, arrivals, MON_END_NS);

    assert_eq!(run.stale_changes, Vec::new(), "no feed ever goes stale");
    assert_eq!(run.stale_cancels(), Vec::<u64>::new());
    assert!(
        run.actions.len() > 100,
        "the strategy quotes throughout: {} actions",
        run.actions.len()
    );
    assert!(runtime.open_order_count() > 0, "and is quoting at the end");
}

/// The reference off-chain venue feed's recorder dies for two minutes, then comes
/// back. Quotes stay until 30 s after its last message, are pulled then, and
/// return with its data. Live and shadow live alike.
#[test]
fn a_silent_offchain_feed_pulls_quotes_after_30s_and_requotes_when_it_returns() {
    let config = mon_config("");
    let mut live = live_runtime(&config);
    assert_coinbase_outage_pulls_and_restores_quotes(&mut live);

    let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
    let mut shadow = ShadowRuntime::from_config(&config, sink, 0).unwrap();
    shadow.apply_initial_mode(Some(StrategyMode::Normal));
    assert_coinbase_outage_pulls_and_restores_quotes(&mut shadow);
}

fn assert_coinbase_outage_pulls_and_restores_quotes(runtime: &mut impl LiveLoop) {
    let coinbase = InstrumentId::from("COINBASE.MONUSD");
    let down_ns = MON_START_NS + 5 * 60 * SECOND;
    let up_ns = down_ns + 2 * 60 * SECOND;
    let (arrivals, last_heard_ns) = cut(mon_stream(), "COINBASE.MONUSD", down_ns, up_ns);
    let first_back_ns = first_after(&arrivals, "COINBASE.MONUSD", up_ns).at_ns;

    let run = deliver(runtime, arrivals, MON_END_NS);

    let held_ns = last_heard_ns + 30 * SECOND + 1;
    assert_eq!(
        run.stale_changes,
        vec![
            (held_ns, coinbase.clone(), true),
            (first_back_ns, coinbase.clone(), false),
        ],
        "stale just past 30 s of silence, fresh again with its first packet back"
    );
    assert!(
        run.open_orders_at(held_ns - 1) > 0,
        "quoting up to the limit"
    );
    let cancels = run.stale_cancels();
    assert!(!cancels.is_empty());
    assert!(cancels.iter().all(|at_ns| *at_ns == held_ns), "{cancels:?}");
    assert_eq!(run.open_orders_at(held_ns), 0, "every quote is pulled");
    assert!(
        !run.quoted_between(held_ns, first_back_ns),
        "nothing is quoted while the feed is silent"
    );
    assert!(
        run.quoted_between(first_back_ns, first_back_ns + 1),
        "the packet that brings the feed back requotes"
    );
    assert!(
        runtime.settle() > 0,
        "and the strategy is quoting at the end"
    );
}

/// An on-chain feed's recorder dies. An on-chain feed is allowed 90 s, its
/// recorder's minute snapshot plus the same 30 s of slack (see
/// `a_quiet_onchain_market_stays_live_on_its_minute_snapshots` for why). When
/// the recorder is back, its first minute snapshot
/// alone releases the feed, and the strategy requotes in a cycle of its own,
/// since the runtime does not apply a seeded feed's recorder snapshots.
#[test]
fn a_silent_onchain_feed_is_held_after_90s_and_released_by_its_minute_snapshot() {
    let kuru = InstrumentId::from("KURU2.MONUSDC");
    let down_ns = MON_START_NS + 3 * 60 * SECOND + 30 * SECOND;
    // Back just as the recorder publishes the 15:09 snapshot.
    let up_ns = MON_START_NS + 9 * 60 * SECOND + ONCHAIN_SNAPSHOT_DELAY_NS;
    let (arrivals, last_heard_ns) = cut(mon_stream(), "KURU2.MONUSDC", down_ns, up_ns);
    let first_back = first_after(&arrivals, "KURU2.MONUSDC", up_ns);
    assert!(first_back.is_recorder_snapshot());
    let first_back_ns = first_back.at_ns;

    let mut runtime = mon_runtime("");
    let run = deliver(&mut runtime, arrivals, MON_END_NS);

    let held_ns = last_heard_ns + 90 * SECOND + 1;
    assert_eq!(
        run.stale_changes,
        vec![
            (held_ns, kuru.clone(), true),
            (first_back_ns, kuru.clone(), false),
        ]
    );
    assert!(
        run.open_orders_at(held_ns - 1) > 0,
        "quoting up to the limit"
    );
    assert_eq!(run.open_orders_at(held_ns), 0, "every quote is pulled");
    assert!(!run.quoted_between(held_ns, first_back_ns));
    assert!(
        run.actions
            .contains(&(first_back_ns, ActionTriggerType::FeedHoldReleased)),
        "the snapshot that releases the feed is owed a cycle"
    );
    assert!(run.quoted_between(first_back_ns, first_back_ns + 1));
}

/// Crystal's MON market on 2026-09-20 06:12:20 to 06:22:50 UTC barely
/// trades: one stretch goes more than 5 minutes without a book change, and the
/// only thing its recorder sends then is the whole book every minute. That is
/// enough at the on-chain default of 90 s; at an off-chain venue feed's 30 s the
/// feed would be pulled every minute.
#[test]
fn a_quiet_onchain_market_stays_live_on_its_minute_snapshots() {
    let (start_ns, end_ns) = (1_789_884_740_000_000_000, 1_789_885_370_000_000_000);
    let arrivals = || live_stream(&["CRYSTAL.MONUSDC"], start_ns, end_ns);
    assert!(longest_quiet_ns(&arrivals(), "CRYSTAL.MONUSDC", true) > 300 * SECOND);
    assert!(longest_quiet_ns(&arrivals(), "CRYSTAL.MONUSDC", false) <= 60 * SECOND);
    let crystal_runtime = |overrides| {
        runtime(
            r#"{"type": "Crystal", "instrument": "CRYSTAL.MONUSDC", "tick_size": 0.000001,
                "market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc",
                "deposited_balances": true, "max_order_quantity": 100000,
                "max_order_quote_notional": 100000}"#,
            r#"{
              "actors": [{"id": "Quoter:q", "type": "Quoter", "valuation": "Midpoint:fair",
                          "instrument": "CRYSTAL.MONUSDC", "quantity": 100, "post_only": true,
                          "iterations_widen": 4, "iterations_max": 8, "baseline_edge_bps": 20,
                          "prop_skew_entry": 0.1, "prop_skew_exit": 0, "prop_maintain": 0.1,
                          "price_change_mode": "cancel_and_submit"}],
              "signals": [{"id": "Midpoint:fair", "type": "Midpoint",
                           "instrument": "CRYSTAL.MONUSDC"}],
              "feeds": [{"instrument": "CRYSTAL.MONUSDC"}],
              "pnl_mark_signal": "Midpoint:fair",
              "pnl_monitor_params": {"drawdown_reduce": 1000000, "drawdown_shutdown": 2000000,
                                     "pnl_mark_resume_delay_seconds": 0}
            }"#,
            overrides,
        )
    };

    let mut runtime = crystal_runtime("");
    let run = deliver(&mut runtime, arrivals(), end_ns);
    assert_eq!(run.stale_changes, Vec::new(), "never held at the default");
    assert!(runtime.open_order_count() > 0, "and quoting at the end");

    let mut runtime = crystal_runtime(r#", "max_feed_silence_seconds": {"CRYSTAL.MONUSDC": 30}"#);
    let run = deliver(&mut runtime, arrivals(), end_ns);
    assert!(
        run.stale_changes.len() >= 6,
        "held between snapshots at 30 s: {:?}",
        run.stale_changes
    );
}

/// A run can allow a feed longer in its runtime JSON: given 3 minutes, the
/// same 2-minute Coinbase outage pulls nothing.
#[test]
fn a_per_run_limit_overrides_the_default() {
    let down_ns = MON_START_NS + 5 * 60 * SECOND;
    let (arrivals, _) = cut(
        mon_stream(),
        "COINBASE.MONUSD",
        down_ns,
        down_ns + 120 * SECOND,
    );
    let mut runtime = mon_runtime(r#", "max_feed_silence_seconds": {"COINBASE.MONUSD": 180}"#);
    let run = deliver(&mut runtime, arrivals, MON_END_NS);
    assert_eq!(run.stale_changes, Vec::new());
    assert_eq!(run.stale_cancels(), Vec::<u64>::new());
}

/// The reference feed goes silent and the hold cancels every quote, but one
/// quote fills before its cancel lands. The fill must not requote: no Actor
/// runs while a feed that was valid is held invalid, even though no market
/// data cycle has run since the hold to notice it.
#[test]
fn a_fill_racing_a_silence_hold_does_not_requote() {
    let down_ns = MON_START_NS + 5 * 60 * SECOND;
    let (arrivals, last_heard_ns) = cut(
        mon_stream(),
        "COINBASE.MONUSD",
        down_ns,
        down_ns + 2 * 60 * SECOND,
    );
    let held_ns = last_heard_ns + 30 * SECOND + 1;
    let mut runtime = mon_runtime("");
    let before: Vec<_> = arrivals
        .into_iter()
        .filter(|arrival| arrival.at_ns < held_ns)
        .collect();
    deliver(&mut runtime, before, held_ns - 1);
    assert!(runtime.open_order_count() > 0, "quoting up to the hold");

    let cycles = runtime.on_timed_event(held_ns).unwrap();
    assert!(
        cycles
            .iter()
            .flat_map(|cycle| &cycle.action_records)
            .any(|record| record.trigger_type == ActionTriggerType::StaleFeed),
        "the hold cancels"
    );
    let order = runtime
        .runner
        .engine
        .order_manager
        .orders()
        .values()
        .find(|order| order.is_open())
        .cloned()
        .expect("a quote whose cancel has not landed");
    let cycle = runtime
        .runner
        .on_order_event(OrderEvent::Filled {
            timestamp: held_ns + 1,
            internal_order_id: order.internal_order_id.clone(),
            fill_id: "racing-fill".to_owned(),
            liquidity: monte_execution::FillLiquidity::Passive,
            side: order.side,
            price: order.price,
            quantity: order.remaining_quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: true,
        })
        .unwrap();

    let submits: Vec<_> = cycle
        .order_requests
        .iter()
        .filter(|request| !matches!(request, OrderRequest::Cancel(_)))
        .collect();
    assert_eq!(
        submits,
        Vec::<&OrderRequest>::new(),
        "nothing is quoted while held"
    );
}

/// An off-chain recorder's minute book images of a frozen book carry the
/// receive time of the last venue book update applied to that book. They must
/// neither extend the initial silence window (when one arrives before the 30 s
/// limit) nor re-freshen a stalled feed after the hold fires.
#[test]
fn stalled_offchain_minute_images_do_not_re_freshen_a_frozen_book() {
    let down_ns = MON_START_NS + 5 * 60 * SECOND;
    let up_ns = down_ns + 3 * 60 * SECOND;
    let base_stream = mon_stream();
    let last_book_ts = base_stream
        .iter()
        .filter(|a| a.instrument().as_str() == "COINBASE.MONUSD" && a.at_ns < down_ns)
        .filter_map(|a| a.envelope.packet.as_ref().map(MarketDataPacket::timestamp))
        .max()
        .expect("Coinbase packets before outage");
    let (mut arrivals, last_heard_ns) = cut(base_stream, "COINBASE.MONUSD", down_ns, up_ns);

    // Inject minute images stamped with `last_book_ts`: one 20 s after the
    // last real message (before the 30 s silence limit), then two more at
    // +80 s and +140 s (after the silence hold has fired).
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    for offset_s in [20, 80, 140] {
        let snapshot = MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::book_snapshot(
            monte_engine::BookSnapshot::new(
                last_book_ts,
                instrument.clone(),
                vec![monte_feed::FeedBookLevel::aggregate(0.05, 100.0)],
                vec![monte_feed::FeedBookLevel::aggregate(0.051, 100.0)],
            ),
        )]);
        arrivals.push(arrival(last_heard_ns + offset_s * SECOND, snapshot));
    }
    arrivals.sort_by_key(|a| a.at_ns);

    let mut runtime = mon_runtime("");
    let run = deliver(&mut runtime, arrivals, MON_END_NS);

    let coinbase_changes: Vec<_> = run
        .stale_changes
        .iter()
        .filter(|(_, inst, _)| inst.as_str() == "COINBASE.MONUSD")
        .map(|(when, _, stale)| (*when, *stale))
        .collect();
    assert_eq!(
        coinbase_changes.len(),
        2,
        "expected exactly one stale -> fresh cycle across the outage, got {coinbase_changes:?}"
    );
    let (held_ns, became_stale) = coinbase_changes[0];
    let (recovered_ns, became_stale_after) = coinbase_changes[1];
    assert!(became_stale);
    assert!(!became_stale_after);
    // The image at +20 s must not push the 30 s silence hold out to +50 s.
    assert_eq!(
        held_ns,
        last_heard_ns + 30 * SECOND + 1,
        "silence hold should fire 30 s after last_heard_ns, not delayed by the +20 s minute image"
    );
    assert!(
        recovered_ns >= up_ns,
        "feed must stay stale until real updates resume at {up_ns}, recovered at {recovered_ns}"
    );
    assert!(
        !run.quoted_between(held_ns + 1, up_ns),
        "must not quote during the outage across minute images"
    );
}

/// A strategy that explicitly allows a longer `max_feed_silence_seconds`
/// (e.g. 180 s for a thinly traded off-chain market) must not be held stale
/// at 30–60 s when the recorder emits a minute book image carrying
/// `last_book_received_ns`.
#[test]
fn offchain_minute_images_respect_longer_max_feed_silence_seconds() {
    let down_ns = MON_START_NS + 5 * 60 * SECOND;
    let up_ns = down_ns + 120 * SECOND;
    let base_stream = mon_stream();
    let last_book_ts = base_stream
        .iter()
        .filter(|a| a.instrument().as_str() == "COINBASE.MONUSD" && a.at_ns < down_ns)
        .filter_map(|a| a.envelope.packet.as_ref().map(MarketDataPacket::timestamp))
        .max()
        .expect("Coinbase packets before quiet window");
    let (mut arrivals, last_heard_ns) = cut(base_stream, "COINBASE.MONUSD", down_ns, up_ns);

    let instrument = InstrumentId::from("COINBASE.MONUSD");
    for offset_s in [45, 105] {
        let snapshot = MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::book_snapshot(
            monte_engine::BookSnapshot::new(
                last_book_ts,
                instrument.clone(),
                vec![monte_feed::FeedBookLevel::aggregate(0.05, 100.0)],
                vec![monte_feed::FeedBookLevel::aggregate(0.051, 100.0)],
            ),
        )]);
        arrivals.push(arrival(last_heard_ns + offset_s * SECOND, snapshot));
    }
    arrivals.sort_by_key(|a| a.at_ns);

    let mut runtime = mon_runtime(r#", "max_feed_silence_seconds": {"COINBASE.MONUSD": 180}"#);
    let run = deliver(&mut runtime, arrivals, MON_END_NS);
    assert_eq!(
        run.stale_changes,
        Vec::new(),
        "minute images must not trigger stale_feed under a 180 s silence override"
    );
}

/// When trades keep arriving on an off-chain market whose book has been quiet
/// for >30 s, the recorder's minute book image (stamped with the older
/// `last_book_received_ns`) must not falsely flap the feed stale.
#[test]
fn offchain_minute_image_does_not_flap_trade_active_book_quiet_feed() {
    let down_ns = MON_START_NS + 5 * 60 * SECOND;
    let up_ns = down_ns + 90 * SECOND;
    let base_stream = mon_stream();
    let last_book_ts = base_stream
        .iter()
        .filter(|a| a.instrument().as_str() == "COINBASE.MONUSD" && a.at_ns < down_ns)
        .filter_map(|a| a.envelope.packet.as_ref().map(MarketDataPacket::timestamp))
        .max()
        .expect("Coinbase packets before book quiet window");
    let (mut arrivals, last_heard_ns) = cut(base_stream, "COINBASE.MONUSD", down_ns, up_ns);

    let instrument = InstrumentId::from("COINBASE.MONUSD");
    // Fresh trades keep the feed alive at +20s, +40s, +65s, +85s.
    for offset_s in [20, 40, 65, 85] {
        let trade_ts = last_book_ts + offset_s * SECOND;
        let trade = MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::trade_update(
            instrument.clone(),
            monte_feed::TradeUpdate::new(trade_ts, monte_core::Side::Buy, 0.0505, 10.0),
        )]);
        arrivals.push(arrival(trade_ts + DELIVERY_NS, trade));
    }
    // Minute image arrives at +60s carrying the older `last_book_ts`.
    let snapshot = MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::book_snapshot(
        monte_engine::BookSnapshot::new(
            last_book_ts,
            instrument.clone(),
            vec![monte_feed::FeedBookLevel::aggregate(0.05, 100.0)],
            vec![monte_feed::FeedBookLevel::aggregate(0.051, 100.0)],
        ),
    )]);
    arrivals.push(arrival(last_heard_ns + 60 * SECOND, snapshot));
    arrivals.sort_by_key(|a| a.at_ns);

    let mut runtime = mon_runtime("");
    let run = deliver(&mut runtime, arrivals, MON_END_NS);
    assert_eq!(
        run.stale_changes,
        Vec::new(),
        "minute image must not flap a trade-active feed stale"
    );
}

/// If a recorder restarts onto a new `publisher_session_id` whose clock is
/// slightly behind the previous session's highest packet timestamp,
/// `FeedSilence` must reset its per-session watermark so subsequent silence is
/// still detected.
#[test]
fn recorder_session_change_resets_packet_timestamp_watermark() {
    let down_ns = MON_START_NS + 5 * 60 * SECOND;
    let up_ns = down_ns + 90 * SECOND;
    let base_stream = mon_stream();
    let (mut arrivals, last_heard_ns) = cut(base_stream, "COINBASE.MONUSD", down_ns, up_ns);

    // Tag all pre-outage Coinbase envelopes with session "s1", and push the
    // last pre-outage packet timestamp 40s ahead (simulating clock skew on s1).
    for a in &mut arrivals {
        if a.instrument().as_str() == "COINBASE.MONUSD" {
            a.envelope.meta.publisher_session_id = Some(if a.at_ns < down_ns {
                "s1".to_owned()
            } else {
                "s2".to_owned()
            });
        }
    }
    // Inject a skewed s1 packet right before down_ns (+40s ahead of bot clock).
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let skewed_ts = last_heard_ns + 40 * SECOND;
    let mut skewed = arrival(
        last_heard_ns + 1,
        MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::trade_update(
            instrument.clone(),
            monte_feed::TradeUpdate::new(skewed_ts, monte_core::Side::Buy, 0.0505, 1.0),
        )]),
    );
    skewed.envelope.meta.publisher_session_id = Some("s1".to_owned());
    arrivals.push(skewed);

    // At +5s, recorder restarts as session "s2" with normal clock (ts < skewed_ts),
    // sends one fresh packet, then goes silent until up_ns.
    let s2_at = last_heard_ns + 5 * SECOND;
    let mut s2_pkt = arrival(
        s2_at,
        MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::trade_update(
            instrument,
            monte_feed::TradeUpdate::new(s2_at - DELIVERY_NS, monte_core::Side::Buy, 0.0505, 1.0),
        )]),
    );
    s2_pkt.envelope.meta.publisher_session_id = Some("s2".to_owned());
    arrivals.push(s2_pkt);
    arrivals.sort_by_key(|a| a.at_ns);

    let mut runtime = mon_runtime("");
    let run = deliver(&mut runtime, arrivals, MON_END_NS);

    let coinbase_changes: Vec<_> = run
        .stale_changes
        .iter()
        .filter(|(_, inst, _)| inst.as_str() == "COINBASE.MONUSD")
        .map(|(when, _, stale)| (*when, *stale))
        .collect();
    assert_eq!(coinbase_changes.len(), 2, "{coinbase_changes:?}");
    assert_eq!(
        coinbase_changes[0],
        (s2_at + 30 * SECOND + 1, true),
        "session s2 packet must reset watermark and still trigger silence 30s later"
    );
    assert!(coinbase_changes[1].0 >= up_ns && !coinbase_changes[1].1);
}

/// Both `LiveRuntime` and `ShadowRuntime` share `live_feed_health`'s
/// strictly-older off-chain packet guard with `monte_signal_runner`, dropping
/// delayed BBO snapshots before and after a publisher restart so they cannot
/// overwrite a fresher book.
#[test]
fn bot_drops_strictly_older_offchain_bbo_before_and_after_publisher_restart() {
    let config = mon_config("");
    let mut live = live_runtime(&config);
    assert_bot_drops_older_bbo_across_restart(&mut live);

    let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
    let mut shadow = ShadowRuntime::from_config(&config, sink, 0).unwrap();
    shadow.apply_initial_mode(Some(StrategyMode::Normal));
    assert_bot_drops_older_bbo_across_restart(&mut shadow);
}

fn assert_bot_drops_older_bbo_across_restart(runtime: &mut impl LiveLoop) {
    let coinbase = InstrumentId::from("COINBASE.MONUSD");
    let make_bbo = |ts_ns: u64, seq: u64, session: &str, bid: f64, ask: f64| {
        let packet = MarketDataPacket::new(vec![monte_engine::MarketDataUpdate::book_snapshot(
            monte_engine::BookSnapshot::new(
                ts_ns,
                coinbase.clone(),
                vec![monte_feed::FeedBookLevel::aggregate(bid, 100.0)],
                vec![monte_feed::FeedBookLevel::aggregate(ask, 100.0)],
            ),
        )]);
        let mut env = arrival(ts_ns, packet).envelope;
        env.meta.publisher_sequence = Some(seq);
        env.meta.publisher_session_id = Some(session.to_owned());
        env
    };

    let base = MON_START_NS;
    // Session s1, seq 0: 1.00 / 1.02.
    runtime.on_envelope(make_bbo(base, 0, "s1", 1.00, 1.02), base);
    assert_eq!(
        runtime.market_data().feeds[&coinbase]
            .best_bid()
            .map(|l| l.price),
        Some(1.00)
    );

    // Session s1, seq 1: delayed 60s-old BBO 0.10 / 0.12 is dropped before book mutation.
    let t1 = base + 10_000_000;
    runtime.on_envelope(make_bbo(base - 60 * SECOND, 1, "s1", 0.10, 0.12), t1);
    assert_eq!(
        runtime.market_data().feeds[&coinbase]
            .best_bid()
            .map(|l| l.price),
        Some(1.00)
    );
    assert!(!runtime.market_data().feed_is_stale(&coinbase));

    // Session s2 restart, seq 0: 1.05 / 1.07 resets baseline and clears reseeding.
    let t2 = base + 20_000_000;
    runtime.on_envelope(make_bbo(t2, 0, "s2", 1.05, 1.07), t2);
    assert_eq!(
        runtime.market_data().feeds[&coinbase]
            .best_bid()
            .map(|l| l.price),
        Some(1.05)
    );

    // Session s2, seq 1: strictly older post-restart BBO 0.20 / 0.22 is also dropped.
    let t3 = base + 30_000_000;
    runtime.on_envelope(make_bbo(base - 90 * SECOND, 1, "s2", 0.20, 0.22), t3);
    assert_eq!(
        runtime.market_data().feeds[&coinbase]
            .best_bid()
            .map(|l| l.price),
        Some(1.05)
    );
    assert!(!runtime.market_data().feed_is_stale(&coinbase));
}

#[test]
fn deferred_images_match_full_live_recovery() {
    use monte_feed::{BookSnapshot, FeedBookLevel, MarketDataUpdate};
    use monte_market_data::live_consume::recorder_image_preview;
    use monte_market_data::live_publish::{
        LiveEnvelopeMeta, LiveMarketDataUpdate, encode_envelope_payload,
    };
    let id = InstrumentId::from("BINANCE.MONUSDTP");
    let config = fair_config("", id.as_str());
    let mut reference = live_runtime(&config);
    let mut candidate = live_runtime(&config);
    let traded = MarketDataPacket::single(MarketDataUpdate::kuru2_order_book_snapshot(
        BookSnapshot::new(
            MON_START_NS - 1,
            "KURU2.MONUSDC",
            [FeedBookLevel::aggregate(0.019, 5000.0)],
            [FeedBookLevel::aggregate(0.025, 5000.0)],
        ),
    ));
    let seed = arrival(MON_START_NS, traded).envelope;
    for runtime in [&mut reference, &mut candidate] {
        runtime.on_envelope(seed.clone(), MON_START_NS).unwrap();
    }
    let mut actions = 0;
    for (i, (session, seq)) in [("a", 1), ("a", 2), ("b", 0), ("b", 1), ("b", 3), ("c", 1)]
        .into_iter()
        .enumerate()
    {
        let ts = MON_START_NS + i as u64 * 1_000_000;
        let mid = 0.02 + i as f64 * 0.001;
        let levels = |sign: f64| {
            (1..=500)
                .map(move |n| FeedBookLevel::aggregate(mid + sign * n as f64 * 0.000001, 100.0))
        };
        let image = BookSnapshot::new(ts, id.clone(), levels(-1.0), levels(1.0));
        let bytes = encode_envelope_payload(
            &LiveEnvelopeMeta::new("binance", "MONUSDTP", seq, session, ts as i64, ts as i64),
            &[LiveMarketDataUpdate::Update(Box::new(
                MarketDataUpdate::recorder_book_snapshot(image),
            ))],
            ts,
        )
        .unwrap();
        let full = parse_market_data_envelope(&bytes).unwrap().unwrap();
        let preview = recorder_image_preview(&bytes).unwrap();
        let expected = reference.on_envelope(full, ts + 1000).unwrap();
        let actual = candidate
            .process_envelope(preview, ts + 1000, Some(&bytes))
            .unwrap();
        assert_eq!(actual.len(), expected.len());
        for (a, b) in actual.iter().zip(&expected) {
            assert_eq!(a.order_intents, b.order_intents);
            assert_eq!(a.order_requests, b.order_requests);
            assert_eq!(a.action_records.len(), b.action_records.len());
            actions += a.action_records.len();
        }
        assert_eq!(candidate.settle(), reference.settle());
        let a = &candidate.runner.engine.market_data.feeds[&id];
        let b = &reference.runner.engine.market_data.feeds[&id];
        // The default depth limit trims the outer levels of this book.
        assert!(b.buy_book().levels().len() > 1);
        assert_eq!(a.buy_book().levels(), b.buy_book().levels());
        assert_eq!(a.sell_book().levels(), b.sell_book().levels());
        assert_eq!(
            candidate.runner.engine.market_data.feed_is_valid(&id),
            reference.runner.engine.market_data.feed_is_valid(&id)
        );
    }
    assert!(actions > 0, "the comparison must include orders");
}

/// A Quoter priced by a Pendle market pulls its quotes the moment that market
/// matures, though nothing arrives then and no other event is due.
#[test]
fn quotes_priced_by_a_market_are_pulled_when_it_matures() {
    let config = fair_config("", "PENDLELOB.143.PT_AAA_14JAN2027_AAAAAA");
    let mut live = live_runtime(&config);
    assert_maturity_pulls_quotes(&mut live);

    let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
    let mut shadow = ShadowRuntime::from_config(&config, sink, 0).unwrap();
    shadow.apply_initial_mode(Some(StrategyMode::Normal));
    assert_maturity_pulls_quotes(&mut shadow);
}

fn assert_maturity_pulls_quotes(runtime: &mut impl LiveLoop) {
    const MATURITY_NS: u64 = 1_799_884_800 * SECOND;
    let sent_ns = MATURITY_NS - 5 * SECOND;
    let arrivals = ["PENDLELOB.143.PT_AAA_14JAN2027_AAAAAA", "KURU2.MONUSDC"].map(|instrument| {
        let book = monte_engine::BookSnapshot::new(
            sent_ns,
            instrument,
            vec![monte_feed::FeedBookLevel::aggregate(0.98, 100_000.0)],
            vec![monte_feed::FeedBookLevel::aggregate(0.99, 100_000.0)],
        );
        arrival(sent_ns, MarketDataPacket::book_snapshot(book))
    });
    // Stop well before Kuru's own silence limit.
    let run = deliver(runtime, arrivals, MATURITY_NS + 10 * SECOND);
    assert!(
        run.open_orders_at(MATURITY_NS - 1) > 0,
        "quoting until then"
    );
    assert_eq!(run.open_orders_at(MATURITY_NS), 0, "every quote is pulled");
    assert!(
        run.actions
            .contains(&(MATURITY_NS, ActionTriggerType::FeedHoldReleased)),
        "{:?}",
        run.actions
    );
    assert!(run.stale_changes.is_empty(), "{:?}", run.stale_changes);
}
