use monte_core::{InstrumentId, Side, SignalId, TimeInForce, Timestamp};
use monte_engine::MarketDataEngine;
use monte_execution::{FillLiquidity, OrderEvent};
use monte_signals::SignalSnapshot;
use monte_strategy::{StrategyEngine, StrategyEngineOrderEventCycle};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// How long after a fill each PnL marks it. The 0s horizon is the mark
/// in effect when the fill is applied: how far on the wrong side of the mark
/// a fill already was, before the market moves.
pub(crate) const MARKOUT_HORIZONS_SECONDS: [u64; 10] = [0, 1, 2, 4, 8, 16, 32, 64, 128, 256];

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// The timer clock that scores markouts, so no packet pays for them. The live
/// loop fires it on the wall clock and only when no packet is waiting, so
/// scoring never delays one.
pub(crate) const MARKOUT_TIMER_TOKEN: usize = 0;

/// How often that timer scores. A fill is marked at the first tick at or after
/// its horizon, so this is also how late a mark can be: a tenth of the 1s
/// horizon, and less of the longer ones. Scoring a tick costs tens of
/// nanoseconds when nothing is due, so this can go lower if the 1s column
/// needs a tighter mark.
pub(crate) const MARKOUT_TIMER_INTERVAL_NS: Timestamp = NANOS_PER_SECOND / 10;

/// How late a mark may be and still be this horizon's markout: a quarter of
/// the horizon, so the drift a late mark adds stays a small part of what the
/// column means, and never less than a couple of timer ticks, so ordinary
/// jitter drops nothing. A fill the PnL mark was invalid through goes
/// uncounted past this rather than being marked at whatever the price is when
/// the mark comes back, which would put minutes of drift in the 1s column.
fn mark_tolerance_ns(horizon_ns: Timestamp) -> Timestamp {
    (horizon_ns / 4).max(2 * MARKOUT_TIMER_INTERVAL_NS)
}

/// Every fill this session marked to its instrument's PnL mark a fixed
/// time after it, summed in the quote currency at each horizon, with the fees
/// of the fills each horizon counted beside it. A fill counts
/// toward a horizon only once that much time has passed since it, and only if
/// a valid mark was there within `mark_tolerance_ns` of that point; a longer
/// horizon waits longer, so a fill the mark was briefly invalid through can
/// reach the longer horizons and not the shorter ones.
///
/// Fills queue per instrument, so an instrument whose mark is invalid only
/// ever costs its own fills: one bad feed no longer holds up, and then runs
/// the tolerance out on, fills the other instruments marked fine.
#[derive(Clone, Debug)]
pub(crate) struct FillMarkouts {
    /// Each traded instrument's PnL mark signal, which is what its fills are
    /// marked to.
    mark_signals: BTreeMap<InstrumentId, SignalId>,
    instruments: BTreeMap<InstrumentId, InstrumentMarkouts>,
    /// When a queue front next needs looking at, so a tick with nothing to do
    /// costs one compare rather than a walk of every instrument and horizon.
    /// `MAX` while nothing is pending, which is what makes the empty case
    /// fall out rather than need its own check. A value in the past means a
    /// fill is due whose mark was invalid, so the next tick retries it.
    ///
    /// Too low only costs a walk that finds nothing; too high silently stops
    /// scoring. So it is only ever lowered on a record, or recomputed in full
    /// at the end of a walk that visited every queue.
    next_due_ns: Timestamp,
}

impl Default for FillMarkouts {
    fn default() -> Self {
        Self {
            mark_signals: BTreeMap::new(),
            instruments: BTreeMap::new(),
            next_due_ns: Timestamp::MAX,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct InstrumentMarkouts {
    horizons: [MarkoutHorizon; MARKOUT_HORIZONS_SECONDS.len()],
}

#[derive(Clone, Debug, Default)]
struct MarkoutHorizon {
    /// Fills too recent to mark at this horizon, oldest first.
    pending: VecDeque<MarkoutFill>,
    fills: MarkoutTotals,
    /// `fills` split by category, indexed by `FillCategory`.
    by_category: [MarkoutTotals; FillCategory::ALL.len()],
}

impl MarkoutHorizon {
    fn count(&mut self, fill: &MarkoutFill, mark: f64) {
        self.fills.add(fill, mark);
        self.by_category[fill.category as usize].add(fill, mark);
    }

    fn give_up(&mut self, fill: &MarkoutFill) {
        self.fills.num_unmarked += 1;
        self.by_category[fill.category as usize].num_unmarked += 1;
    }
}

/// How a fill came about. Every fill has exactly one category.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FillCategory {
    /// The order was resting, and we had not sent a cancel for it when the
    /// fill reached us.
    PassiveNotCanceling,
    /// The order was resting, and the fill reached us after we sent a cancel,
    /// or a modify, for it.
    PassiveCanceling,
    /// A GTC order that crossed the book on arrival, because it was late or
    /// priced through the book.
    AggressiveGtc,
    AggressiveIoc,
    /// A GTC fill whose venue did not say whether it was passive.
    Unknown,
}

impl FillCategory {
    pub(crate) const ALL: [Self; 5] = [
        Self::PassiveNotCanceling,
        Self::PassiveCanceling,
        Self::AggressiveGtc,
        Self::AggressiveIoc,
        Self::Unknown,
    ];

    /// Whether summaries list the category even when it has no fills. Only a
    /// live venue reports unknown liquidity, so simulations never list it.
    pub(crate) fn always_listed(self) -> bool {
        self != Self::Unknown
    }

    /// The category of the fill an order event cycle applied, if any.
    pub(crate) fn of_cycle(
        cycle: &StrategyEngineOrderEventCycle,
        engine: &StrategyEngine,
    ) -> Option<Self> {
        let Some(OrderEvent::Filled {
            internal_order_id,
            liquidity,
            ..
        }) = &cycle.applied_order_event
        else {
            return None;
        };
        let order = engine.order_manager.live_order(internal_order_id)?;
        Some(Self::new(
            *liquidity,
            order.time_in_force,
            cycle.filled_while_canceling,
        ))
    }

    /// A GTC fill of unknown liquidity is not guessed to be passive: it may be
    /// a late order that took. An IOC can only take, whatever the venue says.
    fn new(liquidity: FillLiquidity, time_in_force: TimeInForce, while_canceling: bool) -> Self {
        match (time_in_force, liquidity) {
            (TimeInForce::Ioc, _) => Self::AggressiveIoc,
            (TimeInForce::Gtc, FillLiquidity::Aggressive) => Self::AggressiveGtc,
            (TimeInForce::Gtc, FillLiquidity::Unknown) => Self::Unknown,
            (TimeInForce::Gtc, FillLiquidity::Passive) => {
                if while_canceling {
                    Self::PassiveCanceling
                } else {
                    Self::PassiveNotCanceling
                }
            }
        }
    }
}

/// The fills a horizon marked, summed in the quote currency.
#[derive(Clone, Copy, Debug, Default)]
struct MarkoutTotals {
    num_fills: u64,
    /// Fills this horizon gave up on, so the total is known to be short of
    /// the fills rather than wrong about them.
    num_unmarked: u64,
    notional_quote: f64,
    markout_quote: f64,
    /// The fees of the fills in `markout_quote`, and only those: a fill's fee
    /// is counted when this horizon marks it, so a horizon that has not
    /// reached a fill yet, or gave up on it, does not carry its fee either.
    fee_quote: f64,
}

impl MarkoutTotals {
    fn add(&mut self, fill: &MarkoutFill, mark: f64) {
        self.num_fills += 1;
        self.notional_quote += fill.signed_quantity.abs() * fill.price;
        self.markout_quote += fill.signed_quantity * (mark - fill.price);
        self.fee_quote += fill.fee_quote;
    }

    fn net_bps(&self) -> Option<f64> {
        (self.num_fills > 0 && self.notional_quote > 0.0)
            .then(|| (self.markout_quote - self.fee_quote) / self.notional_quote * 10_000.0)
    }

    fn category_summary(&self) -> MarkoutCategorySummary {
        MarkoutCategorySummary {
            num_fills: self.num_fills,
            num_unmarked: self.num_unmarked,
            notional_quote: self.notional_quote,
            markout_quote: self.markout_quote,
            fee_quote: self.fee_quote,
            net_markout_bps: self.net_bps(),
        }
    }
}

/// The instrument is the key its queue hangs off, so it is not repeated here.
#[derive(Clone, Debug)]
struct MarkoutFill {
    timestamp_ns: Timestamp,
    /// Positive for a buy, so a mark above the fill price is a gain either way.
    signed_quantity: f64,
    price: f64,
    /// As the venue reported it; negative for a rebate.
    fee_quote: f64,
    category: FillCategory,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct StrategyMarkoutSnapshot {
    pub(crate) horizon_seconds: u64,
    /// Before fees. Rounded to two decimals.
    pub(crate) markout_quote: f64,
    /// The fees of the fills in `markout_quote`, negative for net rebates, so
    /// `markout_quote - fee_quote` is the markout net of fees. Rounded to two
    /// decimals. A status from a bot before fees were counted has none.
    #[serde(default)]
    pub(crate) fee_quote: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct MarkoutHorizonSummary {
    pub(crate) horizon_seconds: u64,
    pub(crate) num_fills: u64,
    pub(crate) num_unmarked: u64,
    pub(crate) notional_quote: f64,
    pub(crate) markout_quote: f64,
    pub(crate) fee_quote: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) net_markout_bps: Option<f64>,
    /// Every category, except `Unknown` when it has no fills. Their counts and
    /// sums add up to the fields above.
    pub(crate) by_category: BTreeMap<FillCategory, MarkoutCategorySummary>,
}

/// The fills of a [`MarkoutHorizonSummary`] in one category.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct MarkoutCategorySummary {
    pub(crate) num_fills: u64,
    pub(crate) num_unmarked: u64,
    pub(crate) notional_quote: f64,
    pub(crate) markout_quote: f64,
    pub(crate) fee_quote: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) net_markout_bps: Option<f64>,
}

impl FillMarkouts {
    /// Markouts marked to `engine`'s PnL marks: the strategy's
    /// `pnl_mark_signal`, or the default one. Only for the instruments its
    /// Actors trade, which is every instrument a fill can be on.
    pub(crate) fn for_engine(engine: &StrategyEngine) -> Self {
        let mark_signals = engine
            .actor_instruments()
            .filter_map(|instrument| engine.pnl_mark_signals.get_key_value(instrument))
            .map(|(instrument, signal)| (instrument.clone(), signal.clone()))
            .collect();
        Self {
            mark_signals,
            ..Self::default()
        }
    }

    pub(crate) fn mark_signals(&self) -> &BTreeMap<InstrumentId, SignalId> {
        &self.mark_signals
    }

    /// Take the fill an order event cycle applied, if any, as of `now_ns`: the
    /// wall clock the markouts are timed by, not the venue's fill timestamp.
    pub(crate) fn record_cycle(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        engine: &StrategyEngine,
        now_ns: Timestamp,
    ) {
        self.record_cycle_with_marks(cycle, engine, &engine.market_data, now_ns);
    }

    pub(crate) fn record_cycle_with_marks(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        engine: &StrategyEngine,
        marks: &impl PnlMarks,
        now_ns: Timestamp,
    ) {
        let Some(OrderEvent::Filled {
            internal_order_id,
            side,
            price,
            quantity,
            fee_quote,
            ..
        }) = &cycle.applied_order_event
        else {
            return;
        };
        if let Some(order) = engine.order_manager.live_order(internal_order_id)
            && let Some(category) = FillCategory::of_cycle(cycle, engine)
        {
            // One mark lookup per fill, so the 0s horizon is the mark the fill
            // was applied against rather than one up to a timer tick later.
            let mark = marks.pnl_mark(self.mark_signals.get(&order.instrument));
            let fill = MarkoutFill {
                timestamp_ns: now_ns,
                signed_quantity: signed_quantity(*side, *quantity),
                price: *price,
                fee_quote: *fee_quote,
                category,
            };
            self.record(order.instrument.clone(), fill, mark);
        }
    }

    #[cfg(test)]
    fn record_fill(
        &mut self,
        timestamp_ns: Timestamp,
        instrument: InstrumentId,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
        mark_at_fill: Option<f64>,
    ) {
        let fill = MarkoutFill {
            timestamp_ns,
            signed_quantity: signed_quantity(side, quantity),
            price,
            fee_quote,
            category: FillCategory::PassiveNotCanceling,
        };
        self.record(instrument, fill, mark_at_fill);
    }

    /// `mark_at_fill` scores the 0s horizon now. Without one, because the
    /// PnL mark is invalid, the fill waits for the timer like the others.
    fn record(&mut self, instrument: InstrumentId, fill: MarkoutFill, mark_at_fill: Option<f64>) {
        let timestamp_ns = fill.timestamp_ns;
        let instrument = self.instruments.entry(instrument).or_default();
        let (at_fill, later) = instrument.horizons.split_at_mut(1);
        let first_pending = match mark_at_fill {
            Some(mark) => {
                at_fill[0].count(&fill, mark);
                1
            }
            None => {
                at_fill[0].pending.push_back(fill.clone());
                0
            }
        };
        for horizon in later {
            horizon.pending.push_back(fill.clone());
        }
        // The shortest horizon still waiting is the soonest this fill is due.
        self.next_due_ns = self.next_due_ns.min(
            timestamp_ns.saturating_add(MARKOUT_HORIZONS_SECONDS[first_pending] * NANOS_PER_SECOND),
        );
    }

    /// Mark every fill whose horizon has passed by `now_ns` to the engine's
    /// current PnL marks. The `MARKOUT_TIMER_TOKEN` tick calls it, so a fill
    /// is marked to the value in effect at the first tick at or after its
    /// horizon, and no packet pays for scoring.
    pub(crate) fn mark_to_engine(&mut self, now_ns: Timestamp, engine: &StrategyEngine) {
        // Taken out for the walk, which borrows the rest mutably.
        let mark_signals = std::mem::take(&mut self.mark_signals);
        self.mark(now_ns, |instrument| {
            engine.market_data.pnl_mark(mark_signals.get(instrument))
        });
        self.mark_signals = mark_signals;
    }

    /// Before processing an event at `event_ns` in replay, score every horizon
    /// due strictly before `event_ns` using the mark currently in effect and
    /// the horizon's own time as "now". If the mark is currently invalid, drop
    /// fills whose tolerance already elapsed before `event_ns` and keep the
    /// rest pending so an update at `event_ns` can still recover them.
    pub(crate) fn mark_before(&mut self, event_ns: Timestamp, marks: &impl PnlMarks) {
        if event_ns <= self.next_due_ns {
            return;
        }
        let mark_signals = std::mem::take(&mut self.mark_signals);
        self.mark_before_with(event_ns, |instrument| {
            marks.pnl_mark(mark_signals.get(instrument))
        });
        self.mark_signals = mark_signals;
    }

    fn mark_before_with(
        &mut self,
        event_ns: Timestamp,
        markout_mark: impl Fn(&InstrumentId) -> Option<f64>,
    ) {
        if event_ns <= self.next_due_ns {
            return;
        }
        let mut next_due_ns = Timestamp::MAX;
        for (instrument, markouts) in &mut self.instruments {
            let mut mark = None;
            for (seconds, horizon) in MARKOUT_HORIZONS_SECONDS.iter().zip(&mut markouts.horizons) {
                let horizon_ns = seconds * NANOS_PER_SECOND;
                let tolerance_ns = mark_tolerance_ns(horizon_ns);
                while let Some(fill) = horizon.pending.front() {
                    let due_ns = fill.timestamp_ns.saturating_add(horizon_ns);
                    if event_ns <= due_ns {
                        break;
                    }
                    let current = *mark.get_or_insert_with(|| markout_mark(instrument));
                    if let Some(mark) = current {
                        let fill = horizon.pending.pop_front().unwrap();
                        horizon.count(&fill, mark);
                    } else if event_ns > due_ns.saturating_add(tolerance_ns) {
                        let fill = horizon.pending.pop_front().unwrap();
                        horizon.give_up(&fill);
                    } else {
                        break;
                    }
                }
                if let Some(fill) = horizon.pending.front() {
                    next_due_ns = next_due_ns.min(fill.timestamp_ns.saturating_add(horizon_ns));
                }
            }
        }
        self.next_due_ns = next_due_ns;
    }

    /// After an event at `now_ns` updates `market_data`, retry any fill whose
    /// horizon was strictly before `now_ns` and was waiting on an invalid mark.
    /// Fills due at exactly `now_ns` wait so any other event at `now_ns` is
    /// included too.
    pub(crate) fn mark_overdue_after_update(&mut self, now_ns: Timestamp, marks: &impl PnlMarks) {
        if now_ns <= self.next_due_ns {
            return;
        }
        let mark_signals = std::mem::take(&mut self.mark_signals);
        self.mark_overdue_with(now_ns, |instrument| {
            marks.pnl_mark(mark_signals.get(instrument))
        });
        self.mark_signals = mark_signals;
    }

    fn mark_overdue_with(
        &mut self,
        now_ns: Timestamp,
        markout_mark: impl Fn(&InstrumentId) -> Option<f64>,
    ) {
        if now_ns <= self.next_due_ns {
            return;
        }
        let mut next_due_ns = Timestamp::MAX;
        for (instrument, markouts) in &mut self.instruments {
            let mut mark = None;
            for (seconds, horizon) in MARKOUT_HORIZONS_SECONDS.iter().zip(&mut markouts.horizons) {
                let horizon_ns = seconds * NANOS_PER_SECOND;
                let tolerance_ns = mark_tolerance_ns(horizon_ns);
                while let Some(fill) = horizon.pending.front() {
                    let due_ns = fill.timestamp_ns.saturating_add(horizon_ns);
                    if now_ns <= due_ns {
                        break;
                    }
                    if now_ns > due_ns.saturating_add(tolerance_ns) {
                        let fill = horizon.pending.pop_front().unwrap();
                        horizon.give_up(&fill);
                        continue;
                    }
                    let Some(mark) = *mark.get_or_insert_with(|| markout_mark(instrument)) else {
                        break;
                    };
                    let fill = horizon.pending.pop_front().unwrap();
                    horizon.count(&fill, mark);
                }
                if let Some(fill) = horizon.pending.front() {
                    next_due_ns = next_due_ns.min(fill.timestamp_ns.saturating_add(horizon_ns));
                }
            }
        }
        self.next_due_ns = next_due_ns;
    }

    /// At the end of a simulation (`end_ns`), score every horizon due at or
    /// before `end_ns` against the final mark, and count any remaining pending
    /// fills (past `end_ns` or still lacking a valid mark) as unmarked.
    pub(crate) fn finish_at(&mut self, end_ns: Timestamp, marks: &impl PnlMarks) {
        let mark_signals = std::mem::take(&mut self.mark_signals);
        self.finish_at_with(end_ns, |instrument| {
            marks.pnl_mark(mark_signals.get(instrument))
        });
        self.mark_signals = mark_signals;
    }

    fn finish_at_with(
        &mut self,
        end_ns: Timestamp,
        markout_mark: impl Fn(&InstrumentId) -> Option<f64>,
    ) {
        self.mark_before_with(end_ns, &markout_mark);
        for (instrument, markouts) in &mut self.instruments {
            let mut mark = None;
            for (seconds, horizon) in MARKOUT_HORIZONS_SECONDS.iter().zip(&mut markouts.horizons) {
                let horizon_ns = seconds * NANOS_PER_SECOND;
                let tolerance_ns = mark_tolerance_ns(horizon_ns);
                while let Some(fill) = horizon.pending.pop_front() {
                    let due_ns = fill.timestamp_ns.saturating_add(horizon_ns);
                    if due_ns <= end_ns
                        && end_ns <= due_ns.saturating_add(tolerance_ns)
                        && let Some(mark) = *mark.get_or_insert_with(|| markout_mark(instrument))
                    {
                        horizon.count(&fill, mark);
                    } else {
                        horizon.give_up(&fill);
                    }
                }
            }
        }
        self.next_due_ns = Timestamp::MAX;
    }

    pub(crate) fn per_instrument_summaries(
        &self,
    ) -> BTreeMap<InstrumentId, Vec<MarkoutHorizonSummary>> {
        let instruments: BTreeSet<&InstrumentId> = self
            .mark_signals
            .keys()
            .chain(self.instruments.keys())
            .collect();
        let mut out = BTreeMap::new();
        for instrument in instruments {
            let empty = InstrumentMarkouts::default();
            let markouts = self.instruments.get(instrument).unwrap_or(&empty);
            let horizons = MARKOUT_HORIZONS_SECONDS
                .iter()
                .zip(&markouts.horizons)
                .map(|(&horizon_seconds, horizon)| {
                    let fills = &horizon.fills;
                    MarkoutHorizonSummary {
                        horizon_seconds,
                        num_fills: fills.num_fills,
                        num_unmarked: fills.num_unmarked,
                        notional_quote: fills.notional_quote,
                        markout_quote: fills.markout_quote,
                        fee_quote: fills.fee_quote,
                        net_markout_bps: fills.net_bps(),
                        by_category: FillCategory::ALL
                            .into_iter()
                            .zip(&horizon.by_category)
                            .filter(|(category, fills)| {
                                category.always_listed() || fills.num_fills + fills.num_unmarked > 0
                            })
                            .map(|(category, fills)| (category, fills.category_summary()))
                            .collect(),
                    }
                })
                .collect();
            out.insert(instrument.clone(), horizons);
        }
        out
    }

    /// A fill whose mark is invalid waits, holding the fills behind it on the
    /// same instrument, until the mark is valid again or `mark_tolerance_ns`
    /// runs out, whichever comes first. Giving up bounds the drift a late
    /// mark can add; queueing per instrument keeps one instrument's invalid
    /// mark off the others.
    ///
    /// The mark is read once per instrument that has a fill due, not once per
    /// fill, so draining a backlog costs one lookup rather than one each.
    fn mark(&mut self, now_ns: Timestamp, markout_mark: impl Fn(&InstrumentId) -> Option<f64>) {
        if now_ns < self.next_due_ns {
            return;
        }
        let mut next_due_ns = Timestamp::MAX;
        for (instrument, markouts) in &mut self.instruments {
            let mut mark = None;
            for (seconds, horizon) in MARKOUT_HORIZONS_SECONDS.iter().zip(&mut markouts.horizons) {
                let horizon_ns = seconds * NANOS_PER_SECOND;
                let tolerance_ns = mark_tolerance_ns(horizon_ns);
                while let Some(fill) = horizon.pending.front() {
                    let due_ns = fill.timestamp_ns.saturating_add(horizon_ns);
                    if now_ns < due_ns {
                        break;
                    }
                    if now_ns > due_ns.saturating_add(tolerance_ns) {
                        let fill = horizon.pending.pop_front().unwrap();
                        horizon.give_up(&fill);
                        continue;
                    }
                    let Some(mark) = *mark.get_or_insert_with(|| markout_mark(instrument)) else {
                        break;
                    };
                    let fill = horizon.pending.pop_front().unwrap();
                    horizon.count(&fill, mark);
                }
                // Whatever the loop stopped on is when this horizon next has
                // work: a fill not due yet, or one due whose mark was
                // invalid, which leaves a past time here so the next tick
                // retries it. An empty queue contributes nothing, so a fully
                // drained `FillMarkouts` goes back to `MAX`.
                if let Some(fill) = horizon.pending.front() {
                    next_due_ns = next_due_ns.min(fill.timestamp_ns.saturating_add(horizon_ns));
                }
            }
        }
        self.next_due_ns = next_due_ns;
    }

    /// Fills no horizon could mark in time, for a caller reporting coverage.
    #[cfg(test)]
    fn unmarked_fills(&self) -> Vec<u64> {
        self.fold_horizons(0, |total, horizon| total + horizon.fills.num_unmarked)
    }

    /// `f` over every instrument's horizon, one total per horizon.
    fn fold_horizons<T: Copy>(&self, initial: T, f: impl Fn(T, &MarkoutHorizon) -> T) -> Vec<T> {
        let mut totals = vec![initial; MARKOUT_HORIZONS_SECONDS.len()];
        for markouts in self.instruments.values() {
            for (total, horizon) in totals.iter_mut().zip(&markouts.horizons) {
                *total = f(*total, horizon);
            }
        }
        totals
    }

    pub(crate) fn snapshots(&self) -> Vec<StrategyMarkoutSnapshot> {
        let quotes = self.fold_horizons(0.0, |total, horizon| total + horizon.fills.markout_quote);
        let fees = self.fold_horizons(0.0, |total, horizon| total + horizon.fills.fee_quote);
        MARKOUT_HORIZONS_SECONDS
            .iter()
            .zip(quotes)
            .zip(fees)
            .map(
                |((seconds, markout_quote), fee_quote)| StrategyMarkoutSnapshot {
                    horizon_seconds: *seconds,
                    markout_quote: round_to_cents(markout_quote),
                    fee_quote: round_to_cents(fee_quote),
                },
            )
            .collect()
    }
}

/// Where PnL marks are read: the signals as they are now, or as a batch case
/// last saw them.
pub(crate) trait PnlMarks {
    fn snapshot(&self, signal: &SignalId) -> Option<SignalSnapshot>;

    /// The mark signal's value, if valid.
    fn pnl_mark(&self, signal: Option<&SignalId>) -> Option<f64> {
        let snapshot = self.snapshot(signal?)?;
        snapshot.is_valid.then(|| snapshot.value.as_f64()).flatten()
    }
}

impl PnlMarks for MarketDataEngine {
    fn snapshot(&self, signal: &SignalId) -> Option<SignalSnapshot> {
        self.signal_snapshot(signal)
    }
}

impl PnlMarks for BTreeMap<SignalId, SignalSnapshot> {
    fn snapshot(&self, signal: &SignalId) -> Option<SignalSnapshot> {
        self.get(signal).cloned()
    }
}

/// Positive for a buy.
fn signed_quantity(side: Side, quantity: f64) -> f64 {
    match side {
        Side::Buy => quantity,
        Side::Sell => -quantity,
    }
}

/// Adding zero turns a `-0.0` from a small loss into `0.0`.
fn round_to_cents(value: f64) -> f64 {
    (value * 100.0).round() / 100.0 + 0.0
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Timestamp = NANOS_PER_SECOND;

    fn quotes(markouts: &FillMarkouts) -> Vec<f64> {
        markouts
            .snapshots()
            .into_iter()
            .map(|snapshot| snapshot.markout_quote)
            .collect()
    }

    fn fees(markouts: &FillMarkouts) -> Vec<f64> {
        markouts
            .snapshots()
            .into_iter()
            .map(|snapshot| snapshot.fee_quote)
            .collect()
    }

    /// Score the way the timer does: every tick from `from_ns` through
    /// `to_ns`, rather than once at a time of the test's choosing, so a
    /// horizon is never judged against a scorer that was not running.
    fn tick_through(
        markouts: &mut FillMarkouts,
        from_ns: Timestamp,
        to_ns: Timestamp,
        mark: impl Fn(&InstrumentId) -> Option<f64> + Copy,
    ) {
        let mut now_ns = from_ns;
        while now_ns <= to_ns {
            markouts.mark(now_ns, mark);
            now_ns += MARKOUT_TIMER_INTERVAL_NS;
        }
    }

    /// Two Quoters valued by `Midpoint:ref`, holding OKX without trading it.
    fn engine(pnl_mark_signal: serde_json::Value) -> StrategyEngine {
        let quoter = |id: &str, instrument: &str| {
            serde_json::json!({
                "id": id, "type": "Quoter", "instrument": instrument,
                "valuation": "Midpoint:ref", "quantity": 1,
                "iterations_widen": 1, "iterations_max": 2, "baseline_edge_bps": 2,
                "prop_skew_entry": 0, "prop_skew_exit": 0, "prop_maintain": 0
            })
        };
        let feeds = [
            "KURU2.MONUSDC",
            "KURU1.MONUSDC",
            "COINBASE.MONUSD",
            "OKX.MONUSDT",
        ];
        let mut config = serde_json::json!({
            "actors": [quoter("Quoter:a", "KURU2.MONUSDC"), quoter("Quoter:b", "KURU1.MONUSDC")],
            "signals": [
                {"id": "Midpoint:ref", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "Midpoint:kuru1", "type": "Midpoint", "instrument": "KURU1.MONUSDC"}
            ],
            "feeds": feeds.map(|instrument| serde_json::json!({"instrument": instrument})),
            "pnl_monitor_params": {"drawdown_reduce": 100, "drawdown_shutdown": 200}
        });
        if !pnl_mark_signal.is_null() {
            config["pnl_mark_signal"] = pnl_mark_signal;
        }
        let mut options = monte_strategy::RuntimeBuildOptions::new(0.01);
        options.starting_positions = BTreeMap::from([("OKX.MONUSDT".into(), 1.0)]);
        StrategyEngine::from_config(
            &monte_config::StrategyConfig::from_json(&config.to_string()).unwrap(),
            &options,
            &monte_signals::SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    /// Markouts follow the PnL mark, wherever it is read from, and only for
    /// the instruments a fill can be on.
    #[test]
    fn fills_are_marked_to_the_pnl_mark_of_each_traded_instrument() {
        for (pnl_mark_signal, kuru1, kuru2) in [
            (
                serde_json::Value::Null,
                "Microprice:pnl_mark_KURU1_MONUSDC",
                "Microprice:pnl_mark_KURU2_MONUSDC",
            ),
            (
                serde_json::json!("Midpoint:ref"),
                "Midpoint:ref",
                "Midpoint:ref",
            ),
            (
                serde_json::json!({
                    "KURU1.MONUSDC": "Midpoint:kuru1",
                    "KURU2.MONUSDC": "Midpoint:ref",
                    "OKX.MONUSDT": "Midpoint:ref"
                }),
                "Midpoint:kuru1",
                "Midpoint:ref",
            ),
        ] {
            assert_eq!(
                FillMarkouts::for_engine(&engine(pnl_mark_signal)).mark_signals(),
                &BTreeMap::from([
                    ("KURU1.MONUSDC".into(), SignalId::from(kuru1)),
                    ("KURU2.MONUSDC".into(), SignalId::from(kuru2)),
                ])
            );
        }
    }

    #[test]
    fn a_fill_counts_toward_each_horizon_once_that_much_time_has_passed() {
        let instrument = InstrumentId::from("KURU1.MONUSDC");
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(
            10 * SECOND,
            instrument.clone(),
            Side::Buy,
            2.0,
            100.0,
            0.0,
            None,
        );
        markouts.record_fill(10 * SECOND, instrument, Side::Sell, 2.5, 10.0, 0.0, None);

        // Buy 100 at 2 and sell 10 at 2.5, marked at 3: 100 - 5. The 0s
        // horizon is due at once.
        tick_through(&mut markouts, 10 * SECOND, 11 * SECOND - 1, |_| Some(3.0));
        assert_eq!(
            quotes(&markouts),
            [95.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );

        tick_through(&mut markouts, 11 * SECOND, 11 * SECOND, |_| Some(3.0));
        assert_eq!(
            quotes(&markouts),
            [95.0, 95.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );

        // Already marked at 1s, so the new mark only reaches 2s and 4s.
        tick_through(&mut markouts, 11 * SECOND, 14 * SECOND, |_| Some(1.0));
        assert_eq!(
            quotes(&markouts),
            [95.0, 95.0, -85.0, -85.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );

        // The buy is flat at 2; the sell at 2.5 gains 5.
        tick_through(&mut markouts, 14 * SECOND, 266 * SECOND, |_| Some(2.0));
        assert_eq!(
            quotes(&markouts),
            [95.0, 95.0, -85.0, -85.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0]
        );
        assert_eq!(markouts.unmarked_fills(), [0; 10], "every horizon marked");
    }

    /// With the mark in hand when the fill is recorded, the 0s horizon
    /// scores then and there, and the timer has only the later horizons.
    #[test]
    fn a_fill_recorded_with_its_mark_scores_the_0s_horizon_at_once() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(
            5 * SECOND,
            "KURU2.WETHUSDC".into(),
            Side::Sell,
            2.0,
            10.0,
            0.0,
            Some(2.1),
        );
        assert_eq!(
            quotes(&markouts),
            [-1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );
        assert_eq!(markouts.next_due_ns, 6 * SECOND, "the 1s horizon is next");

        tick_through(&mut markouts, 5 * SECOND, 261 * SECOND, |_| Some(1.9));
        assert_eq!(
            quotes(&markouts),
            [-1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0]
        );
        assert_eq!(markouts.unmarked_fills(), [0; 10]);
    }

    #[test]
    fn each_fill_has_one_category() {
        use FillCategory::{AggressiveGtc, AggressiveIoc, PassiveCanceling, PassiveNotCanceling};
        use FillLiquidity::{Aggressive, Passive, Unknown};
        use TimeInForce::{Gtc, Ioc};
        for (liquidity, time_in_force, not_canceling, canceling) in [
            (Passive, Gtc, PassiveNotCanceling, PassiveCanceling),
            (Unknown, Gtc, FillCategory::Unknown, FillCategory::Unknown),
            // A cancel sent before the order arrived does not change why it took.
            (Aggressive, Gtc, AggressiveGtc, AggressiveGtc),
            (Aggressive, Ioc, AggressiveIoc, AggressiveIoc),
            (Unknown, Ioc, AggressiveIoc, AggressiveIoc),
        ] {
            assert_eq!(
                FillCategory::new(liquidity, time_in_force, false),
                not_canceling
            );
            assert_eq!(FillCategory::new(liquidity, time_in_force, true), canceling);
        }
        for (index, category) in FillCategory::ALL.into_iter().enumerate() {
            assert_eq!(category as usize, index);
        }
    }

    /// Each category totals its own fills at the same marks as the horizon, and
    /// counts the ones the horizon never marked.
    #[test]
    fn each_horizon_is_split_by_fill_category() {
        let mut markouts = FillMarkouts::default();
        for (category, price, fee_quote) in [
            (FillCategory::PassiveNotCanceling, 2.0, 0.1),
            (FillCategory::PassiveCanceling, 2.5, 0.2),
            (FillCategory::AggressiveIoc, 4.0, 0.4),
        ] {
            let fill = MarkoutFill {
                timestamp_ns: 0,
                signed_quantity: 10.0,
                price,
                fee_quote,
                category,
            };
            markouts.record("A".into(), fill, Some(2.0));
        }
        // The simulation ends before the 128s and 256s horizons.
        tick_through(&mut markouts, 0, 100 * SECOND, |_| Some(2.0));
        markouts.finish_at_with(100 * SECOND, |_| Some(2.0));

        let summaries = markouts.per_instrument_summaries();
        for row in &summaries[&InstrumentId::from("A")] {
            let marked = row.horizon_seconds <= 64;
            let counts = |fills: u64| if marked { (fills, 0) } else { (0, fills) };
            assert_eq!((row.num_fills, row.num_unmarked), counts(3));
            for (category, fills, notional, markout, fee, bps) in [
                (
                    FillCategory::PassiveNotCanceling,
                    1,
                    20.0,
                    0.0,
                    0.1,
                    Some(-50.0),
                ),
                (
                    FillCategory::PassiveCanceling,
                    1,
                    25.0,
                    -5.0,
                    0.2,
                    Some(-2_080.0),
                ),
                (FillCategory::AggressiveGtc, 0, 0.0, 0.0, 0.0, None),
                (
                    FillCategory::AggressiveIoc,
                    1,
                    40.0,
                    -20.0,
                    0.4,
                    Some(-5_100.0),
                ),
            ] {
                let part = &row.by_category[&category];
                assert_eq!((part.num_fills, part.num_unmarked), counts(fills));
                let expected = if marked {
                    (notional, markout, fee)
                } else {
                    (0.0, 0.0, 0.0)
                };
                assert_eq!(
                    (part.notional_quote, part.markout_quote, part.fee_quote),
                    expected
                );
                assert_eq!(part.net_markout_bps.map(f64::round), bps.filter(|_| marked));
            }
            assert!(!row.by_category.contains_key(&FillCategory::Unknown));
        }
    }

    /// `unknown` is listed once it has a fill, even at a horizon that never
    /// marked it, and still adds up to the totals.
    #[test]
    fn fills_of_unknown_liquidity_are_listed_only_when_there_are_some() {
        let mut markouts = FillMarkouts::default();
        for category in [FillCategory::PassiveNotCanceling, FillCategory::Unknown] {
            let fill = MarkoutFill {
                timestamp_ns: 0,
                signed_quantity: 10.0,
                price: 2.5,
                fee_quote: 0.2,
                category,
            };
            markouts.record("A".into(), fill, Some(2.0));
        }
        markouts.finish_at_with(0, |_| Some(2.0));

        let summaries = markouts.per_instrument_summaries();
        for row in &summaries[&InstrumentId::from("A")] {
            let marked = row.horizon_seconds == 0;
            let unknown = &row.by_category[&FillCategory::Unknown];
            let expected = if marked { (1, 0) } else { (0, 1) };
            assert_eq!((unknown.num_fills, unknown.num_unmarked), expected);
            let parts = || row.by_category.values();
            assert_eq!(parts().count(), FillCategory::ALL.len());
            assert_eq!(
                parts().map(|part| part.num_fills).sum::<u64>(),
                row.num_fills
            );
            assert_eq!(
                parts().map(|part| part.num_unmarked).sum::<u64>(),
                row.num_unmarked
            );
            assert_eq!(
                parts().map(|part| part.markout_quote).sum::<f64>(),
                row.markout_quote
            );
        }
    }

    #[test]
    fn each_fill_is_marked_to_its_own_instrument() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "A".into(), Side::Buy, 1.0, 1.0, 0.0, Some(1.5));
        markouts.record_fill(0, "B".into(), Side::Buy, 1.0, 1.0, 0.0, Some(0.75));

        markouts.mark(SECOND, |instrument| {
            Some(if instrument.as_str() == "A" {
                1.5
            } else {
                0.75
            })
        });
        assert_eq!(
            quotes(&markouts),
            [0.25, 0.25, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );
    }

    /// The gate that skips a tick with nothing due has to reopen, or scoring
    /// stops with nothing to show for it. `MAX` while nothing is pending, the
    /// soonest horizon once a fill lands, and back to `MAX` when all drain.
    #[test]
    fn the_next_due_gate_reopens_for_a_later_fill() {
        let mut markouts = FillMarkouts::default();
        assert_eq!(markouts.next_due_ns, Timestamp::MAX, "nothing pending");

        markouts.record_fill(
            0,
            "KURU1.MONUSDC".into(),
            Side::Buy,
            2.0,
            100.0,
            0.0,
            Some(2.5),
        );
        assert_eq!(markouts.next_due_ns, SECOND, "the 1s horizon is due first");

        // Drain every horizon: 100 * (2.5 - 2) at each.
        tick_through(&mut markouts, 0, 257 * SECOND, |_| Some(2.5));
        assert_eq!(quotes(&markouts), [50.0; 10]);
        assert_eq!(markouts.next_due_ns, Timestamp::MAX, "all drained");

        // A fill recorded long after that still scores.
        markouts.record_fill(
            300 * SECOND,
            "KURU1.MONUSDC".into(),
            Side::Buy,
            2.0,
            100.0,
            0.0,
            Some(2.5),
        );
        assert_eq!(markouts.next_due_ns, 301 * SECOND);
        tick_through(&mut markouts, 300 * SECOND, 301 * SECOND, |_| Some(2.5));
        assert_eq!(quotes(&markouts)[1], 100.0, "the later fill scored too");
    }

    /// A due fill whose mark is invalid leaves the gate open, so the next
    /// tick retries it rather than skipping until something else lands.
    #[test]
    fn an_invalid_mark_leaves_the_next_due_gate_open() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "KURU1.MONUSDC".into(), Side::Buy, 2.0, 100.0, 0.0, None);

        tick_through(&mut markouts, 0, SECOND, |_| None);
        assert!(
            markouts.next_due_ns <= SECOND,
            "a due but unmarked fill keeps the gate open, got {}",
            markouts.next_due_ns
        );

        // The retry marks it, still inside the 1s tolerance.
        tick_through(&mut markouts, SECOND, SECOND + SECOND / 10, |_| Some(2.5));
        assert_eq!(quotes(&markouts)[1], 50.0);
    }

    /// Each horizon carries the fees of exactly the fills it has marked, so
    /// `markout_quote - fee_quote` is net of fees at every horizon even while
    /// the longer ones have yet to reach a fill. A rebate counts negative.
    #[test]
    fn each_horizon_counts_the_fees_of_the_fills_it_marked() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "A".into(), Side::Buy, 2.0, 100.0, 0.3, Some(2.5));
        markouts.record_fill(0, "A".into(), Side::Sell, 2.5, 10.0, -0.05, Some(2.5));
        assert_eq!(
            fees(&markouts),
            [0.25, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );

        tick_through(&mut markouts, 0, 2 * SECOND, |_| Some(2.5));
        assert_eq!(
            fees(&markouts),
            [0.25, 0.25, 0.25, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );
        assert_eq!(
            quotes(&markouts),
            [50.0, 50.0, 50.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );

        tick_through(&mut markouts, 2 * SECOND, 257 * SECOND, |_| Some(2.5));
        assert_eq!(fees(&markouts), [0.25; 10]);
    }

    /// A horizon that gives up on a fill leaves its fee out too, so the
    /// fees never describe fills the markout does not.
    #[test]
    fn a_fill_a_horizon_gave_up_on_brings_no_fee_to_it() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "A".into(), Side::Buy, 2.0, 100.0, 0.4, None);

        tick_through(&mut markouts, 0, 3 * SECOND - 1, |_| None);
        tick_through(&mut markouts, 3 * SECOND, 257 * SECOND, |_| Some(2.5));
        assert_eq!(markouts.unmarked_fills(), [1, 1, 1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(
            fees(&markouts),
            [0.0, 0.0, 0.0, 0.4, 0.4, 0.4, 0.4, 0.4, 0.4, 0.4]
        );
    }

    #[test]
    fn markouts_are_rounded_to_cents() {
        assert_eq!(round_to_cents(1.23456), 1.23);
        assert_eq!(round_to_cents(-1.235001), -1.24);
        assert!(round_to_cents(-0.001).is_sign_positive());
    }

    /// A fill the PnL mark was invalid through goes uncounted at the horizons
    /// whose tolerance ran out, rather than being marked at whatever the
    /// price is when the mark comes back. The longer horizons wait longer, so
    /// they still count it.
    #[test]
    fn a_fill_the_mark_was_invalid_through_goes_uncounted_not_marked_late() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "KURU1.MONUSDC".into(), Side::Buy, 2.0, 100.0, 0.0, None);

        // The mark is invalid for the first three seconds, so the 0s, 1s and
        // 2s tolerances run out while it is gone.
        tick_through(&mut markouts, 0, 3 * SECOND - 1, |_| None);
        assert_eq!(quotes(&markouts), [0.0; 10]);

        // It comes back at 2.5, in time for 4s and longer: 100 * (2.5 - 2).
        tick_through(&mut markouts, 3 * SECOND, 257 * SECOND, |_| Some(2.5));
        assert_eq!(
            quotes(&markouts),
            [0.0, 0.0, 0.0, 50.0, 50.0, 50.0, 50.0, 50.0, 50.0, 50.0],
            "the 0s, 1s and 2s columns are short a fill, not wrong about one"
        );
        assert_eq!(markouts.unmarked_fills(), [1, 1, 1, 0, 0, 0, 0, 0, 0, 0]);
    }

    /// An instrument whose mark never comes costs only its own fills: the
    /// fills behind it on other instruments mark normally rather than waiting
    /// on it and running their own tolerance out.
    #[test]
    fn an_unmarkable_instrument_does_not_cost_the_others_their_fills() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "KURU1.MONUSDC".into(), Side::Buy, 2.0, 100.0, 0.0, None);
        markouts.record_fill(0, "CRYSTAL.MONUSDC".into(), Side::Buy, 1.0, 10.0, 0.0, None);
        let only_crystal_marks =
            |instrument: &InstrumentId| (instrument.as_str() == "CRYSTAL.MONUSDC").then_some(1.5);

        // The CRYSTAL fill marks at its own 1s horizon: 10 * (1.5 - 1). The
        // KURU fill never marks and is given up on once its tolerance runs
        // out, without ever having held the CRYSTAL fill up.
        tick_through(&mut markouts, 0, 2 * SECOND, only_crystal_marks);
        assert_eq!(quotes(&markouts)[1], 5.0, "the good instrument marked");
        assert_eq!(
            markouts.unmarked_fills()[1],
            1,
            "only the unmarkable instrument's fill went uncounted"
        );

        // A later CRYSTAL fill still marks, so nothing is wedged.
        markouts.record_fill(
            3 * SECOND,
            "CRYSTAL.MONUSDC".into(),
            Side::Buy,
            1.0,
            10.0,
            0.0,
            None,
        );
        tick_through(&mut markouts, 3 * SECOND, 5 * SECOND, only_crystal_marks);
        assert_eq!(quotes(&markouts)[1], 10.0);
        assert_eq!(markouts.unmarked_fills()[1], 1, "no new fill was given up");
    }

    #[test]
    fn quiet_market_scores_every_horizon_with_mark_before_gap() {
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(
            10 * SECOND,
            instrument.clone(),
            Side::Buy,
            2.0,
            10.0,
            0.01,
            Some(2.1),
        );
        // No event for 290 seconds; next event arrives at 300s.
        markouts.mark_before_with(300 * SECOND, |_| Some(2.1));
        markouts.finish_at_with(300 * SECOND, |_| Some(2.5));

        let summary = &markouts.per_instrument_summaries()[&instrument];
        for h in summary {
            assert_eq!(h.num_fills, 1, "horizon {}s", h.horizon_seconds);
            assert_eq!(h.num_unmarked, 0, "horizon {}s", h.horizon_seconds);
            assert!((h.markout_quote - 1.0).abs() < 1e-12);
            assert!((h.fee_quote - 0.01).abs() < 1e-12);
            assert!((h.notional_quote - 20.0).abs() < 1e-12);
        }
    }

    #[test]
    fn exact_tie_uses_update_at_horizon_while_one_ns_later_uses_prior_mark() {
        let instrument = InstrumentId::from("KURU2.MONUSDC");

        // Exact tie: update stamped at 11s is used for the 1s horizon.
        let mut tie = FillMarkouts::default();
        tie.record_fill(
            10 * SECOND,
            instrument.clone(),
            Side::Buy,
            2.0,
            10.0,
            0.0,
            Some(2.0),
        );
        tie.mark_before_with(11 * SECOND, |_| Some(2.0));
        // Update at 11s changes mark from 2.0 to 2.5.
        tie.mark_overdue_with(11 * SECOND, |_| Some(2.5));
        tie.mark_before_with(11 * SECOND + 1, |_| Some(2.5));
        let tie_1s = &tie.per_instrument_summaries()[&instrument][1];
        assert_eq!(tie_1s.num_fills, 1);
        assert!((tie_1s.markout_quote - 5.0).abs() < 1e-12);

        // 1 ns later: update stamped at 11s + 1ns is NOT used for the 1s horizon.
        let mut late = FillMarkouts::default();
        late.record_fill(
            10 * SECOND,
            instrument.clone(),
            Side::Buy,
            2.0,
            10.0,
            0.0,
            Some(2.0),
        );
        late.mark_before_with(11 * SECOND + 1, |_| Some(2.0));
        late.mark_overdue_with(11 * SECOND + 1, |_| Some(2.5));
        let late_1s = &late.per_instrument_summaries()[&instrument][1];
        assert_eq!(late_1s.num_fills, 1);
        assert!((late_1s.markout_quote - 0.0).abs() < 1e-12);
    }

    #[test]
    fn invalid_mark_recovers_within_tolerance_and_is_unmarked_after_tolerance() {
        let instrument = InstrumentId::from("KURU2.MONUSDC");

        // 1s horizon tolerance is 250ms (due 11s, deadline 11.25s).
        // Recovers at 11.20s -> scored.
        let mut recovered = FillMarkouts::default();
        recovered.record_fill(
            10 * SECOND,
            instrument.clone(),
            Side::Buy,
            2.0,
            10.0,
            0.0,
            Some(2.0),
        );
        let recover_ts = 11 * SECOND + 200_000_000;
        recovered.mark_before_with(recover_ts, |_| None);
        recovered.mark_overdue_with(recover_ts, |_| Some(2.4));
        let h1 = &recovered.per_instrument_summaries()[&instrument][1];
        assert_eq!(h1.num_fills, 1);
        assert_eq!(h1.num_unmarked, 0);
        assert!((h1.markout_quote - 4.0).abs() < 1e-12);

        // Recovers at 11.30s (past 250ms tolerance) -> unmarked at 1s, still scored at 2s.
        let mut expired = FillMarkouts::default();
        expired.record_fill(
            10 * SECOND,
            instrument.clone(),
            Side::Buy,
            2.0,
            10.0,
            0.0,
            Some(2.0),
        );
        let late_ts = 11 * SECOND + 300_000_000;
        expired.mark_before_with(late_ts, |_| None);
        expired.mark_overdue_with(late_ts, |_| Some(2.4));
        expired.finish_at_with(12 * SECOND, |_| Some(2.4));
        let summary = &expired.per_instrument_summaries()[&instrument];
        assert_eq!(summary[1].num_fills, 0);
        assert_eq!(summary[1].num_unmarked, 1);
        assert_eq!(summary[1].net_markout_bps, None);
        assert_eq!(summary[2].num_fills, 1);
        assert_eq!(summary[2].num_unmarked, 0);
        assert!((summary[2].markout_quote - 4.0).abs() < 1e-12);
    }

    #[test]
    fn end_of_run_scores_exact_end_horizon_and_unmarks_past_end() {
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        let mut markouts = FillMarkouts::default();
        // Fill at 10s, end at 18s -> 0, 1, 2, 4, 8s (exactly at 18s) scored; 16s (26s > 18s) and longer unmarked.
        markouts.record_fill(
            10 * SECOND,
            instrument.clone(),
            Side::Buy,
            2.0,
            10.0,
            0.02,
            Some(2.0),
        );
        markouts.finish_at_with(18 * SECOND, |_| Some(2.3));
        let summary = &markouts.per_instrument_summaries()[&instrument];
        for h in summary.iter().take(5) {
            assert_eq!(h.num_fills, 1, "horizon {}s", h.horizon_seconds);
            assert_eq!(h.num_unmarked, 0);
        }
        assert!(
            (summary[4].markout_quote - 3.0).abs() < 1e-12,
            "8s exact at end_ns"
        );
        for h in &summary[5..] {
            assert_eq!(h.num_fills, 0, "{}s past end_ns", h.horizon_seconds);
            assert_eq!(h.num_unmarked, 1);
            assert_eq!(h.fee_quote, 0.0);
            assert_eq!(h.notional_quote, 0.0);
            assert_eq!(h.net_markout_bps, None);
        }
    }

    /// Fills in a run's last 256s reach only the horizons that fit before its
    /// end. Each longer one counts them unmarked, and still scores the fills
    /// that came early enough.
    #[test]
    fn fills_near_the_end_are_unmarked_only_at_horizons_past_it() {
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        let end_ns = 1_000 * SECOND;
        let mut markouts = FillMarkouts::default();
        // The first reaches 256s exactly at the end, the second misses it by
        // 1ns, and the others have 100s, 20s and no time left.
        for timestamp_ns in [
            end_ns - 256 * SECOND,
            end_ns - 256 * SECOND + 1,
            end_ns - 100 * SECOND,
            end_ns - 20 * SECOND,
            end_ns,
        ] {
            markouts.mark_before_with(timestamp_ns, |_| Some(2.5));
            markouts.record_fill(
                timestamp_ns,
                instrument.clone(),
                Side::Buy,
                2.0,
                10.0,
                0.01,
                Some(2.5),
            );
        }
        markouts.finish_at_with(end_ns, |_| Some(2.5));

        let summary = &markouts.per_instrument_summaries()[&instrument];
        let counts: Vec<_> = summary
            .iter()
            .map(|h| (h.horizon_seconds, h.num_fills, h.num_unmarked))
            .collect();
        assert_eq!(
            counts,
            [
                (0, 5, 0),
                (1, 4, 1),
                (2, 4, 1),
                (4, 4, 1),
                (8, 4, 1),
                (16, 4, 1),
                (32, 3, 2),
                (64, 3, 2),
                (128, 2, 3),
                (256, 1, 4),
            ]
        );
        for h in summary {
            let fills = h.num_fills as f64;
            assert!((h.markout_quote - 5.0 * fills).abs() < 1e-9);
            assert!((h.notional_quote - 20.0 * fills).abs() < 1e-9);
            assert!((h.fee_quote - 0.01 * fills).abs() < 1e-9);
        }
        assert_eq!(markouts.next_due_ns, Timestamp::MAX, "nothing left pending");
    }

    #[test]
    fn signs_for_buy_sell_fee_and_rebate_match_hand_calculation() {
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        let mut markouts = FillMarkouts::default();
        // Buy 100 @ 2.00 (notional 200), fee +0.10, mark @ 0s = 2.05 -> gross +5.00
        markouts.record_fill(
            0,
            instrument.clone(),
            Side::Buy,
            2.0,
            100.0,
            0.10,
            Some(2.05),
        );
        // Sell 50 @ 2.20 (notional 110), rebate -0.04, mark @ 0s = 2.05 -> gross +7.50
        markouts.record_fill(
            0,
            instrument.clone(),
            Side::Sell,
            2.2,
            50.0,
            -0.04,
            Some(2.05),
        );
        // At 1s, mark moves to 2.10:
        //   Buy: +100 * (2.10 - 2.00) = +10.00
        //   Sell: -50 * (2.10 - 2.20) = +5.00
        //   Total gross = +15.00, fee = +0.06, net = +14.94, notional = 310.0
        markouts.finish_at_with(SECOND, |_| Some(2.10));

        let summary = &markouts.per_instrument_summaries()[&instrument];
        let h0 = &summary[0];
        assert_eq!((h0.num_fills, h0.num_unmarked), (2, 0));
        assert!((h0.notional_quote - 310.0).abs() < 1e-12);
        assert!((h0.markout_quote - 12.50).abs() < 1e-12);
        assert!((h0.fee_quote - 0.06).abs() < 1e-12);
        assert!((h0.net_markout_bps.unwrap() - (12.44 / 310.0 * 10_000.0)).abs() < 1e-9);

        let h1 = &summary[1];
        assert_eq!((h1.num_fills, h1.num_unmarked), (2, 0));
        assert!((h1.notional_quote - 310.0).abs() < 1e-12);
        assert!((h1.markout_quote - 15.00).abs() < 1e-12);
        assert!((h1.fee_quote - 0.06).abs() < 1e-12);
        assert!((h1.net_markout_bps.unwrap() - (14.94 / 310.0 * 10_000.0)).abs() < 1e-9);

        // 2s is past end_ns=1s -> both unmarked, net_markout_bps omitted.
        let h2 = &summary[2];
        assert_eq!((h2.num_fills, h2.num_unmarked), (0, 2));
        assert_eq!(h2.net_markout_bps, None);
    }
}
