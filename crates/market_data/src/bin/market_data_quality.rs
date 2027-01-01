//! Streaming observation helper for monte.market_data.quality. One feed per
//! invocation so a broken archive cannot suppress diagnostics for other feeds.
use anyhow::Result;
use monte_core::{InstrumentId, Side};
use monte_engine::{FeedPolicyOverride, MarketDataEngine};
use monte_feed::MarketDataUpdate;
use monte_market_data::replay::{
    CONTINUOUS_REPLAY_WINDOW_NS, HistoricalMarketDataReader, HistoricalReplayRun,
};
use monte_signals::SignalRegistry;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Deserialize)]
struct Request {
    root: PathBuf,
    fallback: Option<PathBuf>,
    colo: String,
    instrument: String,
    start_ns: u64,
    end_ns: u64,
    gap_ns: u64,
    flat_ns: u64,
    scalar: bool,
}

#[derive(Default)]
struct Run {
    start: u64,
    top: Option<[f64; 4]>,
    trades: usize,
    packets: usize,
    books: usize,
    clock_changes: usize,
    clock: Option<u64>,
    snapshots: usize,
}

impl Run {
    fn close(&self, end: u64, threshold: u64, issues: &mut Vec<Value>) {
        if end <= self.start || (self.top.is_some() && end - self.start < threshold) {
            return;
        }
        let kind = if self.top.is_some() {
            "unchanged_bbo"
        } else {
            "invalid_book"
        };
        self.report(kind, end, issues);
    }

    fn report(&self, kind: &str, end: u64, issues: &mut Vec<Value>) {
        if end <= self.start {
            return;
        }
        issues.push(json!({
            "kind":kind,
            "start_ns":self.start,"end_ns":end,"bbo":self.top,"trades":self.trades,
            "packets":self.packets,"book_updates":self.books,"clock_changes":self.clock_changes,
            "snapshots":self.snapshots
        }));
    }
}

fn main() -> Result<()> {
    monte_core::logging::init();
    let q: Request = serde_json::from_reader(std::io::stdin())?;
    // Only a completed scanner can report a replay failure. Process
    // failures (including panics and signals) must abort staging.
    let mut result = scan(&q).unwrap_or_else(|err| {
        json!({
            "issues":[{"kind":"reader_error","start_ns":q.start_ns,"end_ns":q.end_ns,
                       "error":format!("{err:#}")}],
            "moves":[],"changes":0,"spans":[]
        })
    });
    // Keep in sync with monte.market_data.quality.VERSION.
    result["version"] = json!(10);
    println!("{result}");
    Ok(())
}

// An explicit level update can confirm a trade's inferred size without
// changing the engine book. A deletion can also confirm loss of the old best.
fn confirmed_sides(
    update: &MarketDataUpdate,
    actual: [Option<[f64; 2]>; 2],
    quoted: [Option<[f64; 2]>; 2],
) -> [bool; 2] {
    if update.as_book_snapshot().is_some() {
        return [true; 2];
    }
    let mut confirmed = [false; 2];
    let levels = update
        .as_multi_level_book_update()
        .into_iter()
        .flat_map(|batch| &batch.updates);
    for level in update.as_book_update().into_iter().chain(levels) {
        let side = usize::from(level.side == Side::Sell);
        confirmed[side] |= actual[side].is_some_and(|[price, _]| price == level.price)
            || (level.qty_after == 0.0
                && quoted[side].is_some_and(|[price, _]| price == level.price));
    }
    confirmed
}

fn touch(engine: &MarketDataEngine, id: &InstrumentId) -> [Option<[f64; 2]>; 2] {
    let feed = engine.feeds.get(id).unwrap();
    [feed.best_bid(), feed.best_ask()].map(|level| level.map(|x| [x.price, x.quantity]))
}

fn scan(q: &Request) -> Result<Value> {
    let id = InstrumentId::from(q.instrument.as_str());
    let reader = HistoricalMarketDataReader::new(Some(q.root.clone()))?
        .with_target_colo(Some(q.colo.clone()))
        .with_fallback_market_data_root(q.fallback.clone());
    let replay = HistoricalReplayRun::new(reader, [id.clone()], q.start_ns, q.end_ns)?
        .with_end_coverage_required();
    let mut stream = replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
    let mut engine =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::new())?;
    // The recorded book. Trades never change it, so a sweep past the recorded
    // depth cannot make a sound recording look broken. `engine` keeps the
    // venue's default policy and shows what signals and strategies will see.
    let mut recorded =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::new())?
            .with_feed_policy_overrides(BTreeMap::from([(
                id.clone(),
                FeedPolicyOverride {
                    trades_lead_the_book: Some(false),
                    ..Default::default()
                },
            )]));
    let mut depleted: Option<Run> = None;
    let mut issues = Vec::new();
    let mut moves = Vec::new();
    let mut last = q.start_ns;
    let mut count = 0u64;
    let mut changes = 0u64;
    let mut delayed = None;
    let mut saw_book = false;
    let mut actual = [None; 2];
    let mut quoted = [None; 2];
    let mut stale_quote = [None; 2];
    let mut cycles = Vec::new();
    let mut run = Run {
        start: last,
        ..Run::default()
    };
    for packet in stream.by_ref() {
        // Replay can emit seed history before the requested window. Apply
        // it, but never charge its duration or trades to this dataset.
        let seed = packet.timestamp() < q.start_ns;
        let t = packet.timestamp().max(q.start_ns);
        if t >= q.end_ns {
            continue;
        }
        if t < last {
            issues.push(json!({"kind":"time_regression","start_ns":t,"end_ns":last}));
            continue;
        }
        let updates = packet.updates();
        if q.scalar
            && !updates.iter().any(|u| {
                u.as_scalar_update()
                    .is_some_and(|s| s.value.is_some_and(f64::is_finite))
            })
        {
            continue;
        }
        if t - last > q.gap_ns {
            issues.push(json!({"kind":"packet_gap","start_ns":last,"end_ns":t}));
        }
        last = t;
        if count == 0 && !saw_book {
            // Silence before the first packet is covered by the gap check.
            run.start = t;
        }
        count += u64::from(!seed);
        if q.scalar {
            continue;
        }
        let trades = updates
            .iter()
            .filter(|u| u.as_trade_update().is_some())
            .count();
        let books = updates.iter().filter(|u| u.updates_book()).count();
        saw_book |= books > 0;
        let snapshots = updates
            .iter()
            .filter(|u| u.as_book_snapshot().is_some())
            .count();
        let clock = updates
            .iter()
            .rev()
            .filter(|u| u.updates_book())
            .find_map(|u| u.header.venue_timestamp_ns.or(u.header.source_sequence));
        // Apply updates in the same order as on_packet. Track quote evidence
        // separately on each side: trades can deplete the engine's book, and
        // an unrelated delta must not get credit for that inferred change.
        let mut last_stamp = None;
        for update in packet.into_updates() {
            let book = update.updates_book();
            let confirmed = confirmed_sides(&update, actual, quoted);
            let stamp = update.header.venue_timestamp_ns;
            engine.on_update_into(update.clone(), &mut cycles);
            recorded.on_update_into(update, &mut cycles);
            cycles.clear();
            let next = touch(&recorded, &id);
            if book {
                last_stamp = stamp.or(last_stamp);
                for side in 0..2 {
                    if confirmed[side] || next[side] != actual[side] {
                        quoted[side] = next[side];
                        stale_quote[side] = stamp.filter(|v| t.abs_diff(*v) > q.gap_ns);
                    }
                }
            }
            actual = next;
        }
        for engine in [&mut engine, &mut recorded] {
            engine.on_before_end_of_packet();
            engine.on_after_packet();
        }

        // A fresh deep delta cannot repair a stale snapshot still supplying
        // either quote. Seed history collapses to the state at initialization.
        if let Some(venue) = stale_quote[0].or(stale_quote[1]).or(last_stamp) {
            if t.abs_diff(venue) > q.gap_ns {
                if seed {
                    delayed = Some((t, venue));
                } else {
                    delayed.get_or_insert((t, venue));
                }
            } else if let Some((start, stamp)) = delayed.take()
                && start < t
            {
                issues.push(json!({"kind":"stale_book_packet","start_ns":start,"end_ns":t,"venue_ns":stamp}));
            }
        }
        let top = match (actual, quoted) {
            ([Some(b), Some(a)], [Some(bid), Some(ask)])
                if recorded.feeds.get(&id).unwrap().is_valid()
                    && b[0] < a[0]
                    && b.iter().chain(&a).all(|v| v.is_finite() && *v > 0.) =>
            {
                Some([bid[0], bid[1], ask[0], ask[1]])
            }
            _ => None,
        };
        if top != run.top {
            if !seed && let (Some(a), Some(b)) = (run.top, top) {
                changes += 1;
                if (a[0] != b[0] || a[2] != b[2])
                    && moves.last().is_none_or(|prev| t - prev >= 1_000_000_000)
                {
                    moves.push(t);
                }
            }
            run.close(t, q.flat_ns, &mut issues);
            run = Run {
                start: t,
                top,
                ..Run::default()
            };
        }
        // The recording is sound here, but trades took every level it holds on
        // one side, so replay has no best price there until the next update.
        let swept = top.is_some() && touch(&engine, &id).contains(&None);
        if !swept && let Some(run) = depleted.take() {
            run.report("depleted_book", t, &mut issues);
        } else if swept && depleted.is_none() {
            depleted = Some(Run {
                start: t,
                ..Run::default()
            });
        }
        if seed {
            continue;
        }
        if let Some(run) = &mut depleted {
            run.trades += trades;
            run.books += books;
            run.snapshots += snapshots;
            run.packets += 1;
        }
        run.trades += trades;
        run.books += books;
        run.snapshots += snapshots;
        run.packets += 1;
        if clock.is_some() && run.clock != clock {
            run.clock_changes += 1;
            run.clock = clock;
        }
    }
    stream.take_error()?;
    if let Some((start, stamp)) = delayed {
        issues.push(
            json!({"kind":"stale_book_packet","start_ns":start,"end_ns":q.end_ns,"venue_ns":stamp}),
        );
    }
    if !q.scalar {
        run.close(q.end_ns, q.flat_ns, &mut issues);
        if let Some(run) = depleted {
            run.report("depleted_book", q.end_ns, &mut issues);
        }
    }
    if count == 0 || q.end_ns - last > q.gap_ns {
        issues.push(json!({"kind":"packet_gap","start_ns":last,"end_ns":q.end_ns}));
    }
    Ok(
        json!({"issues":issues,"moves":moves,"packets":count,"changes":changes,"spans":replay.provenance().get(&id)}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_levels_confirm_only_the_affected_quote() {
        use monte_feed::{BookUpdate, MultiLevelBookUpdate};
        let actual = [Some([99., 1.]), Some([101., 0.9])];
        let quoted = [Some([99., 1.]), Some([101., 1.])];
        let ask = BookUpdate::new(1, Side::Sell, 101., 1., 0.9);
        let deep = BookUpdate::new(1, Side::Buy, 98., 0., 1.);
        let single = MarketDataUpdate::book_update("TEST.X", ask.clone());
        assert_eq!(confirmed_sides(&single, actual, quoted), [false, true]);
        let batch = MarketDataUpdate::multi_level_book_update(
            "TEST.X",
            MultiLevelBookUpdate::new(1, vec![deep, ask]),
        );
        assert_eq!(confirmed_sides(&batch, actual, quoted), [false, true]);
        let removed =
            MarketDataUpdate::book_update("TEST.X", BookUpdate::new(1, Side::Sell, 101., 1., 0.));
        let depleted = [actual[0], Some([102., 2.])];
        assert_eq!(confirmed_sides(&removed, depleted, quoted), [false, true]);
    }

    #[test]
    fn exact_threshold_and_invalid_intervals() {
        let mut issues = Vec::new();
        let run = Run {
            start: 17,
            top: Some([100., 3., 101., 2.]),
            snapshots: 5,
            ..Run::default()
        };
        run.close(116, 100, &mut issues);
        assert!(issues.is_empty());
        run.close(117, 100, &mut issues);
        assert_eq!(issues[0]["kind"], "unchanged_bbo");
        assert_eq!(issues[0]["snapshots"], 5);
        Run::default().close(1, 100, &mut issues);
        assert_eq!(issues[1]["kind"], "invalid_book");
    }
}
