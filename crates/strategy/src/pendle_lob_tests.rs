//! Quoting a `PENDLELOB` market, where a resting order keeps its implied rate
//! and its price moves with time.

use super::*;
use monte_actors::{IterationLimits, QuoterPriceChangeMode};
use monte_core::Timestamp;
use monte_core::pendle::{PendleToken, price_at_rate};

const PT: &str = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
const YT: &str = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
const SEC: Timestamp = 1_000_000_000;
const HOUR: Timestamp = 3_600 * SEC;
const EXPIRY: Timestamp = 1_799_884_800 * SEC;

fn price(token: PendleToken, apy: f64, at: Timestamp) -> f64 {
    // One year before maturity, a PT is worth 1 / (1 + rate).
    let year_before = EXPIRY - 365 * 24 * HOUR;
    let price = match token {
        PendleToken::Pt => 1.0 / (1.0 + apy),
        PendleToken::Yt => apy / (1.0 + apy),
    };
    price_at_rate(token, EXPIRY, price, year_before, at)
}

struct Market {
    runtime: StrategyRuntime,
    manager: OrderManager,
    instrument: InstrumentId,
    submits: usize,
}

impl Market {
    fn new(instrument: &str, tick: f64, quoter: impl FnOnce(ActorParams) -> Quoter) -> Self {
        // A PT this close to maturity is worth more than 1 with 50 bps on top.
        let edge_bps = if instrument == PT { 5.0 } else { 50.0 };
        let params = ActorParams::new(
            "Quoter:q1",
            instrument,
            1000.0,
            IterationLimits::quoter(50.0, 100.0, 0.0),
            edge_bps,
            0.0,
            0.0,
        );
        let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
        let quoter = Box::new(quoter(params));
        runtime.add_actor(ActorSlot::new(quoter, "Midpoint:fair", instrument, tick));
        Self {
            runtime,
            manager: OrderManager::new("test"),
            instrument: instrument.into(),
            submits: 0,
        }
    }

    /// Runs the Quoter at `now` until it has nothing left to do, with a venue
    /// that accepts everything at once. Returns how many orders it sent.
    fn quote(&mut self, now: Timestamp, fair: f64) -> usize {
        let before = self.submits;
        let fair_values =
            BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(fair, true))]);
        let books = BTreeMap::from([(
            self.instrument.clone(),
            BookEvent::new(self.instrument.clone(), vec![], vec![]),
        )]);
        for _ in 0..10 {
            self.runtime.now = now;
            self.runtime.sync_resting_orders(&self.manager);
            let intents =
                self.runtime
                    .collect_actor_intents_from_updates(&fair_values, &books, &[], true);
            if intents.is_empty() {
                return self.submits - before;
            }
            for request in self.manager.apply_intents(intents, now).unwrap() {
                let internal_order_id = request.internal_order_id().clone();
                let event = match request {
                    OrderRequest::Submit(_) => {
                        self.submits += 1;
                        OrderEvent::Accepted {
                            timestamp: now,
                            venue_order_id: format!("v{}", self.submits).as_str().into(),
                            internal_order_id,
                            transaction_hash: None,
                        }
                    }
                    OrderRequest::Cancel(_) => OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id,
                        transaction_hash: None,
                    },
                    other => panic!("{other:?}"),
                };
                self.manager.apply_order_event(event).unwrap();
            }
        }
        panic!("the Quoter never settled");
    }
}

/// Pendle prices its book again every 180 s, `phase` seconds after we quote.
fn shown_at(now: Timestamp, start: Timestamp, phase: u64) -> Timestamp {
    let first = start + phase * SEC;
    if now < first {
        first - 180 * SEC
    } else {
        first + (now - first) / (180 * SEC) * (180 * SEC)
    }
}

#[test]
fn a_flat_rate_keeps_the_quotes() {
    let modes = [
        QuoterPriceChangeMode::CancelAndSubmit,
        QuoterPriceChangeMode::CancelThenSubmit,
        QuoterPriceChangeMode::SubmitThenCancel,
    ];
    for (instrument, token) in [(PT, PendleToken::Pt), (YT, PendleToken::Yt)] {
        for (mode, levels, phase) in [
            (modes[0], 1, 0),
            (modes[0], 1, 5),
            (modes[1], 1, 90),
            (modes[2], 1, 175),
            (modes[0], 3, 5),
            (modes[2], 3, 90),
        ] {
            let mut market = Market::new(instrument, 1e-8, |params| {
                Quoter::with_price_change_mode(params, 0.5, mode).with_levels(levels, Some(1e-7))
            });
            let start = EXPIRY - 14 * 24 * HOUR;
            let mut sent = 0;
            for step in 0..6 * 60 {
                let now = start + step * 60 * SEC;
                sent += market.quote(now, price(token, 0.07, shown_at(now, start, phase)));
            }
            assert_eq!(sent, 2 * levels, "{instrument} {mode:?} {levels} {phase}");
        }
    }
}

#[test]
fn a_quote_that_loses_its_edge_to_time_is_replaced() {
    let mut market = Market::new(YT, 1e-7, |params| Quoter::new(params, 0.5));
    let start = EXPIRY - 13 * 24 * HOUR;
    let fair = price(PendleToken::Yt, 0.068, start);
    assert_eq!(market.quote(start, fair), 2);
    // The YT loses 32 bps of its price in an hour at a flat rate. The ask has
    // less than 25 bps of edge left, and the bid now rests too low.
    assert_eq!(market.quote(start + HOUR, fair), 2);
}

#[test]
fn a_rate_move_still_reprices() {
    for (instrument, token) in [(PT, PendleToken::Pt), (YT, PendleToken::Yt)] {
        let mut market = Market::new(instrument, 1e-7, |params| Quoter::new(params, 0.5));
        let start = EXPIRY - 13 * 24 * HOUR;
        assert_eq!(market.quote(start, price(token, 0.07, start)), 2);
        let now = start + HOUR;
        assert_eq!(market.quote(now, price(token, 0.07, now)), 0);
        // 5% of the rate moves YT by 5%, far more than its edge, and PT by
        // about 1 bp: its ask improves, or its bid does.
        assert!(market.quote(now, price(token, 0.0735, now)) > 0);
    }
}

/// Another venue's order keeps its submitted price.
#[test]
fn prices_elsewhere_do_not_move() {
    let mut market = Market::new("KURU1.MONUSDC", 1e-7, |params| Quoter::new(params, 0.5));
    let start = EXPIRY - 13 * 24 * HOUR;
    assert_eq!(market.quote(start, 0.0025), 2);
    assert_eq!(market.quote(start + 25 * HOUR, 0.0025), 0);
}
