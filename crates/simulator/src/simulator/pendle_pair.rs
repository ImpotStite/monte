//! The `PT` and the `YT` book of one `PENDLELOB` market are two views of the
//! same orders: a `PT` bid and a `YT` ask wait for the same takers. This links
//! their two simulators, so that one trade fills our orders in both up to its
//! size, and depth one of our IOCs took is gone from both books.

use super::{OrderBookExchangeSimulator, QueueModel, pendle_lob::PRINT_DELAY_NS};
use crate::SimulatorTimeline;
use crate::util::{QTY_EPSILON, opposite_side};
use monte_core::{InstrumentId, InternalOrderId, Side, Timestamp};
use monte_engine::{MarketDataUpdate, MarketDataUpdatePayload};
use monte_execution::{ExecutionError, FillLiquidity};
use std::collections::{BTreeMap, VecDeque};

type Simulators = BTreeMap<InstrumentId, OrderBookExchangeSimulator>;

/// What one trade could fill of an order of ours, were it alone.
#[derive(Debug)]
pub(super) struct Reached {
    local_order_id: InternalOrderId,
    sequence: u64,
    /// `PT` price of the order's rate at the trade, rounded as in
    /// [`OrderBookExchangeSimulator::order_priority_price`].
    pt_price: f64,
    fill_price: f64,
    quantity: f64,
}

/// A trade seen on one of the two instruments and not yet on the other.
#[derive(Debug)]
struct Print {
    from: usize,
    received: Timestamp,
    block: Option<Timestamp>,
    /// Which side of the market's makers it filled.
    fills_pt_buyers: bool,
    pt_price: f64,
    size: f64,
}

impl Print {
    /// Whether both are the same fill. Each instrument rounds its own price.
    fn mirrors(&self, other: &Self) -> bool {
        self.from != other.from
            && self.block == other.block
            && self.fills_pt_buyers == other.fills_pt_buyers
            && self.size == other.size
            && (self.pt_price - other.pt_price).abs() <= 1e-12
    }
}

pub(crate) struct PendlePair {
    /// `PT`, then `YT`, which is also their order in [`Simulators`].
    instruments: [InstrumentId; 2],
    timeline: SimulatorTimeline,
    unpaired: VecDeque<Print>,
}

impl PendlePair {
    /// The markets simulated on both `PT` and `YT`.
    pub(crate) fn find(simulators: &Simulators) -> Result<Vec<Self>, ExecutionError> {
        let mut pairs = Vec::new();
        for (pt, simulator) in simulators {
            let yt = InstrumentId::from(pt.as_str().replacen(".PT_", ".YT_", 1).as_str());
            if !matches!(simulator.queue_model, QueueModel::PendleLob(_)) || yt == *pt {
                continue;
            }
            let Some(other) = simulators.get(&yt) else {
                continue;
            };
            let timeline = simulator.config().timeline();
            if other.config().timeline() != timeline {
                return Err(ExecutionError::new(format!(
                    "{pt} and {yt} share one order book, so their simulators need the same \
                     fill_delta_vs_md_ms"
                )));
            }
            pairs.push(Self {
                instruments: [pt.clone(), yt],
                timeline,
                unpaired: VecDeque::new(),
            });
        }
        Ok(pairs)
    }

    /// Whether a replay of `timeline`, or of all when `None`, moves this market.
    pub(crate) fn runs_on(&self, timeline: Option<SimulatorTimeline>) -> bool {
        timeline.is_none_or(|timeline| timeline == self.timeline)
    }

    pub(crate) fn contains(&self, instrument: &InstrumentId) -> bool {
        self.instruments.contains(instrument)
    }

    fn simulators<'a>(
        &self,
        simulators: &'a mut Simulators,
    ) -> [&'a mut OrderBookExchangeSimulator; 2] {
        let [pt, yt] = &self.instruments;
        let mut both = simulators.range_mut(pt.clone()..=yt.clone());
        [both.next(), both.next_back()].map(|entry| entry.expect("both are simulated").1)
    }

    /// Number the next request and order of both simulators after all earlier
    /// ones, so that they compare across the two.
    pub(crate) fn align_sequences(&self, simulators: &mut Simulators) {
        let [pt, yt] = self.simulators(simulators);
        let request = pt.next_request_sequence.max(yt.next_request_sequence);
        let order = pt.next_order_sequence.max(yt.next_order_sequence);
        for simulator in [pt, yt] {
            simulator.next_request_sequence = request;
            simulator.next_order_sequence = order;
        }
    }

    /// Run what is due on both by `timestamp`, in the order it is due.
    pub(crate) fn advance_to(&self, simulators: &mut Simulators, timestamp: Timestamp) {
        loop {
            let [pt, yt] = self.simulators(simulators);
            let next = match (pt.next_step(timestamp), yt.next_step(timestamp)) {
                (None, None) => return,
                (Some(pt), Some(yt)) => usize::from(yt < pt),
                (pt, _) => usize::from(pt.is_none()),
            };
            self.align_sequences(simulators);
            self.simulators(simulators)[next].run_step(timestamp);
            self.share_taken_depth(simulators);
        }
    }

    /// Take from each book what our IOCs took from the other. The images of
    /// the two arrive one after the other, so this also runs after each.
    pub(crate) fn share_taken_depth(&self, simulators: &mut Simulators) {
        let [pt, yt] = self.simulators(simulators);
        pt.take_mirrored_depth(yt);
        yt.take_mirrored_depth(pt);
    }

    /// Match a trade of this market with our orders on both instruments. The
    /// first of its two prints fills, the second is skipped. Returns whether
    /// `update` was such a trade.
    pub(crate) fn on_trade(
        &mut self,
        simulators: &mut Simulators,
        update: &MarketDataUpdate,
    ) -> bool {
        let MarketDataUpdatePayload::PublicTrade(trade) = &update.payload else {
            return false;
        };
        let Some(from) = self
            .instruments
            .iter()
            .position(|instrument| instrument == update.instrument())
        else {
            return false;
        };
        let trade = trade.trade_update();
        let received = update.timestamp();
        let print = Print {
            from,
            received,
            block: update.header.venue_timestamp_ns,
            fills_pt_buyers: (from == 0) == (trade.side == Side::Sell),
            pt_price: if from == 0 {
                trade.price
            } else {
                1.0 - trade.price
            },
            size: trade.size,
        };
        self.unpaired
            .retain(|seen| received.saturating_sub(seen.received) <= PRINT_DELAY_NS);
        if let Some(seen) = self.unpaired.iter().position(|seen| seen.mirrors(&print)) {
            self.unpaired.remove(seen);
            return true;
        }

        let mut mirrored = update.clone();
        mirrored.header.instrument = self.instruments[1 - from].clone();
        if let MarketDataUpdatePayload::PublicTrade(trade) = &mut mirrored.payload {
            let trade = trade.trade_update_mut();
            trade.side = opposite_side(trade.side);
            trade.price = 1.0 - trade.price;
        }
        let mut both = self.simulators(simulators);
        let reached =
            [0, 1].map(|i| both[i].reached_by(if i == from { update } else { &mirrored }));
        let mut reached = reached.map(|orders| orders.into_iter().peekable());
        let mut filled = 0.0;
        // Each list has its best order first already.
        loop {
            let [pt, yt] = &mut reached;
            let next = match (pt.peek(), yt.peek()) {
                (None, None) => break,
                (Some(pt), Some(yt)) => {
                    // The taker takes the highest PT bid or the lowest PT ask.
                    let by_rate = if print.fills_pt_buyers {
                        yt.pt_price.total_cmp(&pt.pt_price)
                    } else {
                        pt.pt_price.total_cmp(&yt.pt_price)
                    };
                    usize::from(by_rate.then(pt.sequence.cmp(&yt.sequence)).is_gt())
                }
                (pt, _) => usize::from(pt.is_none()),
            };
            let order = reached[next].next().unwrap();
            filled += both[next].fill_simulated_order(
                received,
                &order.local_order_id,
                order.fill_price,
                order.quantity - filled,
                FillLiquidity::Passive,
            );
        }
        self.unpaired.push_back(print);
        true
    }
}

impl OrderBookExchangeSimulator {
    /// When the next thing [`Self::advance_to`] would do by `until` is due.
    /// Rewards are sampled after everything else due at that time.
    fn next_step(&self, until: Timestamp) -> Option<(Timestamp, u64)> {
        let action = self.next_due_action(until).map(|(_, due)| due);
        let sample = self.next_reward_sample(until).map(|at| (at, u64::MAX));
        action.into_iter().chain(sample).min()
    }

    fn run_step(&mut self, until: Timestamp) {
        let sample = self.next_reward_sample(until).map(|at| (at, u64::MAX));
        match self.next_due_action(until) {
            Some((action, due)) if sample.is_none_or(|sample| due < sample) => {
                self.run_due_action(action);
            }
            _ => self.sample_rewards(),
        }
    }

    /// Apply a trade to the book and the queues, and return the orders of ours
    /// it reaches, best first, instead of filling them.
    fn reached_by(&mut self, trade: &MarketDataUpdate) -> Vec<Reached> {
        self.pendle_reached = Some(Vec::new());
        self.on_market_data_update(trade);
        self.pendle_reached.take().unwrap_or_default()
    }

    /// Fill an order of ours from a trade, or only note that the trade reached
    /// it while [`Self::reached_by`] runs.
    pub(super) fn fill_from_trade(
        &mut self,
        timestamp: Timestamp,
        local_order_id: &InternalOrderId,
        price: f64,
        quantity: f64,
        fill_ts: Timestamp,
    ) -> f64 {
        if self.pendle_reached.is_none() {
            return self.fill_simulated_order(
                timestamp,
                local_order_id,
                price,
                quantity,
                FillLiquidity::Passive,
            );
        }
        let order = self.live_orders.get(local_order_id);
        if let (QueueModel::PendleLob(model), Some(order)) = (self.queue_model, order)
            && quantity > QTY_EPSILON
        {
            let pt_price = model.pt_side_price(self.pendle_price_at(order, fill_ts));
            let reached = Reached {
                local_order_id: local_order_id.clone(),
                sequence: order.sequence,
                pt_price: (pt_price * 1e10).round() / 1e10,
                fill_price: price,
                quantity,
            };
            self.pendle_reached.get_or_insert_default().push(reached);
        }
        0.0
    }

    /// Take the depth our IOCs took from `other`, the book of the market's
    /// other token.
    fn take_mirrored_depth(&mut self, other: &Self) {
        for (side, price, quantity) in other.pendle_lob.taken() {
            let mirrored =
                self.pendle_lob
                    .take_at_least(opposite_side(side), 1.0 - price, quantity);
            if let Some((key, added)) = mirrored {
                self.level_book.aggress(key, added);
            }
        }
    }
}
