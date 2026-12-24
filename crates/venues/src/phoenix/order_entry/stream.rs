//! How the `traderState` stream and landed transactions settle the
//! tracker's orders: acks from resting rows, fills from `tradeHistory` rows,
//! and closes from closed rows. See `adapter.rs`.

use super::adapter::{
    Cancel, FILLS_KEPT, Fault, POSITION_GRACE, STREAM_FLUSH_GRACE, STREAM_LAG_LIMIT, State,
    Tracker, cancel_rejected,
};
use super::instructions::PacketKind;
use super::wire::{
    Change, OrderRow, Payload, SubaccountDelta, SubaccountSnapshot, TradeRow, TraderStateMessage,
    WireSide, parse_f64, parse_i64, parse_u64, steps_near,
};
use crate::worker::VenueEvent;
use monte_core::{InternalOrderId, Side, Timestamp};
use monte_execution::{FillLiquidity, OrderEvent, RejectReason};
use std::collections::HashSet;
use std::time::Instant;

/// A fill of one order, as the stream reports it.
struct Fill {
    lots: u64,
    price: f64,
    id: String,
    /// USD, for these lots; `None` for a fill read from a row's size.
    fee: Option<f64>,
    /// The venue's time, in nanoseconds.
    venue_ns: Option<Timestamp>,
}

/// One maker `tradeHistory` row of a delta: a side and a price, but no
/// order.
struct MakerRow {
    side: Side,
    ticks: u64,
    lots: u64,
    /// Lots already given to an order.
    drawn: u64,
    id: String,
    fee: Option<f64>,
    venue_ns: Option<Timestamp>,
}

impl MakerRow {
    fn left(&self) -> u64 {
        self.lots - self.drawn
    }
}

/// A delta's maker rows, given out to the orders they filled.
#[derive(Default)]
struct MakerRows {
    rows: Vec<MakerRow>,
    /// These orders already accounted for their fills via sizeRemainingLots.
    reported: HashSet<u64>,
    /// A delta, whose `tradeHistory` may show a fill its rows show only
    /// later; a snapshot carries none, and the delta it replaced is lost.
    delta: bool,
}

impl MakerRows {
    fn available(&self, side: Side, ticks: u64) -> u64 {
        self.rows
            .iter()
            .filter(|row| row.side == side && row.ticks == ticks)
            .map(MakerRow::left)
            .sum()
    }

    /// Up to `lots` of the rows at `side` and `ticks`, oldest first. A row
    /// split between orders gives each part an ID of its own.
    fn draw(&mut self, side: Side, ticks: u64, lots: u64, price: f64) -> Vec<Fill> {
        let mut fills = Vec::new();
        let mut wanted = lots;
        for row in self
            .rows
            .iter_mut()
            .filter(|row| row.side == side && row.ticks == ticks)
        {
            if wanted == 0 {
                break;
            }
            let take = wanted.min(row.left());
            if take == 0 {
                continue;
            }
            let id = if take == row.lots {
                row.id.clone()
            } else {
                format!("{}:{}", row.id, row.drawn)
            };
            fills.push(Fill {
                lots: take,
                price,
                id,
                fee: row.fee.map(|fee| fee * take as f64 / row.lots as f64),
                venue_ns: row.venue_ns,
            });
            row.drawn += take;
            wanted -= take;
        }
        fills
    }

    /// The side and price of the oldest row with lots left.
    fn first_left(&self) -> Option<&MakerRow> {
        self.rows.iter().find(|row| row.left() > 0)
    }
}

fn side_of(side: WireSide) -> Side {
    match side {
        WireSide::Bid => Side::Buy,
        WireSide::Ask => Side::Sell,
    }
}

impl Tracker {
    /// Apply one `traderState` message.
    pub(crate) fn on_message(
        &mut self,
        message: &TraderStateMessage,
        now: Timestamp,
        at: Instant,
    ) -> Result<Vec<VenueEvent>, Fault> {
        let mut events = Vec::new();
        let cursor = message.cursor();
        self.message_slot = message.slot;
        match &message.payload {
            Payload::Snapshot(snapshot) => {
                let Some(sub) = snapshot.subaccount(self.subaccount) else {
                    return Err(Fault::Fatal(format!(
                        "the Phoenix traderState snapshot has no subaccount {}",
                        self.subaccount
                    )));
                };
                if self.sequence.is_some_and(|seen| sub.sequence < seen) || cursor < self.cursor() {
                    // Still news of how far the chain is, so landed
                    // transactions can settle through a quiet stretch.
                    self.advance(cursor);
                    return Ok(events);
                }
                self.apply_snapshot(sub, now, &mut events)
                    .map_err(Fault::Fatal)?;
            }
            Payload::Delta(delta) => {
                let subaccount = self.subaccount;
                for sub in delta
                    .deltas
                    .iter()
                    .filter(|sub| sub.subaccount_index == subaccount)
                {
                    match self.sequence {
                        Some(seen) if sub.sequence <= seen => continue,
                        Some(seen) if sub.sequence > seen + 1 => {
                            return Err(Fault::Resync(format!(
                                "Phoenix traderState skipped from sequence {seen} to {}",
                                sub.sequence
                            )));
                        }
                        _ => {}
                    }
                    self.apply_delta(sub, now, &mut events)
                        .map_err(Fault::Fatal)?;
                    self.sequence = Some(sub.sequence);
                }
            }
        }
        self.advance(cursor);
        self.check_drift(at).map_err(Fault::Fatal)?;
        Ok(events)
    }

    /// The last message's slot and `slotIndex`.
    pub(crate) fn cursor(&self) -> (u64, u64) {
        (self.last_slot, self.last_slot_index)
    }

    fn advance(&mut self, cursor: (u64, u64)) {
        if cursor > self.cursor() {
            (self.last_slot, self.last_slot_index) = cursor;
        }
    }

    /// A snapshot lists what rests now, with no fills: an order gone from
    /// it is read against the position, as nothing else says what it did.
    fn apply_snapshot(
        &mut self,
        sub: &SubaccountSnapshot,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        let gap = self
            .sequence
            .is_none_or(|seen| sub.sequence > seen.saturating_add(1));
        self.fallback_lots.clear();
        let symbol = self.rules.symbol.clone();
        let rows: Vec<&OrderRow> = sub.orders_in(&symbol).collect();
        let mut listed = HashSet::new();
        for row in &rows {
            listed.insert(parse_u64(
                &row.order_sequence_number,
                "orderSequenceNumber",
            )?);
            self.apply_row(row, now, &mut MakerRows::default(), gap, events)?;
        }
        self.venue_position = sub.position_lots(&symbol)?;
        let mut gone: Vec<u64> = self
            .by_seq
            .keys()
            .copied()
            .filter(|seq| !listed.contains(seq))
            .collect();
        gone.sort_unstable();
        // Only the position says what a gone order did, and it cannot tell
        // two orders' fills apart, nor a resting order's from any unresolved
        // placement that could also have filled during the gap.
        let mut placing = self
            .orders
            .values()
            .filter(|order| order.state == State::Placing && order.placed_by.is_some());
        let first = placing.next();
        let can_offset =
            first.is_some_and(|first| placing.any(|other| other.ledger.side != first.ledger.side));
        // Even a flat position can hide offsetting fills of placements that
        // never rested. After a gap a nonzero change also lacks fill prices.
        if gone.len() > 1
            || (!gone.is_empty() && first.is_some())
            || (gap
                && first.is_some()
                && (can_offset || self.venue_position != self.expected_position))
        {
            return Err(format!(
                "a Phoenix traderState snapshot cannot reconcile orders {gone:?} gone or \
                 unresolved placements from position alone"
            ));
        }
        for seq in gone {
            self.close_unreported(seq, now, events)?;
        }
        self.sequence = Some(sub.sequence);
        Ok(())
    }

    fn apply_delta(
        &mut self,
        sub: &SubaccountDelta,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        let symbol = self.rules.symbol.clone();
        let mut makers = MakerRows {
            delta: true,
            ..MakerRows::default()
        };
        for trade in sub
            .trade_history
            .iter()
            .filter(|trade| trade.market.eq_ignore_ascii_case(&symbol))
        {
            self.apply_trade(trade, &mut makers, now, events)?;
        }
        let rows: Vec<&OrderRow> = sub
            .orders
            .iter()
            .filter(|market| market.symbol.eq_ignore_ascii_case(&symbol))
            .flat_map(|market| market.orders.iter())
            .collect();
        let mut closed: Vec<&OrderRow> = Vec::new();
        for row in rows {
            if row.change == Some(Change::Closed) {
                closed.push(row);
            } else {
                self.apply_row(row, now, &mut makers, false, events)?;
            }
        }
        if let Some(position) = sub
            .positions
            .iter()
            .find(|position| position.symbol.eq_ignore_ascii_case(&symbol))
        {
            self.venue_position = match (&position.change, &position.position) {
                (Change::Updated, Some(row)) => {
                    parse_i64(&row.base_position_lots, "basePositionLots")?
                }
                _ => 0,
            };
        }
        // Orders closed by a cancel go last, so the maker rows go first to
        // the orders that closed filling.
        closed.sort_by_cached_key(|row| {
            parse_u64(&row.order_sequence_number, "orderSequenceNumber")
                .ok()
                .and_then(|seq| self.by_seq.get(&seq))
                .and_then(|id| self.orders.get(id))
                .is_some_and(|order| matches!(order.cancel, Cancel::Sent(_)))
        });
        for row in closed {
            let seq = parse_u64(&row.order_sequence_number, "orderSequenceNumber")?;
            if !self.terminal_seqs.contains(&seq) {
                self.close(seq, row, &mut makers, now, events)?;
            }
        }
        self.apply_unrowed(&mut makers, now, events)
    }

    /// Whether `id` is a fill not seen before; remembers it.
    fn remember_fill(&mut self, id: &str) -> bool {
        if !self.seen_fills.insert(id.to_owned()) {
            return false;
        }
        if self.seen_fill_order.len() == FILLS_KEPT
            && let Some(oldest) = self.seen_fill_order.pop_front()
        {
            self.seen_fills.remove(&oldest);
        }
        self.seen_fill_order.push_back(id.to_owned());
        true
    }

    /// A fill row: a taker fill of an order this session placed, or a
    /// maker fill, kept for the order rows that show it.
    fn apply_trade(
        &mut self,
        trade: &TradeRow,
        makers: &mut MakerRows,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        if matches!(trade.trade_type.as_str(), "liquidation" | "adl") {
            return Err(format!(
                "the Phoenix account was {} in {} (transaction {})",
                if trade.trade_type == "adl" {
                    "auto-deleveraged"
                } else {
                    "liquidated"
                },
                trade.market,
                trade.signature
            ));
        }
        let id = trade.id();
        if !self.remember_fill(&id) {
            return Ok(());
        }
        let lots = steps_near(&self.rules.quantity_step, &trade.size, "fill size")?;
        let fee = trade.fee_usd()?;
        if !trade.liquidity.eq_ignore_ascii_case("taker") {
            let side = if trade.is_buy()? {
                Side::Buy
            } else {
                Side::Sell
            };
            let ticks = steps_near(&self.rules.price_tick, &trade.price, "fill price")?;
            // Lots an earlier delta already filled from a row's size.
            let orig_lots = lots;
            let mut lots = lots;
            if let Some(booked) = self.fallback_lots.get_mut(&(side == Side::Buy, ticks)) {
                let taken = (*booked).min(lots);
                *booked -= taken;
                lots -= taken;
                if *booked == 0 {
                    self.fallback_lots.remove(&(side == Side::Buy, ticks));
                }
            }
            if lots == 0 {
                return Ok(());
            }
            let fee = if lots < orig_lots {
                fee.map(|fee| fee * (lots as f64 / orig_lots as f64))
            } else {
                fee
            };
            makers.rows.push(MakerRow {
                side,
                ticks,
                lots,
                drawn: 0,
                id,
                fee,
                venue_ns: trade.venue_ns(),
            });
            return Ok(());
        }
        let Some(tx) = self.txs.iter().find(|tx| tx.signature == trade.signature) else {
            return Err(if self.signatures.contains(&trade.signature) {
                format!(
                    "a Phoenix taker fill arrived after its transaction {} settled",
                    trade.signature
                )
            } else {
                format!(
                    "a Phoenix taker fill in transaction {} this session did not send",
                    trade.signature
                )
            });
        };
        // The row's `instructionIndex` counts Phoenix instructions only, so
        // it is not an index into the ops; a transaction holds at most one
        // op that can take.
        let taking: Vec<&InternalOrderId> = tx
            .ops
            .iter()
            .filter(|op| op.takes())
            .filter_map(|op| op.placed())
            .collect();
        let [order] = taking.as_slice() else {
            return Err(format!(
                "cannot tell which order of transaction {} took liquidity",
                trade.signature
            ));
        };
        let order = (*order).clone();
        let fill = Fill {
            lots,
            price: parse_f64(&trade.price, "fill price")?,
            id,
            fee,
            venue_ns: trade.venue_ns(),
        };
        self.fill(&order, fill, FillLiquidity::Aggressive, now, events)
    }

    /// The order a row describes: the one resting under its sequence, or
    /// the one being placed that it matches, now resting.
    fn row_order(
        &mut self,
        row: &OrderRow,
        seq: u64,
        now: Timestamp,
        gap: bool,
        events: &mut Vec<VenueEvent>,
    ) -> Result<Option<InternalOrderId>, String> {
        if let Some(id) = self.by_seq.get(&seq) {
            return Ok(Some(id.clone()));
        }
        let price = parse_u64(&row.price_ticks, "priceTicks")?;
        let initial = parse_u64(&row.initial_size_lots, "initialSizeLots")?;
        let remaining = parse_u64(&row.size_remaining_lots, "sizeRemainingLots")?;
        let Some(id) = self.match_placing(row.side, price, initial, remaining, self.message_slot)
        else {
            return Ok(None);
        };
        // A newly visible GTC remainder may have taken liquidity at
        // multiple prices during a stream gap. No trade history accompanies
        // a snapshot, so the limit is not proof of the execution price.
        let order = &self.orders[&id];
        if gap && order.kind == PacketKind::Limit && remaining < order.unfilled() {
            return Err(format!(
                "ambiguous Phoenix partial limit fill after a stream gap for {id}"
            ));
        }
        self.rest(&id, seq, now, events);
        Ok(Some(id))
    }

    /// A resting row: an order's ack, or how much of it rests now.
    fn apply_row(
        &mut self,
        row: &OrderRow,
        now: Timestamp,
        makers: &mut MakerRows,
        gap: bool,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        let seq = parse_u64(&row.order_sequence_number, "orderSequenceNumber")?;
        if self.terminal_seqs.contains(&seq) {
            return Ok(());
        }
        let remaining = parse_u64(&row.size_remaining_lots, "sizeRemainingLots")?;
        let Some(id) = self.row_order(row, seq, now, gap, events)? else {
            return Err(format!(
                "an order this session did not place rests on Phoenix {}: {:?} {} lots at {} \
                 ticks (sequence {seq})",
                self.rules.symbol, row.side, row.initial_size_lots, row.price_ticks
            ));
        };
        let order = &self.orders[&id];
        if remaining > order.ledger.quantity {
            return Err(format!(
                "Phoenix order {id} rests {remaining} lots, more than its {}",
                order.ledger.quantity
            ));
        }
        if !makers.rows.is_empty() {
            makers.reported.insert(seq);
        }
        let done = order.ledger.quantity - remaining;
        if done > order.ledger.fills.executed() {
            let lots = done - order.ledger.fills.executed();
            self.fill_from_makers(&id, lots, format!("{seq}:{done}"), makers, now, events)?;
        }
        Ok(())
    }

    /// Fill `lots` of the resting order `id` from the delta's maker rows at
    /// its side and price, and what they do not cover as one fill named
    /// `fallback_id`, without a fee or a venue time.
    fn fill_from_makers(
        &mut self,
        id: &InternalOrderId,
        lots: u64,
        fallback_id: String,
        makers: &mut MakerRows,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        let order = &self.orders[id];
        let (side, ticks) = (order.ledger.side, order.price_ticks);
        let price = self.rules.price(ticks);
        let mut covered = 0;
        for fill in makers.draw(side, ticks, lots, price) {
            covered += fill.lots;
            self.fill(id, fill, FillLiquidity::Passive, now, events)?;
        }
        if covered < lots {
            if makers.delta {
                *self
                    .fallback_lots
                    .entry((side == Side::Buy, ticks))
                    .or_default() += lots - covered;
            }
            let fill = Fill {
                lots: lots - covered,
                price,
                id: fallback_id,
                fee: None,
                venue_ns: None,
            };
            self.fill(id, fill, FillLiquidity::Passive, now, events)?;
        }
        Ok(())
    }

    /// A taker fill identifies its transaction even before status polling
    /// confirms it. Match the remainder before considering an equally sized
    /// fresh order. A later landing cannot own this row.
    fn match_placing(
        &self,
        side: WireSide,
        price: u64,
        initial: u64,
        remaining: u64,
        slot: u64,
    ) -> Option<InternalOrderId> {
        let side = side_of(side);
        self.orders
            .iter()
            .filter(|(_, order)| {
                order.state == State::Placing
                    && order.placed_by.is_some()
                    && order.kind != PacketKind::ImmediateOrCancel
                    && order.ledger.side == side
                    && order.price_ticks == price
                    && order.unfilled() >= remaining
                    && (order.ledger.quantity == initial
                        || (order.kind == PacketKind::Limit && order.unfilled() >= initial))
                    && !self.landed_after(order.placed_by.as_deref(), slot)
            })
            .min_by_key(|(_, order)| {
                let signature = order.placed_by.as_deref();
                (
                    order.unfilled() != initial && order.ledger.quantity != initial,
                    order.ledger.fills.executed() == 0,
                    !self.landed_by(signature, slot),
                    self.tx_position(signature),
                )
            })
            .map(|(id, _)| id.clone())
    }

    fn accept(
        &mut self,
        id: &InternalOrderId,
        seq: Option<u64>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(id) else {
            return;
        };
        if order.ledger.venue().is_some() {
            return;
        }
        let venue_order_id: monte_core::VenueOrderId = match seq {
            Some(seq) => format!("{}:{seq}", order.price_ticks),
            None => order.placed_by.clone().unwrap_or_default(),
        }
        .into();
        order.ledger.state = crate::recovery::OrderState::Accepted(venue_order_id.clone());
        events.push(
            OrderEvent::Accepted {
                timestamp: now,
                internal_order_id: id.clone(),
                venue_order_id,
                transaction_hash: order.placed_by.clone(),
            }
            .into(),
        );
    }

    fn rest(
        &mut self,
        id: &InternalOrderId,
        seq: u64,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        self.accept(id, Some(seq), now, events);
        let order = self.orders.get_mut(id).expect("matched");
        order.state = State::Resting(seq);
        if order.cancel == Cancel::Deferred {
            self.deferred_ready.push(id.clone());
        }
        self.by_seq.insert(seq, id.clone());
    }

    fn fill(
        &mut self,
        id: &InternalOrderId,
        fill: Fill,
        liquidity: FillLiquidity,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        if fill.lots == 0 {
            return Ok(());
        }
        if !self.orders.contains_key(id) {
            return Err(format!(
                "a Phoenix fill arrived for order {id} after it settled"
            ));
        }
        self.accept(id, None, now, events);
        let order = self.orders.get_mut(id).expect("checked above");
        order
            .ledger
            .fills
            .execute(order.ledger.quantity, fill.lots)
            .map_err(|why| format!("Phoenix fill of order {id}: {why}"))?;
        let left_book = order.ledger.fills.executed() == order.ledger.quantity;
        let signed = order.sign() * fill.lots as i64;
        let side = order.ledger.side;
        let hash = order.placed_by.clone();
        let quantity = self.rules.quantity(fill.lots as i64);
        let event = OrderEvent::Filled {
            timestamp: fill.venue_ns.unwrap_or(now),
            internal_order_id: id.clone(),
            fill_id: fill.id,
            liquidity,
            side,
            price: fill.price,
            quantity,
            fee_quote: self.rules.fee(fill.price, quantity, liquidity, fill.fee),
            transaction_hash: hash,
            left_book,
        };
        events.push(match fill.venue_ns {
            Some(_) => VenueEvent::venue(event),
            None => event.into(),
        });
        self.expected_position += signed;
        if left_book {
            self.finish(id, now, events);
        }
        Ok(())
    }

    /// The order left the book, filled.
    fn finish(&mut self, id: &InternalOrderId, now: Timestamp, events: &mut Vec<VenueEvent>) {
        let Some(order) = self.orders.get_mut(id) else {
            return;
        };
        if let State::Resting(seq) = order.state {
            self.by_seq.remove(&seq);
            self.terminal_seqs.insert(seq);
        }
        order.state = State::Done;
        if order.cancel != Cancel::None {
            order.cancel = Cancel::None;
            events.push(cancel_rejected(now, id, RejectReason::OrderAlreadyFilled).into());
        }
    }

    /// The order `seq` left the book in a delta: what of it the delta's
    /// maker rows (or the row's own size) say filled, filled; the rest
    /// cancelled or expired. An order placed and closed within the delta
    /// rests under the row first.
    fn close(
        &mut self,
        seq: u64,
        row: &OrderRow,
        makers: &mut MakerRows,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        let Some(id) = self.row_order(row, seq, now, false, events)? else {
            return Ok(());
        };
        let order = &self.orders[&id];
        let (side, ticks) = (order.ledger.side, order.price_ticks);
        let unfilled = order.unfilled();
        // A closed row repeats the size that rested before it left, so what
        // it shows filled is only a lower bound.
        let remaining = parse_u64(&row.size_remaining_lots, "sizeRemainingLots")?;
        let shown = order
            .ledger
            .quantity
            .saturating_sub(remaining)
            .saturating_sub(order.ledger.fills.executed());
        let available = makers.available(side, ticks);
        // A close does not prove the order took any of the extra lots.
        // Another order at this price may have filled without a row.
        if available > shown
            && shown < unfilled
            && self
                .orders
                .iter()
                .any(|(other, candidate)| *other != id && candidate.can_make_at(side, ticks))
        {
            return Err(format!(
                "ambiguous Phoenix maker fill at {ticks} ticks while closing order {id}"
            ));
        }
        let lots = shown.max(available).min(unfilled);
        if lots > 0 {
            let fallback = format!("{seq}:{}", order.ledger.fills.executed() + lots);
            self.fill_from_makers(&id, lots, fallback, makers, now, events)?;
        }
        if self
            .orders
            .get(&id)
            .is_some_and(|order| order.state != State::Done)
        {
            self.end_unfilled(&id, now, events);
        }
        Ok(())
    }

    /// A single missing resting order can explain exactly the residual
    /// position change, including a partial fill followed by a cancel.
    fn close_unreported(
        &mut self,
        seq: u64,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        let Some(id) = self.by_seq.get(&seq).cloned() else {
            return Ok(());
        };
        let order = &self.orders[&id];
        let unfilled = order.unfilled();
        let drift = i128::from(self.venue_position) - i128::from(self.expected_position);
        let lots = drift * i128::from(order.sign());
        if !(0..=i128::from(unfilled)).contains(&lots) {
            return Err(format!(
                "missing Phoenix order {id} cannot explain position change {drift}"
            ));
        }
        let lots = lots as u64;
        if lots > 0 {
            let fill = Fill {
                lots,
                price: self.rules.price(order.price_ticks),
                id: format!("{seq}:{}", order.ledger.fills.executed() + lots),
                fee: None,
                venue_ns: None,
            };
            self.fill(&id, fill, FillLiquidity::Passive, now, events)?;
        }
        if lots < unfilled {
            self.end_unfilled(&id, now, events);
        }
        Ok(())
    }

    /// Maker rows no order row showed: fills of orders whose rows the
    /// delta left out, such as one placed and filled within it. Resting
    /// orders take them first, by sequence, then orders being placed, by
    /// unique attribution only. Send order does not imply landing order.
    fn apply_unrowed(
        &mut self,
        makers: &mut MakerRows,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), String> {
        while let Some(row) = makers.first_left() {
            let (side, ticks) = (row.side, row.ticks);
            let Some(id) = self.unrowed_match(side, ticks, &makers.reported)? else {
                return Err(format!(
                    "a Phoenix maker fill ({:?} {} lots at {ticks} ticks, fill {}) matches no \
                     order this session placed",
                    side,
                    row.left(),
                    row.id
                ));
            };
            let order = &self.orders[&id];
            let lots = order.unfilled();
            let fallback = format!("{}:unrowed", order.placed_by.clone().unwrap_or_default());
            self.fill_from_makers(
                &id,
                lots.min(makers.available(side, ticks)),
                fallback,
                makers,
                now,
                events,
            )?;
        }
        Ok(())
    }

    fn unrowed_match(
        &self,
        side: Side,
        ticks: u64,
        reported: &HashSet<u64>,
    ) -> Result<Option<InternalOrderId>, String> {
        let candidates = self
            .orders
            .iter()
            .filter(|(_, order)| order.can_make_at(side, ticks));
        let resting = candidates
            .clone()
            .filter_map(|(id, order)| match order.state {
                State::Resting(seq) if !reported.contains(&seq) => Some((seq, id)),
                _ => None,
            })
            // Phoenix numbers bids with inverted sequence numbers, so the
            // oldest bid has the highest.
            .min_by_key(|(seq, _)| if side == Side::Buy { !*seq } else { *seq })
            .map(|(_, id)| id.clone());
        if resting.is_some() {
            return Ok(resting);
        }
        let mut placing = candidates.filter(|(_, order)| {
            order.state == State::Placing
                && order.placed_by.is_some()
                && !self.landed_after(order.placed_by.as_deref(), self.message_slot)
        });
        let first = placing.next();
        if placing.next().is_some() {
            return Err(format!(
                "ambiguous Phoenix maker fill at {ticks} ticks across placements"
            ));
        }
        Ok(first.map(|(id, _)| id.clone()))
    }

    /// The order left the book with lots unfilled.
    fn end_unfilled(&mut self, id: &InternalOrderId, now: Timestamp, events: &mut Vec<VenueEvent>) {
        let Some(order) = self.orders.get_mut(id) else {
            return;
        };
        if let State::Resting(seq) = order.state {
            self.by_seq.remove(&seq);
            self.terminal_seqs.insert(seq);
        }
        order.state = State::Done;
        let hash = order.placed_by.clone();
        match std::mem::replace(&mut order.cancel, Cancel::None) {
            Cancel::Sent(signature) => events.push(
                OrderEvent::CancelAccepted {
                    timestamp: now,
                    internal_order_id: id.clone(),
                    transaction_hash: Some(signature),
                }
                .into(),
            ),
            Cancel::None => {
                self.accept(id, None, now, events);
                events.push(
                    OrderEvent::Expired {
                        timestamp: now,
                        internal_order_id: id.clone(),
                        transaction_hash: hash,
                    }
                    .into(),
                );
            }
            Cancel::Deferred | Cancel::Sending => {
                self.accept(id, None, now, events);
                events.push(
                    OrderEvent::Expired {
                        timestamp: now,
                        internal_order_id: id.clone(),
                        transaction_hash: hash,
                    }
                    .into(),
                );
                events.push(
                    cancel_rejected(
                        now,
                        id,
                        RejectReason::OrderNotLive(format!("Phoenix order {id} left the book")),
                    )
                    .into(),
                );
            }
        }
    }

    /// Settle what landed transactions left open once the stream has
    /// reported their slot and had [`STREAM_FLUSH_GRACE`] to flush it, and
    /// check the position. A stream that has not reached a landed slot
    /// within [`STREAM_LAG_LIMIT`] has lost the account.
    pub(crate) fn on_tick(
        &mut self,
        now: Timestamp,
        at: Instant,
    ) -> Result<Vec<VenueEvent>, String> {
        if let Some(error) = self.fatal.take() {
            return Err(error);
        }
        let mut events = Vec::new();
        let last_slot = self.last_slot;
        let mut due = Vec::new();
        for (index, tx) in self.txs.iter_mut().enumerate() {
            let Some((slot, landed_at)) = tx.landed else {
                continue;
            };
            if last_slot >= slot {
                let reached = *tx.stream_reached.get_or_insert(at);
                // A maker fill can come in a later delta than the taker's,
                // so even an IOC waits out the grace.
                if at.duration_since(reached) >= STREAM_FLUSH_GRACE {
                    due.push(index);
                }
            } else if at.duration_since(landed_at) >= STREAM_LAG_LIMIT {
                return Err(format!(
                    "the Phoenix traderState stream is at slot {last_slot}, short of slot {slot} \
                     where transaction {} landed {}s ago",
                    tx.signature,
                    STREAM_LAG_LIMIT.as_secs()
                ));
            }
        }
        // An order whose identical twin rests under a row the twin's
        // unlanded transaction cannot have placed waits: the row may be its.
        due.retain(|&index| {
            !self.txs[index]
                .ops
                .iter()
                .filter_map(|op| op.placed())
                .any(|id| self.twin_holds_row(id))
        });
        for index in due.into_iter().rev() {
            let tx = self.txs.remove(index);
            for op in &tx.ops {
                if let Some(id) = op.placed() {
                    self.settle_placed(id, tx.coalesced, now, &mut events);
                }
                for id in op.cancelled() {
                    let still_rests = self.orders.get(id).is_some_and(|order| {
                        matches!(order.state, State::Resting(_))
                            && order.cancel == Cancel::Sent(tx.signature.clone())
                    });
                    if still_rests {
                        self.clear_cancel(id);
                        events.push(
                            cancel_rejected(
                                now,
                                id,
                                RejectReason::VenueError(format!(
                                    "Phoenix order {id} still rests after its cancel {} landed",
                                    tx.signature
                                )),
                            )
                            .into(),
                        );
                    }
                }
            }
        }
        let txs = &self.txs;
        self.orders.retain(|id, order| {
            order.state != State::Done
                || txs
                    .iter()
                    .flat_map(|tx| tx.ops.iter())
                    .any(|op| op.placed() == Some(id))
        });
        self.check_drift(at)?;
        Ok(events)
    }

    /// A placed order the stream never showed resting once its slot was
    /// flushed: what filled as it was placed came in `tradeHistory`, and
    /// the rest did not stay on the book. A post-only order that never
    /// rested or filled was skipped by `PlaceMultiLimitOrder` (e.g. it
    /// crossed the book) and is reported as rejected.
    fn settle_placed(
        &mut self,
        id: &InternalOrderId,
        coalesced: bool,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(id) else {
            return;
        };
        if order.state != State::Placing {
            return;
        }
        if coalesced
            && order.kind == PacketKind::PostOnly
            && order.ledger.venue().is_none()
            && order.ledger.fills.executed() == 0
        {
            order.state = State::Done;
            order.ledger.state = crate::recovery::OrderState::Rejected;
            let hash = order.placed_by.clone();
            let pending_cancel = !matches!(
                std::mem::replace(&mut order.cancel, Cancel::None),
                Cancel::None
            );
            events.push(
                OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: id.clone(),
                    reason: RejectReason::PostOnlyWouldCross(
                        "Phoenix PlaceMultiLimitOrder skipped post-only order".to_string(),
                    ),
                    transaction_hash: hash,
                }
                .into(),
            );
            if pending_cancel {
                events.push(
                    cancel_rejected(
                        now,
                        id,
                        RejectReason::OrderNotLive(format!("Phoenix order {id} was never placed")),
                    )
                    .into(),
                );
            }
            return;
        }
        self.end_unfilled(id, now, events);
    }

    fn check_drift(&mut self, at: Instant) -> Result<(), String> {
        if self.venue_position == self.expected_position {
            self.drift_since = None;
            return Ok(());
        }
        let since = *self.drift_since.get_or_insert(at);
        if at.duration_since(since) >= POSITION_GRACE {
            return Err(format!(
                "Phoenix position is {}, but the fills add up to {}",
                self.rules.quantity(self.venue_position),
                self.rules.quantity(self.expected_position)
            ));
        }
        Ok(())
    }
}
