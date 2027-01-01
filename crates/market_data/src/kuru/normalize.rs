use anyhow::{Context, Result};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{
    BookSnapshot, KuruAddOrderUpdate, KuruCancelOrderUpdate, KuruSourceEventType,
    KuruTradeOrderUpdate, MarketDataUpdate,
};
use monte_feed::{
    BlockchainAttrs, BookOrder, BookUpdate, CrossingEvidence, FeedBookLevel, OrderBookUpdate,
    TradeUpdate,
};
use monte_feed::{OrderKeyedBook, remove_orders_crossed_by};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub(crate) enum KuruBookEventKind {
    Snapshot { orders: Vec<KuruRestingOrder> },
    Incremental { action: KuruIncrementalAction },
}

#[derive(Clone, Debug)]
pub(crate) enum KuruIncrementalAction {
    OrderCreated(KuruOrderCreatedAction),
    OrderCanceled(KuruOrderCanceledAction),
    Trade(KuruTradeAction),
}

#[derive(Clone, Debug)]
pub(crate) struct KuruOrderCreatedAction {
    pub(crate) source_event_type: KuruSourceEventType,
    pub(crate) resting_order: KuruRestingOrder,
    pub(crate) owner: String,
    pub(crate) price_raw: i64,
    pub(crate) size_raw: String,
    pub(crate) flipped_id: i64,
    pub(crate) flipped_price_raw: i64,
    pub(crate) flipped_price: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct KuruOrderCanceledAction {
    pub(crate) order_id: i64,
    pub(crate) owner: String,
    pub(crate) side: Side,
    pub(crate) price_raw: i64,
    pub(crate) price: f64,
    pub(crate) size_raw: String,
    pub(crate) size: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct KuruTradeAction {
    pub(crate) order_id: i64,
    pub(crate) taker_side: Side,
    pub(crate) price: f64,
    pub(crate) maker: String,
    pub(crate) taker: String,
    pub(crate) price_raw: String,
    pub(crate) filled_size_raw: String,
    pub(crate) filled_size: f64,
    pub(crate) remaining_size_raw: String,
    pub(crate) remaining_size: f64,
    pub(crate) notional: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct KuruRestingOrder {
    pub(crate) order_id: i64,
    pub(crate) side: Side,
    pub(crate) price: f64,
    pub(crate) size: f64,
}

#[derive(Clone, Default)]
pub(crate) struct KuruBookState {
    orders: BTreeMap<i64, KuruRestingOrder>,
}

impl KuruBookState {
    pub(crate) fn from_orders(orders: impl IntoIterator<Item = KuruRestingOrder>) -> Self {
        Self {
            orders: orders
                .into_iter()
                .map(|order| (order.order_id, order))
                .collect(),
        }
    }

    #[cfg(test)]
    pub(crate) fn insert_order(&mut self, order: KuruRestingOrder) {
        self.orders.insert(order.order_id, order);
    }

    pub(crate) fn apply_to_updates(
        &mut self,
        event: KuruBookEventKind,
        timestamp_ns: i64,
        blockchain_attrs: Option<BlockchainAttrs>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(timestamp_ns).context("market-data timestamp is negative")?;
        match event {
            KuruBookEventKind::Snapshot { orders } => {
                self.orders = orders
                    .into_iter()
                    .map(|order| (order.order_id, order))
                    .collect();
                Ok(vec![MarketDataUpdate::kuru_order_book_snapshot(
                    BookSnapshot::new(
                        timestamp,
                        instrument,
                        self.feed_levels(Side::Buy),
                        self.feed_levels(Side::Sell),
                    ),
                )])
            }
            KuruBookEventKind::Incremental { action } => {
                self.apply_incremental_action(action, timestamp, blockchain_attrs, instrument)
            }
        }
    }

    pub(crate) fn apply_incremental_action(
        &mut self,
        action: KuruIncrementalAction,
        timestamp: Timestamp,
        blockchain_attrs: Option<BlockchainAttrs>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        // Crossing evidence invalidates resting orders even if their cancel was
        // lost. Drop them here so this book's snapshots stay clean, but emit
        // nothing: every consumer's feed applies the same rule itself (see
        // `Feed::remove_stale_orders`) and logs what it removed.
        if let Some(evidence) = action.crossing_evidence() {
            remove_orders_crossed_by(self, evidence);
        }
        self.apply_observed_action(action, timestamp, blockchain_attrs, instrument)
    }

    fn apply_observed_action(
        &mut self,
        action: KuruIncrementalAction,
        timestamp: Timestamp,
        blockchain_attrs: Option<BlockchainAttrs>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        match action {
            KuruIncrementalAction::OrderCreated(action) => {
                let order = action.resting_order;
                let side = order.side;
                let price = order.price;
                let order_id = order.order_id;
                let order_size = order.size;
                let qty_before = self.quantity_at(side, price);
                let replaced = self.orders.insert(order_id, order);
                let qty_after = self.quantity_at(side, price);
                let previous_location = previous_order_location(replaced.as_ref(), side, price);
                let order_book_update = order_book_update_with_attrs(
                    timestamp,
                    side,
                    price,
                    qty_before,
                    qty_after,
                    order_id,
                    order_size,
                    previous_location,
                    blockchain_attrs,
                );
                Ok(vec![MarketDataUpdate::kuru_add_order(
                    instrument,
                    action.source_event_type,
                    KuruAddOrderUpdate {
                        order_book_update,
                        order_id,
                        owner: action.owner,
                        side,
                        price_raw: action.price_raw,
                        price,
                        size_raw: action.size_raw,
                        size: order_size,
                        flipped_id: action.flipped_id,
                        flipped_price_raw: action.flipped_price_raw,
                        flipped_price: action.flipped_price,
                    },
                )])
            }
            KuruIncrementalAction::OrderCanceled(action) => {
                let Some(order) = self.orders.remove(&action.order_id) else {
                    return Ok(Vec::new());
                };
                let qty_after = self.quantity_at(order.side, order.price);
                let order_book_update = order_book_update_with_attrs(
                    timestamp,
                    order.side,
                    order.price,
                    qty_after + order.size,
                    qty_after,
                    order.order_id,
                    0.0,
                    None,
                    blockchain_attrs,
                );
                Ok(vec![MarketDataUpdate::kuru_cancel_order(
                    instrument,
                    KuruCancelOrderUpdate {
                        order_book_update,
                        order_id: action.order_id,
                        owner: action.owner,
                        side: action.side,
                        price_raw: action.price_raw,
                        price: action.price,
                        size_raw: action.size_raw,
                        size: action.size,
                    },
                )])
            }
            KuruIncrementalAction::Trade(action) => {
                let previous_order = self.orders.get(&action.order_id).cloned();
                let side = previous_order
                    .as_ref()
                    .map(|order| order.side)
                    .unwrap_or_else(|| opposite_side(action.taker_side));
                let price = previous_order
                    .as_ref()
                    .map(|order| order.price)
                    .unwrap_or(action.price);
                let order_id = action.order_id;
                let order_size = action.remaining_size;
                let qty_before = self.quantity_at(side, price);
                let updated_order = KuruRestingOrder {
                    order_id,
                    side,
                    price,
                    size: action.remaining_size,
                };
                let replaced = if action.remaining_size > 0.0 {
                    self.orders.insert(order_id, updated_order)
                } else {
                    self.orders.remove(&order_id)
                };
                let qty_after = self.quantity_at(side, price);
                let previous_location = previous_order_location(replaced.as_ref(), side, price);
                let order_book_update = order_book_update_with_attrs(
                    timestamp,
                    side,
                    price,
                    qty_before,
                    qty_after,
                    order_id,
                    order_size,
                    previous_location,
                    blockchain_attrs,
                );
                let trade_update = TradeUpdate::new(
                    timestamp,
                    action.taker_side,
                    action.price,
                    action.filled_size,
                );
                Ok(vec![MarketDataUpdate::kuru_trade_order(
                    instrument,
                    KuruTradeOrderUpdate {
                        order_book_update,
                        trade_update,
                        order_id,
                        maker: action.maker,
                        taker: action.taker,
                        maker_side: side,
                        taker_side: action.taker_side,
                        price_raw: action.price_raw,
                        price: action.price,
                        filled_size_raw: action.filled_size_raw,
                        filled_size: action.filled_size,
                        remaining_size_raw: action.remaining_size_raw,
                        remaining_size: action.remaining_size,
                        notional: action.notional,
                    },
                )])
            }
        }
    }

    fn quantity_at(&self, side: Side, price: f64) -> f64 {
        self.orders
            .values()
            .filter(|order| order.side == side && order.price == price)
            .map(|order| order.size)
            .sum()
    }

    /// The book as it stands, without applying an event to it, so the engine
    /// can publish a snapshot on a minute boundary or when a market joins.
    pub(crate) fn book_snapshot(
        &self,
        timestamp_ns: i64,
        instrument: InstrumentId,
    ) -> Result<MarketDataUpdate> {
        let timestamp =
            Timestamp::try_from(timestamp_ns).context("market-data timestamp is negative")?;
        Ok(MarketDataUpdate::kuru_order_book_snapshot(
            BookSnapshot::new(
                timestamp,
                instrument,
                self.feed_levels(Side::Buy),
                self.feed_levels(Side::Sell),
            ),
        ))
    }

    fn feed_levels(&self, side: Side) -> Vec<FeedBookLevel> {
        // Gather each level's orders before building it: a level holds its
        // orders in a shared slice, which one `push` at a time rebuilds per
        // order.
        let mut levels: Vec<(f64, Vec<BookOrder>)> = Vec::new();
        for order in self.orders.values().filter(|order| order.side == side) {
            let book_order = BookOrder::new(order.order_id.to_string(), order.size);
            match levels.iter_mut().find(|(price, _)| *price == order.price) {
                Some((_, orders)) => orders.push(book_order),
                None => levels.push((order.price, vec![book_order])),
            }
        }
        let mut levels: Vec<FeedBookLevel> = levels
            .into_iter()
            .map(|(price, orders)| FeedBookLevel::new(price, orders))
            .collect();

        match side {
            Side::Buy => levels.sort_by(|left, right| {
                right
                    .price
                    .partial_cmp(&left.price)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
            Side::Sell => levels.sort_by(|left, right| {
                left.price
                    .partial_cmp(&right.price)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
        }
        levels
    }
}

fn previous_order_location(
    previous: Option<&KuruRestingOrder>,
    next_side: Side,
    next_price: f64,
) -> Option<(Side, f64)> {
    previous.and_then(|order| {
        (order.side != next_side || order.price != next_price).then_some((order.side, order.price))
    })
}

fn order_book_update_with_attrs(
    timestamp: Timestamp,
    side: Side,
    price: f64,
    qty_before: f64,
    qty_after: f64,
    order_id: i64,
    order_qty_after: f64,
    previous_order_location: Option<(Side, f64)>,
    blockchain_attrs: Option<BlockchainAttrs>,
) -> OrderBookUpdate {
    let mut update = OrderBookUpdate::new(
        BookUpdate::new(timestamp, side, price, qty_before, qty_after),
        order_id.to_string(),
        order_qty_after,
    );
    if let Some((previous_side, previous_price)) = previous_order_location {
        update = update.with_previous_order_location(previous_side, previous_price);
    }
    if let Some(attrs) = blockchain_attrs {
        update.with_blockchain_attrs(attrs)
    } else {
        update
    }
}

fn opposite_side(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

impl KuruIncrementalAction {
    /// What the action proves about the rest of the book: a trade's price, or
    /// a created order's resting side and price. A cancel proves nothing.
    pub(super) fn crossing_evidence(&self) -> Option<CrossingEvidence> {
        match self {
            Self::OrderCreated(action) => Some(CrossingEvidence::RestingOrder {
                side: action.resting_order.side,
                price: action.resting_order.price,
            }),
            Self::Trade(action) => Some(CrossingEvidence::Trade {
                price: action.price,
            }),
            Self::OrderCanceled(_) => None,
        }
    }
}

impl OrderKeyedBook for KuruBookState {
    type OrderKey = i64;

    fn resting_orders(&self) -> impl Iterator<Item = (&i64, Side, f64)> {
        self.orders
            .iter()
            .map(|(id, order)| (id, order.side, order.price))
    }

    fn remove_stale_order(&mut self, key: &i64) {
        self.orders.remove(key);
    }
}

#[cfg(test)]
#[path = "normalize_tests.rs"]
mod tests;
