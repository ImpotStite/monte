use crate::market_data::{
    AddOrderUpdate, BookSnapshot, CancelOrderUpdate, ChangeOrderUpdate, MarketDataUpdate,
    MarketDataUpdatePayload, MarketUpdateHeader, OrderUpdate, PublicTradeUpdate, SnapshotUpdate,
    SourceEventType, TradeOrderUpdate,
};
use crate::{BlockchainAttrs, OrderBookUpdate, TradeUpdate};
use monte_core::{InstrumentId, Side};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AftermathPerpsSourceEventType {
    OrderBookSnapshot,
    /// An order's remaining size now rests on the book (`PostedOrder`).
    OrderPosted,
    /// A resting order left the book without trading (`CanceledOrder`).
    OrderCanceled,
    /// A resting order was filled by a taker: one `FilledMakerOrder` of a
    /// `FilledMakerOrders` event. Carries both the book reduction and the
    /// public trade print, or the print alone when the book does not hold
    /// the order (`PublicTradeUpdate::AftermathPerps`).
    MakerOrderFilled,
    /// A match took a resting order off the book without trading it: a
    /// `FilledMakerOrder` that filled nothing, as the venue emits for an
    /// order it finds expired, or one the taker's own account posted.
    MakerOrderRemoved,
}

/// One `FilledMakerOrder` that traded: a resting Aftermath Perps order filled
/// by a taker.
///
/// Carries the maker order's book reduction and the public trade print, so
/// one record mutates the book and prints a trade atomically. A taker that
/// sweeps several resting orders produces one of these per maker order, all
/// from one `FilledMakerOrders` Move event, so they share its checkpoint,
/// transaction index, and event index; `fill_index` tells them apart.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AftermathPerpsTradeOrderUpdate {
    pub order_book_update: OrderBookUpdate,
    pub trade_update: TradeUpdate,
    /// The fill's position within its `FilledMakerOrders` event, from zero.
    /// With the book update's `BlockchainAttrs` it identifies the fill.
    pub fill_index: u32,
    /// Maker order ID, unique within the market. It encodes the order's
    /// side, price, and time priority.
    #[serde(with = "crate::decimal_string")]
    pub order_id: u128,
    pub maker_account_id: u64,
    pub taker_account_id: u64,
    pub maker_side: Side,
    pub taker_side: Side,
    /// The maker order's limit price, which every fill of it trades at, with
    /// 9 decimals.
    pub price_raw: u64,
    pub price: f64,
    /// With 9 decimals.
    pub filled_size_raw: u64,
    pub filled_size: f64,
    /// Maker order size remaining after the fill. Zero when the order left
    /// the book, including a remainder the match removed without trading it.
    pub remaining_size_raw: u64,
    pub remaining_size: f64,
    pub notional: f64,
    /// The maker fee for this fill in quote units, as the venue charged it.
    /// Negative is a rebate.
    pub maker_fee_quote: f64,
}

/// One `FilledMakerOrder` that traded nothing: a match took a resting
/// Aftermath Perps order off the book without filling it.
///
/// It prints no trade. Like a fill it is one entry of a `FilledMakerOrders`
/// Move event, so `fill_index` tells it from the event's other entries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AftermathPerpsMakerOrderRemovedUpdate {
    pub order_book_update: OrderBookUpdate,
    /// The entry's position within its `FilledMakerOrders` event, from zero.
    pub fill_index: u32,
    #[serde(with = "crate::decimal_string")]
    pub order_id: u128,
    pub maker_account_id: u64,
    pub maker_side: Side,
    /// With 9 decimals.
    pub price_raw: u64,
    pub price: f64,
    /// The size the match took off the book, with 9 decimals.
    pub removed_size_raw: u64,
    pub removed_size: f64,
    /// What the order still rests with. Zero in every removal the venue is
    /// known to make, which takes the whole order.
    pub remaining_size_raw: u64,
    pub remaining_size: f64,
}

/// One `FilledMakerOrder` of an Aftermath Perps order the book does not hold,
/// as when the book started after the order was posted.
///
/// It is a public trade and changes no book: there is no order to reduce.
/// A bare `TradeUpdate` has no place on chain, so this carries the event's
/// `BlockchainAttrs` and the fill's `fill_index` beside it. Two fills of one
/// `FilledMakerOrders` event are told apart, and ordered, by
/// `(blockchain_attrs, fill_index)`, as the fills the book holds are.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AftermathPerpsUnheldOrderFillUpdate {
    pub trade_update: TradeUpdate,
    /// The `FilledMakerOrders` event's place on chain.
    pub blockchain_attrs: BlockchainAttrs,
    /// The fill's position within its `FilledMakerOrders` event, from zero.
    pub fill_index: u32,
    #[serde(with = "crate::decimal_string")]
    pub order_id: u128,
    pub maker_account_id: u64,
    pub taker_account_id: u64,
    pub taker_side: Side,
    /// With 9 decimals.
    pub price_raw: u64,
    pub price: f64,
    /// With 9 decimals.
    pub filled_size_raw: u64,
    pub filled_size: f64,
    pub notional: f64,
    /// The maker fee for this fill in quote units, as the venue charged it.
    /// Negative is a rebate.
    pub maker_fee_quote: f64,
}

impl MarketDataUpdate {
    pub fn aftermath_perps_order_book_snapshot(snapshot: BookSnapshot) -> Self {
        let header = MarketUpdateHeader::new(
            snapshot.timestamp,
            snapshot.instrument.clone(),
            SourceEventType::AftermathPerps(AftermathPerpsSourceEventType::OrderBookSnapshot),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)),
        )
    }

    /// Build an order add or cancel from an Aftermath Perps `PostedOrder` or
    /// `CanceledOrder`. Reuses the generic `BookUpdate` order variants; the
    /// source event type records which event produced it. An update that
    /// leaves the order with nothing is a removal, whatever produced it.
    pub fn aftermath_perps_order_update(
        instrument: impl Into<InstrumentId>,
        source_event_type: AftermathPerpsSourceEventType,
        update: OrderBookUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.book_update.timestamp,
            instrument,
            SourceEventType::AftermathPerps(source_event_type),
        );
        let payload = match source_event_type {
            AftermathPerpsSourceEventType::OrderPosted => {
                MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(update)))
            }
            _ if update.order_qty_after <= 0.0 => MarketDataUpdatePayload::Order(
                OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(update)),
            ),
            _ => MarketDataUpdatePayload::Order(OrderUpdate::Change(
                ChangeOrderUpdate::BookUpdate(update),
            )),
        };
        Self::new(header, payload)
    }

    pub fn aftermath_perps_maker_order_filled(
        instrument: impl Into<InstrumentId>,
        update: AftermathPerpsTradeOrderUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.order_book_update.book_update.timestamp,
            instrument,
            SourceEventType::AftermathPerps(AftermathPerpsSourceEventType::MakerOrderFilled),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(update)),
        )
    }

    pub fn aftermath_perps_maker_order_removed(
        instrument: impl Into<InstrumentId>,
        update: AftermathPerpsMakerOrderRemovedUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.order_book_update.book_update.timestamp,
            instrument,
            SourceEventType::AftermathPerps(AftermathPerpsSourceEventType::MakerOrderRemoved),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::AftermathPerps(
                update,
            ))),
        )
    }

    /// A fill of an order the book does not hold: a public trade that keeps
    /// its place on chain and its position within its event.
    pub fn aftermath_perps_unheld_order_filled(
        instrument: impl Into<InstrumentId>,
        update: AftermathPerpsUnheldOrderFillUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.trade_update.timestamp,
            instrument,
            SourceEventType::AftermathPerps(AftermathPerpsSourceEventType::MakerOrderFilled),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::AftermathPerps(update)),
        )
    }
}
