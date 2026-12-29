//! Conversion at the consumer boundary; archives and NATS retain venue units.
use monte_engine::{
    AccountTradeUpdate, AddOrderUpdate, CancelOrderUpdate, ChangeOrderUpdate, LevelUpdate,
    MarketDataPacket, MarketDataUpdate, MarketDataUpdatePayload, OrderUpdate, PublicTradeUpdate,
    SnapshotUpdate, TradeOrderUpdate,
};
use monte_feed::{BookUpdate, OrderBookUpdate};

/// Convert every decoded quantity in `packet` into underlying units. Reuses the
/// packet's allocation; prices and raw wire fields are left untouched.
pub(crate) fn scale_packet(packet: MarketDataPacket, multiplier: f64) -> MarketDataPacket {
    if multiplier == 1.0 {
        return packet;
    }
    packet.map_updates(|update| scale_update(update, multiplier))
}

fn scale_book(update: &mut BookUpdate, multiplier: f64) {
    update.qty_before *= multiplier;
    update.qty_after *= multiplier;
}

fn scale_order(update: &mut OrderBookUpdate, multiplier: f64) {
    scale_book(&mut update.book_update, multiplier);
    update.order_qty_after *= multiplier;
}

pub(crate) fn scale_update(update: &mut MarketDataUpdate, multiplier: f64) {
    match &mut update.payload {
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
            for level in snapshot.bids.iter_mut().chain(&mut snapshot.asks) {
                level.scale_quantities(multiplier);
            }
        }
        MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(update)) => {
            scale_book(update, multiplier)
        }
        MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(update)) => {
            for level in &mut update.updates {
                scale_book(level, multiplier);
            }
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(update)))
        | MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(
            update,
        )))
        | MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(
            update,
        ))) => scale_order(update, multiplier),
        MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(update))) => {
            scale_order(&mut update.order_book_update, multiplier);
            update.size *= multiplier;
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(update))) => {
            scale_order(&mut update.order_book_update, multiplier);
            update.size *= multiplier;
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::AftermathPerps(
            update,
        ))) => {
            scale_order(&mut update.order_book_update, multiplier);
            update.removed_size *= multiplier;
            update.remaining_size *= multiplier;
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(update)) => {
            scale_order(&mut update.order_book_update, multiplier);
            update.trade_update.size *= multiplier;
            update.filled_size *= multiplier;
            update.remaining_size *= multiplier;
            update.notional *= multiplier;
            update.maker_fee_quote *= multiplier;
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
            scale_order(&mut update.order_book_update, multiplier);
            update.trade_update.size *= multiplier;
            update.filled_size *= multiplier;
            update.remaining_size *= multiplier;
            update.notional *= multiplier;
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
            scale_order(&mut update.order_book_update, multiplier);
            update.trade_update.size *= multiplier;
            update.filled_size *= multiplier;
            update.remaining_size *= multiplier;
            update.notional *= multiplier;
            update.maker_fee_quote *= multiplier;
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
            scale_order(&mut update.order_book_update, multiplier);
            update.trade_update.size *= multiplier;
            update.filled_size *= multiplier;
            update.remaining_size *= multiplier;
            update.notional *= multiplier;
            // The fee is quote-denominated and scales with the quantity it was
            // charged on; the raw wire fields stay in venue units.
            if let Some(fee_quote) = &mut update.fee_quote {
                *fee_quote *= multiplier;
            }
        }
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::AftermathPerps(update)) => {
            update.trade_update.size *= multiplier;
            update.filled_size *= multiplier;
            update.notional *= multiplier;
            update.maker_fee_quote *= multiplier;
        }
        MarketDataUpdatePayload::Scalar(_) => {}
        MarketDataUpdatePayload::PublicTrade(
            trade @ (PublicTradeUpdate::TradeUpdate(_)
            | PublicTradeUpdate::KalshiBlock(_)
            | PublicTradeUpdate::Rpi(_)
            | PublicTradeUpdate::Binance(_)
            | PublicTradeUpdate::Bybit(_)
            | PublicTradeUpdate::Okx(_)
            | PublicTradeUpdate::Coinbase(_)
            | PublicTradeUpdate::Hyperliquid(_)
            | PublicTradeUpdate::Gum(_)
            | PublicTradeUpdate::Bulk(_)
            | PublicTradeUpdate::Lighter(_)),
        ) => {
            trade.trade_update_mut().size *= multiplier;
        }
        MarketDataUpdatePayload::AccountTrade(AccountTradeUpdate::TradeUpdate(update)) => {
            update.size *= multiplier
        }
        MarketDataUpdatePayload::OrderLifecycle(update) => match *update {},
    }
}
