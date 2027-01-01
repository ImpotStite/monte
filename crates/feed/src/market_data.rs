pub use crate::aftermath_perps::{
    AftermathPerpsMakerOrderRemovedUpdate, AftermathPerpsSourceEventType,
    AftermathPerpsTradeOrderUpdate, AftermathPerpsUnheldOrderFillUpdate,
};
pub use crate::source_exchange::SourceExchange;
use crate::{
    BookCurves, BookUpdate, CrossingEvidence, FeedBookLevel, MultiLevelBookUpdate, OrderBookUpdate,
    ScalarUpdate, TradeUpdate,
};
use monte_core::{InstrumentId, Side, Timestamp};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub timestamp: Timestamp,
    pub instrument: InstrumentId,
    pub bids: Vec<FeedBookLevel>,
    pub asks: Vec<FeedBookLevel>,
    /// The curve range each level covers, for a book drawn from an AMM pool;
    /// `None` for every other venue's, and in envelopes from before it
    /// existed. See `monte_feed::CurveRange`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curves: Option<Box<BookCurves>>,
}

impl BookSnapshot {
    pub fn new<Bids, Asks, BidLevel, AskLevel>(
        timestamp: Timestamp,
        instrument: impl Into<InstrumentId>,
        bids: Bids,
        asks: Asks,
    ) -> Self
    where
        Bids: IntoIterator<Item = BidLevel>,
        BidLevel: Into<FeedBookLevel>,
        Asks: IntoIterator<Item = AskLevel>,
        AskLevel: Into<FeedBookLevel>,
    {
        Self {
            timestamp,
            instrument: instrument.into(),
            bids: bids.into_iter().map(Into::into).collect(),
            asks: asks.into_iter().map(Into::into).collect(),
            curves: None,
        }
    }

    /// The snapshot, with the curve range each level drawn from an AMM pool
    /// covers.
    pub fn with_curves(mut self, curves: BookCurves) -> Self {
        self.curves = Some(Box::new(curves));
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GenericSourceEventType {
    /// A venue snapshot: a full book image the venue sent.
    BookSnapshot,
    /// A recorder's book snapshot, as live consumers receive it. Replay keeps
    /// the venue's own `OrderBookSnapshot` type instead.
    RecorderBookSnapshot,
    LevelUpdate,
    PublicTrade,
    OrderAdded,
    OrderChanged,
    OrderCanceled,
    Scalar,
    /// A valid empty venue book, distinct from an empty gap marker.
    EmptyBookSeed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KuruSourceEventType {
    OrderBookSnapshot,
    OrderCreated,
    FlipOrderCreated,
    FlippedOrderCreated,
    OrderCanceled,
    Trade,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kuru2SourceEventType {
    OrderBookSnapshot,
    /// A live `BookUpdatesPacked` record: an order now rests on the book.
    OrderPlaced,
    /// A non-live `BookUpdatesPacked` record: an order's remaining size left
    /// the book without trading (cancel, replace, self-match cleanup, protocol
    /// cancel).
    OrderRemoved,
    /// An active `TradesPacked` record: a resting order was filled.
    Trade,
    /// A passive band's inventory changed, so its displayed depth did.
    PassiveBandUpdated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrystalSourceEventType {
    OrderBookSnapshot,
    /// A resting limit order was placed (`OrdersUpdated` add entry).
    OrderPlaced,
    /// A resting order was fully removed (`OrdersUpdated` cancel entry).
    OrderCanceled,
    /// A resting order's size was reduced (`OrdersUpdated` decrease entry).
    OrderDecreased,
    /// A resting maker order was consumed by a taker (`Fill` event). Carries
    /// both the book reduction and the public trade print.
    Fill,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceEventType {
    Generic(GenericSourceEventType),
    AftermathPerps(AftermathPerpsSourceEventType),
    Kuru(KuruSourceEventType),
    Kuru2(Kuru2SourceEventType),
    Crystal(CrystalSourceEventType),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketUpdateHeader {
    pub timestamp_ns: Timestamp,
    pub instrument: InstrumentId,
    pub source_exchange: SourceExchange,
    pub source_event_type: SourceEventType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_received_timestamp_ns: Option<Timestamp>,
    /// The venue's own time for the event, where it has one: set by replay
    /// from an off-chain venue's archive, and by the Hyperliquid recorder on
    /// the whole updates it publishes live. Used for venue-time simulation
    /// and matching Kraken Futures prints to level changes. `None` on chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub venue_timestamp_ns: Option<Timestamp>,
    /// Original Pendle curve time when live delivery or replay restamps
    /// the update. This clock prices the book but never schedules orders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curve_timestamp_ns: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_message_id: Option<String>,
}

impl MarketUpdateHeader {
    pub fn new(
        timestamp_ns: Timestamp,
        instrument: impl Into<InstrumentId>,
        source_event_type: SourceEventType,
    ) -> Self {
        let instrument = instrument.into();
        Self {
            timestamp_ns,
            source_exchange: SourceExchange::from_instrument(&instrument),
            instrument,
            source_event_type,
            source_received_timestamp_ns: None,
            venue_timestamp_ns: None,
            curve_timestamp_ns: None,
            writer_sequence: None,
            source_sequence: None,
            source_message_id: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MarketDataUpdatePayload {
    Snapshot(SnapshotUpdate),
    Level(LevelUpdate),
    Order(OrderUpdate),
    TradeOrder(TradeOrderUpdate),
    PublicTrade(PublicTradeUpdate),
    AccountTrade(AccountTradeUpdate),
    OrderLifecycle(OrderLifecycleUpdate),
    Scalar(ScalarUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SnapshotUpdate {
    BookSnapshot(BookSnapshot),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum LevelUpdate {
    BookUpdate(BookUpdate),
    MultiLevelBookUpdate(MultiLevelBookUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum OrderUpdate {
    Add(AddOrderUpdate),
    Change(ChangeOrderUpdate),
    Cancel(CancelOrderUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AddOrderUpdate {
    Kuru(KuruAddOrderUpdate),
    BookUpdate(OrderBookUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ChangeOrderUpdate {
    BookUpdate(OrderBookUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum CancelOrderUpdate {
    Kuru(KuruCancelOrderUpdate),
    BookUpdate(OrderBookUpdate),
    AftermathPerps(AftermathPerpsMakerOrderRemovedUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TradeOrderUpdate {
    AftermathPerps(AftermathPerpsTradeOrderUpdate),
    Kuru(KuruTradeOrderUpdate),
    Kuru2(Kuru2TradeOrderUpdate),
    Crystal(CrystalTradeOrderUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum PublicTradeUpdate {
    TradeUpdate(TradeUpdate),
    AftermathPerps(AftermathPerpsUnheldOrderFillUpdate),
    Binance(BinanceTradeUpdate),
    Bybit(BybitTradeUpdate),
    Okx(OkxTradeUpdate),
    Coinbase(CoinbaseTradeUpdate),
    Hyperliquid(HyperliquidTradeUpdate),
    Gum(GumTradeUpdate),
    Bulk(BulkTradeUpdate),
    Lighter(LighterTradeUpdate),
    /// A negotiated print visible to signals but outside the resting book.
    KalshiBlock(TradeUpdate),
    /// A Binance, Bitget or KuCoin trade that filled a Retail Price Improvement order,
    /// which the recorded book leaves out. Their other trades keep their types,
    /// so a consumer built before this variant still reads them.
    Rpi(TradeUpdate),
}

impl PublicTradeUpdate {
    /// Off-book prints still reach trade signals, but cannot consume visible
    /// liquidity. The only simulated orders they can fill are those priced
    /// better than an RPI trade ([`Self::is_rpi_trade`]). Older archives may
    /// lack flags.
    pub fn is_book_trade(&self) -> bool {
        match self {
            Self::KalshiBlock(_) | Self::Rpi(_) => false,
            Self::Bybit(t) => t.block_trade != Some(true) && t.rpi != Some(true),
            Self::Okx(t) => t.rpi != Some(true),
            // BULK reason_code: 0=normal, 1=liquidation, 2=adl, 3=liquidation_sweep, 4=market_closed.
            // The liquidated account's position is first reduced at a reserve-adjusted price
            // (`1=liquidation`, off-book) before protected execution sweeps resting liquidity
            // (`3=liquidation_sweep`, on-book). Live recordings have confirmed `1` as an
            // off-book liquidation print; codes `2`, `3`, and `4` follow the documentation.
            Self::Bulk(t) => matches!(t.reason_code, 0 | 3),
            _ => true,
        }
    }

    /// An off-book trade that filled a Retail Price Improvement (RPI) order.
    /// Its taker could also have matched ordinary resting orders, unlike the
    /// parties to a negotiated block trade.
    pub fn is_rpi_trade(&self) -> bool {
        match self {
            Self::Bybit(t) => t.rpi == Some(true) && t.block_trade != Some(true),
            Self::Okx(t) => t.rpi == Some(true),
            Self::Rpi(_) => true,
            _ => false,
        }
    }

    pub fn trade_update(&self) -> &TradeUpdate {
        match self {
            Self::TradeUpdate(update) | Self::KalshiBlock(update) | Self::Rpi(update) => update,
            Self::AftermathPerps(update) => &update.trade_update,
            Self::Binance(update) => &update.trade_update,
            Self::Bybit(update) => &update.trade_update,
            Self::Okx(update) => &update.trade_update,
            Self::Coinbase(update) => &update.trade_update,
            Self::Hyperliquid(update) => &update.trade_update,
            Self::Gum(update) => &update.trade_update,
            Self::Bulk(update) => &update.trade_update,
            Self::Lighter(update) => &update.trade_update,
        }
    }

    pub fn trade_update_mut(&mut self) -> &mut TradeUpdate {
        match self {
            Self::TradeUpdate(update) | Self::KalshiBlock(update) | Self::Rpi(update) => update,
            Self::AftermathPerps(update) => &mut update.trade_update,
            Self::Binance(update) => &mut update.trade_update,
            Self::Bybit(update) => &mut update.trade_update,
            Self::Okx(update) => &mut update.trade_update,
            Self::Coinbase(update) => &mut update.trade_update,
            Self::Hyperliquid(update) => &mut update.trade_update,
            Self::Gum(update) => &mut update.trade_update,
            Self::Bulk(update) => &mut update.trade_update,
            Self::Lighter(update) => &mut update.trade_update,
        }
    }

    pub fn into_trade_update(self) -> TradeUpdate {
        match self {
            Self::TradeUpdate(update) | Self::KalshiBlock(update) | Self::Rpi(update) => update,
            Self::AftermathPerps(update) => update.trade_update,
            Self::Binance(update) => update.trade_update,
            Self::Bybit(update) => update.trade_update,
            Self::Okx(update) => update.trade_update,
            Self::Coinbase(update) => update.trade_update,
            Self::Hyperliquid(update) => update.trade_update,
            Self::Gum(update) => update.trade_update,
            Self::Bulk(update) => update.trade_update,
            Self::Lighter(update) => update.trade_update,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct BinanceTradeUpdate {
    pub trade_update: TradeUpdate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buyer_is_maker: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct BybitTradeUpdate {
    pub trade_update: TradeUpdate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_trade: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpi: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct OkxTradeUpdate {
    pub trade_update: TradeUpdate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpi: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct CoinbaseTradeUpdate {
    pub trade_update: TradeUpdate,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::decimal_string::option"
    )]
    pub taker_order_id: Option<u128>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::decimal_string::option"
    )]
    pub maker_order_id: Option<u128>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct HyperliquidTradeUpdate {
    pub trade_update: TradeUpdate,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::hex_bytes::option"
    )]
    pub tx_hash: Option<[u8; 32]>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::hex_bytes::option"
    )]
    pub buyer: Option<[u8; 20]>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::hex_bytes::option"
    )]
    pub seller: Option<[u8; 20]>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GumTradeUpdate {
    pub trade_update: TradeUpdate,
    /// Transaction signature shared by all fills in the transaction.
    pub trade_id: String,
    pub buyer: String,
    pub seller: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BulkTradeUpdate {
    pub trade_update: TradeUpdate,
    pub maker: String,
    pub taker: String,
    pub maker_fee: f64,
    pub taker_fee: f64,
    /// 0=normal, 1=liquidation, 2=adl, 3=liquidation_sweep, 4=market_closed.
    pub reason_code: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LighterTradeUpdate {
    /// Original Lighter type, including liquidation and future venue values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade_type: Option<String>,
    /// Exchange trade ID. Older live publishers omitted it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade_id: Option<u64>,
    pub trade_update: TradeUpdate,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::hex_bytes::option"
    )]
    pub tx_hash: Option<[u8; 40]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_maker_ask: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_account_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bid_account_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_order_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bid_order_id: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AccountTradeUpdate {
    TradeUpdate(TradeUpdate),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum OrderLifecycleUpdate {}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruAddOrderUpdate {
    pub order_book_update: OrderBookUpdate,
    pub order_id: i64,
    pub owner: String,
    pub side: Side,
    pub price_raw: i64,
    pub price: f64,
    pub size_raw: String,
    pub size: f64,
    pub flipped_id: i64,
    pub flipped_price_raw: i64,
    pub flipped_price: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruCancelOrderUpdate {
    pub order_book_update: OrderBookUpdate,
    pub order_id: i64,
    pub owner: String,
    pub side: Side,
    pub price_raw: i64,
    pub price: f64,
    pub size_raw: String,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruTradeOrderUpdate {
    pub order_book_update: OrderBookUpdate,
    pub trade_update: TradeUpdate,
    pub order_id: i64,
    pub maker: String,
    pub taker: String,
    pub maker_side: Side,
    pub taker_side: Side,
    pub price_raw: String,
    pub price: f64,
    pub filled_size_raw: String,
    pub filled_size: f64,
    pub remaining_size_raw: String,
    pub remaining_size: f64,
    pub notional: f64,
}

/// One active `TradesPacked` record: a resting KURU2 order filled by a taker.
///
/// Carries the maker order's book reduction and the public trade print, so one
/// record mutates the book and prints a trade atomically. A taker that sweeps
/// several resting orders produces one of these per maker order. Passive-band
/// fills are not maker orders and print as plain trades instead.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Kuru2TradeOrderUpdate {
    pub order_book_update: OrderBookUpdate,
    pub trade_update: TradeUpdate,
    /// Market-local fill id, monotonic and unique within the market.
    pub trade_id: u64,
    /// Maker order id, unique within the market.
    pub order_id: u64,
    pub maker_account_id: u64,
    /// The account the taker action ran for.
    pub taker_account_id: u64,
    pub maker_side: Side,
    pub taker_side: Side,
    pub price_raw: u64,
    pub price: f64,
    #[serde(with = "crate::decimal_string")]
    pub filled_size_raw: u128,
    pub filled_size: f64,
    /// Maker order size remaining after the fill. Zero when the order left the
    /// book, including a dust remainder it could not execute.
    #[serde(with = "crate::decimal_string")]
    pub remaining_size_raw: u128,
    pub remaining_size: f64,
    pub notional: f64,
    /// The maker's fee rate snapshotted on the order, in units of 1e-7.
    pub maker_fee_pps: u32,
    /// The maker fee for this fill in quote units, as the contract floors it.
    pub maker_fee_quote: f64,
}

/// A resting Crystal maker order consumed by a taker (a `Fill` chain event).
///
/// Carries both the book reduction of the maker order and the public trade
/// print, so a single source event mutates the book and prints a trade
/// atomically. Crystal exposes per-maker fills, so a taker that sweeps several
/// resting orders produces one of these updates per consumed maker order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CrystalTradeOrderUpdate {
    pub order_book_update: OrderBookUpdate,
    pub trade_update: TradeUpdate,
    /// Maker order id, unique within its `(side, price)` level.
    pub order_id: u64,
    pub maker: String,
    pub maker_side: Side,
    pub taker_side: Side,
    #[serde(with = "crate::decimal_string")]
    pub price_raw: u128,
    pub price: f64,
    #[serde(with = "crate::decimal_string")]
    pub filled_size_raw: u128,
    pub filled_size: f64,
    /// Maker order size remaining after the fill. Zero when the maker order was
    /// fully consumed and removed.
    #[serde(with = "crate::decimal_string")]
    pub remaining_size_raw: u128,
    pub remaining_size: f64,
    pub notional: f64,
    /// What the maker received, in the opposite denomination to
    /// `filled_size_raw`. `None` for data recorded before Crystal stored it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::decimal_string::option"
    )]
    pub received_size_raw: Option<u128>,
    /// The maker fee in quote units: what the maker gave up less what it got
    /// back, valued at the fill price. Negative is a rebate. `None` when
    /// `received_size_raw` is, so a consumer never reads a missing fee as zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_quote: Option<f64>,
}

/// A single normalized market-data update.
///
/// Multiple updates that share a timestamp are grouped into a [`MarketDataPacket`] by the parsing
/// layer; downstream code applies them in order before flushing end-of-packet signal updates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MarketDataUpdate {
    pub header: MarketUpdateHeader,
    pub payload: MarketDataUpdatePayload,
}

impl MarketDataUpdate {
    pub fn new(header: MarketUpdateHeader, payload: MarketDataUpdatePayload) -> Self {
        Self { header, payload }
    }

    pub fn book_snapshot(snapshot: BookSnapshot) -> Self {
        let header = MarketUpdateHeader::new(
            snapshot.timestamp,
            snapshot.instrument.clone(),
            SourceEventType::Generic(GenericSourceEventType::BookSnapshot),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)),
        )
    }

    /// A recorder's book snapshot from a live stream, where the venue's own
    /// snapshot type is not carried.
    pub fn recorder_book_snapshot(snapshot: BookSnapshot) -> Self {
        let header = MarketUpdateHeader::new(
            snapshot.timestamp,
            snapshot.instrument.clone(),
            SourceEventType::Generic(GenericSourceEventType::RecorderBookSnapshot),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)),
        )
    }

    pub fn book_update(instrument: impl Into<InstrumentId>, update: BookUpdate) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.timestamp,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(update)),
        )
    }

    pub fn multi_level_book_update(
        instrument: impl Into<InstrumentId>,
        update: MultiLevelBookUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.timestamp,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(update)),
        )
    }

    pub fn trade_update(instrument: impl Into<InstrumentId>, update: TradeUpdate) -> Self {
        Self::public_trade_update(instrument, PublicTradeUpdate::TradeUpdate(update))
    }

    pub fn public_trade_update(
        instrument: impl Into<InstrumentId>,
        update: PublicTradeUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.trade_update().timestamp,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::PublicTrade),
        );
        Self::new(header, MarketDataUpdatePayload::PublicTrade(update))
    }

    pub fn scalar_update(update: ScalarUpdate) -> Self {
        let header = MarketUpdateHeader::new(
            update.timestamp,
            update.instrument.clone(),
            SourceEventType::Generic(GenericSourceEventType::Scalar),
        );
        Self::new(header, MarketDataUpdatePayload::Scalar(update))
    }

    pub fn order_added(instrument: impl Into<InstrumentId>, update: OrderBookUpdate) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.book_update.timestamp,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::OrderAdded),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(update))),
        )
    }

    pub fn order_changed(instrument: impl Into<InstrumentId>, update: OrderBookUpdate) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.book_update.timestamp,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::OrderChanged),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(
                update,
            ))),
        )
    }

    pub fn order_canceled(instrument: impl Into<InstrumentId>, update: OrderBookUpdate) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.book_update.timestamp,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::OrderCanceled),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(
                update,
            ))),
        )
    }

    pub fn kuru_order_book_snapshot(snapshot: BookSnapshot) -> Self {
        let header = MarketUpdateHeader::new(
            snapshot.timestamp,
            snapshot.instrument.clone(),
            SourceEventType::Kuru(KuruSourceEventType::OrderBookSnapshot),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)),
        )
    }

    pub fn kuru_add_order(
        instrument: impl Into<InstrumentId>,
        source_event_type: KuruSourceEventType,
        update: KuruAddOrderUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.order_book_update.book_update.timestamp,
            instrument,
            SourceEventType::Kuru(source_event_type),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(update))),
        )
    }

    pub fn kuru_cancel_order(
        instrument: impl Into<InstrumentId>,
        update: KuruCancelOrderUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.order_book_update.book_update.timestamp,
            instrument,
            SourceEventType::Kuru(KuruSourceEventType::OrderCanceled),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(update))),
        )
    }

    pub fn kuru_trade_order(
        instrument: impl Into<InstrumentId>,
        update: KuruTradeOrderUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.order_book_update.book_update.timestamp,
            instrument,
            SourceEventType::Kuru(KuruSourceEventType::Trade),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)),
        )
    }

    pub fn kuru2_order_book_snapshot(snapshot: BookSnapshot) -> Self {
        let header = MarketUpdateHeader::new(
            snapshot.timestamp,
            snapshot.instrument.clone(),
            SourceEventType::Kuru2(Kuru2SourceEventType::OrderBookSnapshot),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)),
        )
    }

    /// Build an order add/remove/change from a KURU2 book record or passive
    /// band update. Reuses the generic `BookUpdate` order variants; the source
    /// event type records what produced it. An update that leaves the order
    /// with nothing is a removal, whatever produced it.
    pub fn kuru2_order_update(
        instrument: impl Into<InstrumentId>,
        source_event_type: Kuru2SourceEventType,
        update: OrderBookUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.book_update.timestamp,
            instrument,
            SourceEventType::Kuru2(source_event_type),
        );
        let payload = match source_event_type {
            Kuru2SourceEventType::OrderPlaced => {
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

    pub fn kuru2_trade_order(
        instrument: impl Into<InstrumentId>,
        update: Kuru2TradeOrderUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.order_book_update.book_update.timestamp,
            instrument,
            SourceEventType::Kuru2(Kuru2SourceEventType::Trade),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)),
        )
    }

    pub fn crystal_order_book_snapshot(snapshot: BookSnapshot) -> Self {
        let header = MarketUpdateHeader::new(
            snapshot.timestamp,
            snapshot.instrument.clone(),
            SourceEventType::Crystal(CrystalSourceEventType::OrderBookSnapshot),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)),
        )
    }

    /// Build an order add/cancel/decrease update from a Crystal `OrdersUpdated`
    /// entry. Reuses the generic `BookUpdate` order variants; the source event
    /// type records which lifecycle action produced it.
    pub fn crystal_order_update(
        instrument: impl Into<InstrumentId>,
        source_event_type: CrystalSourceEventType,
        update: OrderBookUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.book_update.timestamp,
            instrument,
            SourceEventType::Crystal(source_event_type),
        );
        let payload = match source_event_type {
            CrystalSourceEventType::OrderPlaced => {
                MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(update)))
            }
            CrystalSourceEventType::OrderCanceled => MarketDataUpdatePayload::Order(
                OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(update)),
            ),
            _ => MarketDataUpdatePayload::Order(OrderUpdate::Change(
                ChangeOrderUpdate::BookUpdate(update),
            )),
        };
        Self::new(header, payload)
    }

    pub fn crystal_maker_order_filled(
        instrument: impl Into<InstrumentId>,
        update: CrystalTradeOrderUpdate,
    ) -> Self {
        let instrument = instrument.into();
        let header = MarketUpdateHeader::new(
            update.order_book_update.book_update.timestamp,
            instrument,
            SourceEventType::Crystal(CrystalSourceEventType::Fill),
        );
        Self::new(
            header,
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)),
        )
    }

    pub fn timestamp(&self) -> Timestamp {
        self.header.timestamp_ns
    }

    /// Restamp the update, header and every timestamp its payload carries, as
    /// if it had been built at `timestamp_ns`. Used to move an on-chain update
    /// from its block time to the time the recorder received the block.
    pub fn set_timestamp(&mut self, timestamp_ns: Timestamp) {
        if self.header.source_exchange == SourceExchange::Pendle
            && timestamp_ns != self.header.timestamp_ns
            && matches!(
                self.payload,
                MarketDataUpdatePayload::Snapshot(_) | MarketDataUpdatePayload::Level(_)
            )
        {
            self.header
                .curve_timestamp_ns
                .get_or_insert(self.header.timestamp_ns);
        }
        self.header.timestamp_ns = timestamp_ns;
        let order = |update: &mut OrderBookUpdate| update.book_update.timestamp = timestamp_ns;
        match &mut self.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
                snapshot.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(update)) => {
                update.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(update)) => {
                update.timestamp = timestamp_ns;
                for level in &mut update.updates {
                    level.timestamp = timestamp_ns;
                }
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(update))) => {
                order(&mut update.order_book_update);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(
                update,
            ))) => {
                order(&mut update.order_book_update);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(
                CancelOrderUpdate::AftermathPerps(update),
            )) => {
                order(&mut update.order_book_update);
            }
            MarketDataUpdatePayload::Order(
                OrderUpdate::Add(AddOrderUpdate::BookUpdate(update))
                | OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(update))
                | OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(update)),
            ) => order(update),
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(update)) => {
                order(&mut update.order_book_update);
                update.trade_update.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
                order(&mut update.order_book_update);
                update.trade_update.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
                order(&mut update.order_book_update);
                update.trade_update.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
                order(&mut update.order_book_update);
                update.trade_update.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::PublicTrade(trade) => {
                trade.trade_update_mut().timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::AccountTrade(AccountTradeUpdate::TradeUpdate(update)) => {
                update.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::Scalar(update) => {
                update.timestamp = timestamp_ns;
            }
            MarketDataUpdatePayload::OrderLifecycle(update) => match *update {},
        }
    }

    pub fn instrument(&self) -> &InstrumentId {
        &self.header.instrument
    }

    /// Whether applying this update dispatches a book update to the signal graph.
    pub fn updates_book(&self) -> bool {
        matches!(
            self.payload,
            MarketDataUpdatePayload::Snapshot(_)
                | MarketDataUpdatePayload::Level(_)
                | MarketDataUpdatePayload::Order(_)
                | MarketDataUpdatePayload::TradeOrder(_)
        )
    }

    pub fn as_book_snapshot(&self) -> Option<&BookSnapshot> {
        match &self.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
                Some(snapshot)
            }
            _ => None,
        }
    }

    /// Whether this is a recorder's book snapshot (the periodic image an
    /// order-by-order recorder writes) rather than a venue snapshot.
    pub fn is_recorder_book_snapshot(&self) -> bool {
        matches!(
            self.header.source_event_type,
            SourceEventType::Generic(GenericSourceEventType::RecorderBookSnapshot)
                | SourceEventType::AftermathPerps(AftermathPerpsSourceEventType::OrderBookSnapshot)
                | SourceEventType::Kuru(KuruSourceEventType::OrderBookSnapshot)
                | SourceEventType::Kuru2(Kuru2SourceEventType::OrderBookSnapshot)
                | SourceEventType::Crystal(CrystalSourceEventType::OrderBookSnapshot)
        )
    }

    /// Whether this says what is in the whole book. One without levels does
    /// only from a sender that marks it as the market's state: any other is how
    /// a recorder says that it lost its own book.
    pub fn is_known_book(&self) -> bool {
        self.as_book_snapshot().is_some_and(|book| {
            !book.bids.is_empty()
                || !book.asks.is_empty()
                || self.is_recorder_book_snapshot()
                || self.header.source_event_type
                    == SourceEventType::Generic(GenericSourceEventType::EmptyBookSeed)
        })
    }

    pub fn as_book_update(&self) -> Option<&BookUpdate> {
        match &self.payload {
            MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(update)) => Some(update),
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(update))) => {
                Some(&update.order_book_update.book_update)
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(
                update,
            ))) => Some(&update.book_update),
            MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(
                update,
            ))) => Some(&update.book_update),
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(
                update,
            ))) => Some(&update.order_book_update.book_update),
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(
                update,
            ))) => Some(&update.book_update),
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(
                CancelOrderUpdate::AftermathPerps(update),
            )) => Some(&update.order_book_update.book_update),
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(update)) => {
                Some(&update.order_book_update.book_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
                Some(&update.order_book_update.book_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
                Some(&update.order_book_update.book_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
                Some(&update.order_book_update.book_update)
            }
            _ => None,
        }
    }

    pub fn as_multi_level_book_update(&self) -> Option<&MultiLevelBookUpdate> {
        match &self.payload {
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(update)) => {
                Some(update)
            }
            _ => None,
        }
    }

    pub fn as_order_book_update(&self) -> Option<&OrderBookUpdate> {
        match &self.payload {
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(update))) => {
                Some(&update.order_book_update)
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(
                update,
            ))) => Some(update),
            MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(
                update,
            ))) => Some(update),
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(
                update,
            ))) => Some(&update.order_book_update),
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(
                update,
            ))) => Some(update),
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(
                CancelOrderUpdate::AftermathPerps(update),
            )) => Some(&update.order_book_update),
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(update)) => {
                Some(&update.order_book_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
                Some(&update.order_book_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
                Some(&update.order_book_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
                Some(&update.order_book_update)
            }
            _ => None,
        }
    }

    /// What this update proves about the rest of an order-by-order book: the
    /// price it traded at, then the order it leaves resting. Every feed and
    /// every order-by-order recorder removes the orders these cross, so a
    /// recorder's snapshot agrees with its consumers' books. See
    /// `Feed::remove_stale_orders`.
    ///
    /// A fill that carries its maker's book change traded at the maker's
    /// resting price, which is what proves the book; its print can differ and
    /// would then remove the maker's own order. A bare trade has only its print.
    pub fn crossing_evidence(&self) -> [Option<CrossingEvidence>; 2] {
        let order = self.as_order_book_update();
        let traded_at = match &self.payload {
            MarketDataUpdatePayload::TradeOrder(_) => order.map(|order| order.book_update.price),
            _ => self.as_trade_update().map(|trade| trade.price),
        };
        [
            traded_at.map(|price| CrossingEvidence::Trade { price }),
            order.and_then(CrossingEvidence::of_order_update),
        ]
    }

    pub fn as_trade_update(&self) -> Option<&TradeUpdate> {
        match &self.payload {
            MarketDataUpdatePayload::PublicTrade(trade) => Some(trade.trade_update()),
            MarketDataUpdatePayload::AccountTrade(AccountTradeUpdate::TradeUpdate(update)) => {
                Some(update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(update)) => {
                Some(&update.trade_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
                Some(&update.trade_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
                Some(&update.trade_update)
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
                Some(&update.trade_update)
            }
            _ => None,
        }
    }

    pub fn as_scalar_update(&self) -> Option<&ScalarUpdate> {
        match &self.payload {
            MarketDataUpdatePayload::Scalar(update) => Some(update),
            _ => None,
        }
    }
}

/// A collection of [`MarketDataUpdate`]s that share a single timestamp.
///
/// Historical parsers look ahead in the Avro stream and bundle all rows with the same timestamp
/// into one packet. Consumers apply every update in order, then trigger end-of-packet signal
/// processing exactly once per packet.
#[derive(Clone, Debug, PartialEq)]
pub struct MarketDataPacket {
    /// Present for replay of archived envelopes. Native archives may only
    /// establish the instrument, which is already on the updates.
    pub archived_trigger: Option<std::sync::Arc<monte_core::MarketDataTrigger>>,
    updates: Vec<MarketDataUpdate>,
}

impl MarketDataPacket {
    /// Build a packet from a non-empty list of updates that share a timestamp.
    pub fn new(updates: Vec<MarketDataUpdate>) -> Self {
        assert!(
            !updates.is_empty(),
            "MarketDataPacket requires at least one update"
        );
        let timestamp = updates[0].timestamp();
        assert!(
            updates.iter().all(|update| update.timestamp() == timestamp),
            "MarketDataPacket updates must share a timestamp"
        );
        Self {
            updates,
            archived_trigger: None,
        }
    }

    pub fn single(update: MarketDataUpdate) -> Self {
        Self {
            updates: vec![update],
            archived_trigger: None,
        }
    }

    pub fn book_snapshot(snapshot: BookSnapshot) -> Self {
        Self::single(MarketDataUpdate::book_snapshot(snapshot))
    }

    pub fn book_update(instrument: impl Into<InstrumentId>, update: BookUpdate) -> Self {
        Self::single(MarketDataUpdate::book_update(instrument, update))
    }

    pub fn multi_level_book_update(
        instrument: impl Into<InstrumentId>,
        update: MultiLevelBookUpdate,
    ) -> Self {
        Self::single(MarketDataUpdate::multi_level_book_update(
            instrument, update,
        ))
    }

    pub fn trade_update(instrument: impl Into<InstrumentId>, update: TradeUpdate) -> Self {
        Self::single(MarketDataUpdate::trade_update(instrument, update))
    }

    pub fn scalar_update(update: ScalarUpdate) -> Self {
        Self::single(MarketDataUpdate::scalar_update(update))
    }

    pub fn timestamp(&self) -> Timestamp {
        self.updates[0].timestamp()
    }

    pub fn instrument(&self) -> &InstrumentId {
        self.updates[0].instrument()
    }

    pub fn updates(&self) -> &[MarketDataUpdate] {
        &self.updates
    }

    /// Transform updates in place without losing the archived envelope.
    pub fn map_updates(mut self, mut apply: impl FnMut(&mut MarketDataUpdate)) -> Self {
        for update in &mut self.updates {
            apply(update);
        }
        assert!(
            self.updates
                .iter()
                .all(|u| u.timestamp() == self.timestamp())
        );
        self
    }

    pub fn into_updates(self) -> Vec<MarketDataUpdate> {
        self.updates
    }

    /// Filter updates in place, preserving [`Self::archived_trigger`] and
    /// reusing the existing vector allocation. Returns `None` if no updates
    /// remain.
    pub fn retain_updates(
        mut self,
        mut keep: impl FnMut(&MarketDataUpdate) -> bool,
    ) -> Option<Self> {
        self.updates.retain(|update| keep(update));
        (!self.updates.is_empty()).then_some(self)
    }

    pub fn len(&self) -> usize {
        self.updates.len()
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    /// Whether any update in this packet updates `instrument`'s book.
    pub fn updates_book_for(&self, instrument: &InstrumentId) -> bool {
        self.updates
            .iter()
            .any(|update| update.instrument() == instrument && update.updates_book())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instrument_is_order_by_order_matches_every_venue() {
        for venue in [
            "AFPERPS",
            "BINANCE",
            "BITGET",
            "BYBIT",
            "CDC",
            "COINBASE",
            "GATE",
            "HYPERLIQUID",
            "KRAKEN",
            "KUCOIN",
            "KURU1",
            "KURU2",
            "LIGHTER",
            "OKX",
            "POLYMARKET",
            "CRYSTAL",
            "HELLOTRADE",
            "UPBIT",
            "DB",
            "OTHER",
        ] {
            let instrument = InstrumentId::from(format!("{venue}.TEST").as_str());
            assert_eq!(
                SourceExchange::instrument_is_order_by_order(&instrument),
                SourceExchange::from_instrument(&instrument).is_order_by_order(),
                "{venue}"
            );
        }
        for full in [
            "DB.EQUSM.SPY",
            "XNAS.DBCMBP1.SPY",
            "XNAS.DBMBP10.SPY",
            "XNAS.DBMBO.SPY",
            "ARCX.DBMBP10.SPY",
            "ARCX.DBMBO.SPY",
            "BATS.DBMBP10.SPY",
            "BATS.DBMBO.SPY",
            "XNYS.DBMBP10.SPY",
            "XNYS.DBMBO.SPY",
            "IEXG.DBMBP1.SPY",
            "EDGX.DBMBP10.SPY",
            "EDGX.DBMBO.SPY",
        ] {
            let instrument = InstrumentId::from(full);
            assert_eq!(
                SourceExchange::instrument_is_order_by_order(&instrument),
                SourceExchange::from_instrument(&instrument).is_order_by_order(),
                "{full}"
            );
        }
    }

    #[test]
    fn databento_mbo_is_order_by_order_and_waits_for_a_snapshot() {
        for (mbo_instrument, expected_venue) in [
            ("XNAS.DBMBO.SPY", "XNAS"),
            ("ARCX.DBMBO.SPY", "ARCX"),
            ("BATS.DBMBO.SPY", "BATS"),
            ("XNYS.DBMBO.SPY", "XNYS"),
            ("EDGX.DBMBO.SPY", "EDGX"),
        ] {
            let mbo = exchange(mbo_instrument);
            assert_eq!(
                mbo,
                SourceExchange::DatabentoMbo(expected_venue.to_owned()),
                "{mbo_instrument}"
            );
            assert!(!mbo.is_onchain());
            assert!(mbo.is_order_by_order());
            assert!(!mbo.caps_book_depth());
            assert!(mbo.feed_waits_for_a_snapshot());
            assert!(!mbo.trades_lead_the_book());
        }

        for (level_instrument, expected_venue) in [
            ("DB.EQUSM.SPY", "DB"),
            ("XNAS.DBCMBP1.SPY", "XNAS"),
            ("XNAS.DBMBP10.SPY", "XNAS"),
            ("XNAS.DBMBO.", "XNAS"),
            ("ARCX.DBMBP10.SPY", "ARCX"),
            ("BATS.DBMBP10.SPY", "BATS"),
            ("XNYS.DBMBP10.SPY", "XNYS"),
            ("IEXG.DBMBP1.SPY", "IEXG"),
            ("EDGX.DBMBP10.SPY", "EDGX"),
        ] {
            let mbp = exchange(level_instrument);
            assert_eq!(
                mbp,
                SourceExchange::Other(expected_venue.to_owned()),
                "{level_instrument}"
            );
            assert!(!mbp.is_order_by_order());
            assert!(!mbp.feed_waits_for_a_snapshot());
        }
    }

    fn exchange(instrument: &str) -> SourceExchange {
        SourceExchange::from_instrument(&InstrumentId::from(instrument))
    }

    /// Every venue question is a `match` over the enum, so a venue added to
    /// it has to answer all of them. These pin the answers that are easy to
    /// get wrong from the venue's name alone.
    #[test]
    fn hyperliquid_sends_levels_but_is_not_capped() {
        let hyperliquid = exchange("HYPERLIQUID.MONUSDCP");
        assert!(!hyperliquid.is_order_by_order());
        assert!(!hyperliquid.caps_book_depth());
        assert!(!hyperliquid.trades_lead_the_book());
    }

    /// Coinbase and Bybit are both capped but split on leading trades, so
    /// neither question follows from the other.
    #[test]
    fn coinbase_and_bybit_are_capped_but_split_on_leading_trades() {
        let coinbase = exchange("COINBASE.ETHUSD");
        let bybit = exchange("BYBIT.MONUSDTP");
        assert!(coinbase.caps_book_depth());
        assert!(bybit.caps_book_depth());
        assert!(!coinbase.trades_lead_the_book());
        assert!(bybit.trades_lead_the_book());
    }

    /// A venue this build has no variant for answers no to everything: it
    /// gets the handling that assumes least about what it sends.
    #[test]
    fn an_unknown_venue_answers_no_to_every_question() {
        let unknown = exchange("NEWVENUE.MONUSD");
        assert_eq!(unknown, SourceExchange::Other("NEWVENUE".to_owned()));
        assert!(!unknown.is_onchain());
        assert!(!unknown.is_order_by_order());
        assert!(!unknown.caps_book_depth());
        assert!(!unknown.trades_lead_the_book());
    }

    /// HelloTrade sends a shallow book image of aggregate levels, so it is
    /// not capped, but its trades lead the next image.
    #[test]
    fn hellotrade_sends_levels_and_is_not_capped_but_trades_lead() {
        let hellotrade = exchange("HELLOTRADE.BTCUSDCP");
        assert_eq!(hellotrade, SourceExchange::HelloTrade);
        assert!(!hellotrade.is_onchain());
        assert!(!hellotrade.is_order_by_order());
        assert!(!hellotrade.caps_book_depth());
        assert!(hellotrade.trades_lead_the_book());
    }

    #[test]
    fn an_onchain_venue_is_order_by_order() {
        for instrument in ["KURU1.MONUSDC", "KURU2.WETHUSDC", "CRYSTAL.MONUSDC"] {
            let exchange = exchange(instrument);
            assert!(exchange.is_onchain(), "{instrument}");
            assert!(exchange.is_order_by_order(), "{instrument}");
            assert!(!exchange.caps_book_depth(), "{instrument}");
        }
        for instrument in [
            "UNIV3.143.MONUSDC_3000",
            "UNIV4.143.MONUSDC_500",
            "SLIPSTREAM.99901.KNTQHYPE_200",
        ] {
            let exchange = exchange(instrument);
            assert!(exchange.is_onchain(), "{instrument}");
            assert!(!exchange.is_order_by_order(), "{instrument}");
            assert!(exchange.caps_book_depth(), "{instrument}");
            assert!(exchange.feed_waits_for_a_snapshot(), "{instrument}");
            assert!(!exchange.trades_lead_the_book(), "{instrument}");
        }
    }

    #[test]
    fn gate_is_capped_waits_for_snapshot_and_does_not_clean_book_on_trades() {
        for instrument in ["GATE.BTCUSDT", "GATE.BTCUSDTP"] {
            let gate = exchange(instrument);
            assert_eq!(gate, SourceExchange::Gate);
            assert!(!gate.is_onchain());
            assert!(!gate.is_order_by_order());
            assert!(gate.caps_book_depth());
            assert!(gate.feed_waits_for_a_snapshot());
            assert!(!gate.trades_lead_the_book());
        }
    }

    #[test]
    fn bitget_is_capped_waits_for_snapshot_and_does_not_clean_book_on_trades() {
        for instrument in ["BITGET.BTCUSDT", "BITGET.BTCUSDTP"] {
            let bitget = exchange(instrument);
            assert_eq!(bitget, SourceExchange::Bitget);
            assert!(!bitget.is_onchain());
            assert!(!bitget.is_order_by_order());
            assert!(bitget.caps_book_depth());
            assert!(bitget.feed_waits_for_a_snapshot());
            assert!(!bitget.trades_lead_the_book());
        }
    }

    #[test]
    fn kucoin_is_capped_waits_for_snapshot_and_does_not_clean_book_on_trades() {
        for instrument in ["KUCOIN.BTCUSDT", "KUCOIN.BTCUSDTP"] {
            let kucoin = exchange(instrument);
            assert_eq!(kucoin, SourceExchange::Kucoin);
            assert!(!kucoin.is_onchain());
            assert!(!kucoin.is_order_by_order());
            assert!(kucoin.caps_book_depth());
            assert!(kucoin.feed_waits_for_a_snapshot());
            assert!(!kucoin.trades_lead_the_book());
        }
    }

    #[test]
    fn cdc_is_capped_waits_for_snapshot_and_cleans_book_on_trades() {
        for instrument in ["CDC.BTCUSD", "CDC.BTCUSDP"] {
            let cdc = exchange(instrument);
            assert_eq!(cdc, SourceExchange::Cdc);
            assert!(!cdc.is_onchain());
            assert!(!cdc.is_order_by_order());
            assert!(cdc.caps_book_depth());
            assert!(cdc.feed_waits_for_a_snapshot());
            assert!(cdc.trades_lead_the_book());
        }
    }

    #[test]
    fn polymarket_is_uncapped_waits_for_snapshot_and_does_not_clean_book_on_trades() {
        let pm = exchange("POLYMARKET.FED-JAN-2027_YES_01234567");
        assert_eq!(pm, SourceExchange::Polymarket);
        assert!(!pm.is_onchain());
        assert!(!pm.is_order_by_order());
        assert!(!pm.caps_book_depth());
        assert!(pm.feed_waits_for_a_snapshot());
        assert!(!pm.trades_lead_the_book());
        assert!(!pm.trades_lead_the_book_by_sequence());
    }

    #[test]
    fn pendle_is_onchain_uncapped_waits_for_snapshot_and_does_not_clean_book_on_trades() {
        for instrument in [
            "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
        ] {
            let pendle = exchange(instrument);
            assert_eq!(pendle, SourceExchange::Pendle);
            assert!(pendle.is_onchain());
            assert!(!pendle.is_order_by_order());
            assert!(!pendle.caps_book_depth());
            assert!(pendle.feed_waits_for_a_snapshot());
            assert!(!pendle.trades_lead_the_book());
            assert!(!pendle.trades_lead_the_book_by_sequence());
        }
    }

    #[test]
    fn pendle_lob_is_offchain_uncapped_waits_for_snapshot_and_does_not_clean_book_on_trades() {
        for instrument in [
            "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
        ] {
            let lob = exchange(instrument);
            assert_eq!(lob, SourceExchange::PendleLob);
            assert!(!lob.is_onchain());
            assert!(!lob.is_order_by_order());
            assert!(!lob.caps_book_depth());
            assert!(lob.feed_waits_for_a_snapshot());
            assert!(!lob.trades_lead_the_book());
            assert!(!lob.trades_lead_the_book_by_sequence());
        }
    }

    #[test]
    fn aster_waits_for_a_snapshot_and_applies_only_depth_to_the_book() {
        let aster = exchange("ASTER.BTCUSDTP");
        assert_eq!(aster, SourceExchange::Aster);
        assert!(!aster.is_onchain());
        assert!(!aster.is_order_by_order());
        assert!(!aster.caps_book_depth());
        assert!(aster.feed_waits_for_a_snapshot());
        assert!(!aster.trades_lead_the_book());
        assert!(!aster.trades_lead_the_book_by_sequence());
    }

    #[test]
    fn arcus_waits_for_a_snapshot_and_keeps_its_own_book_through_a_trade() {
        let arcus = exchange("ARCUS.BTCUSDGP");
        assert_eq!(arcus, SourceExchange::Arcus);
        assert!(!arcus.is_onchain());
        assert!(!arcus.is_order_by_order());
        assert!(!arcus.caps_book_depth());
        assert!(arcus.feed_waits_for_a_snapshot());
        assert!(!arcus.trades_lead_the_book());
        assert!(!arcus.trades_lead_the_book_by_sequence());
    }

    #[test]
    fn bullet_waits_for_a_snapshot_and_does_not_trim_top_100_depth() {
        let bullet = exchange("BULLET.BTCUSDCP");
        assert_eq!(bullet, SourceExchange::Bullet);
        assert!(!bullet.is_onchain());
        assert!(!bullet.is_order_by_order());
        assert!(!bullet.caps_book_depth());
        assert!(bullet.feed_waits_for_a_snapshot());
        assert!(bullet.trades_lead_the_book());
        assert!(!bullet.trades_lead_the_book_by_sequence());
    }

    #[test]
    fn gum_waits_for_an_image_and_never_applies_a_trade_to_it() {
        let gum = exchange("GUM.BTCUSDCP");
        assert_eq!(gum, SourceExchange::Gum);
        assert!(!gum.is_onchain());
        assert!(!gum.is_order_by_order());
        assert!(!gum.caps_book_depth());
        assert!(gum.feed_waits_for_a_snapshot());
        // The image arrives first, so it already shows what the trade took.
        assert!(!gum.trades_lead_the_book());
        assert!(!gum.trades_lead_the_book_by_sequence());
    }

    #[test]
    fn bulk_waits_for_a_snapshot_and_classifies_reason_codes() {
        let bulk = exchange("BULK.BTCUSDCP");
        assert_eq!(bulk, SourceExchange::Bulk);
        assert!(!bulk.is_onchain());
        assert!(!bulk.is_order_by_order());
        assert!(!bulk.caps_book_depth());
        assert!(bulk.feed_waits_for_a_snapshot());
        assert!(!bulk.trades_lead_the_book());
        assert!(!bulk.trades_lead_the_book_by_sequence());
    }

    #[test]
    fn atlas_uses_sequence_gated_trade_cleaning() {
        for instrument in ["ATLAS.BTCUSDTP", "ATLAS.ZROUSDT"] {
            let atlas = exchange(instrument);
            assert_eq!(atlas, SourceExchange::Atlas);
            assert!(!atlas.is_onchain());
            assert!(!atlas.is_order_by_order());
            assert!(atlas.caps_book_depth());
            assert!(!atlas.feed_waits_for_a_snapshot());
            assert!(!atlas.trades_lead_the_book());
            assert!(atlas.trades_lead_the_book_by_sequence());
        }
    }

    #[test]
    fn venue_trade_updates_round_trip_through_serde_json_value() {
        let base_trade = TradeUpdate::new(1_000, Side::Buy, 0.04, 250.0);

        // Coinbase u128 order IDs exceed u64::MAX and must encode as decimal strings.
        let taker_id = (u128::from(u64::MAX) << 64) | 0x0123_4567_89ab_cdef;
        let maker_id = 42u128;
        let coinbase = MarketDataUpdate::public_trade_update(
            "COINBASE.MONUSD",
            PublicTradeUpdate::Coinbase(CoinbaseTradeUpdate {
                trade_update: base_trade,
                taker_order_id: Some(taker_id),
                maker_order_id: Some(maker_id),
            }),
        );
        let cb_val = serde_json::to_value(&coinbase).expect("coinbase to_value");
        assert_eq!(
            cb_val["payload"]["PublicTrade"]["Coinbase"]["taker_order_id"],
            serde_json::Value::String(taker_id.to_string())
        );
        assert_eq!(
            cb_val["payload"]["PublicTrade"]["Coinbase"]["maker_order_id"],
            serde_json::Value::String(maker_id.to_string())
        );
        let cb_roundtrip: MarketDataUpdate =
            serde_json::from_value(cb_val).expect("coinbase from_value");
        assert_eq!(cb_roundtrip, coinbase);

        // Hyperliquid 32-byte tx_hash and 20-byte addresses encode as 0x-prefixed hex.
        let mut hl_hash = [0u8; 32];
        hl_hash[0] = 0xab;
        hl_hash[31] = 0xcd;
        let buyer = [0x11u8; 20];
        let seller = [0x22u8; 20];
        let hyperliquid = MarketDataUpdate::public_trade_update(
            "HYPERLIQUID.MONUSDCP",
            PublicTradeUpdate::Hyperliquid(HyperliquidTradeUpdate {
                trade_update: base_trade,
                tx_hash: Some(hl_hash),
                buyer: Some(buyer),
                seller: Some(seller),
            }),
        );
        let hl_val = serde_json::to_value(&hyperliquid).expect("hyperliquid to_value");
        let hl_hash_str = hl_val["payload"]["PublicTrade"]["Hyperliquid"]["tx_hash"]
            .as_str()
            .expect("hl tx_hash string");
        assert!(hl_hash_str.starts_with("0x") && hl_hash_str.len() == 66);
        let hl_roundtrip: MarketDataUpdate =
            serde_json::from_value(hl_val).expect("hyperliquid from_value");
        assert_eq!(hl_roundtrip, hyperliquid);

        // Lighter 40-byte tx_hash encodes as 0x + 80 hex chars.
        let mut lighter_hash = [0u8; 40];
        lighter_hash[0] = 0xde;
        lighter_hash[39] = 0xad;
        let lighter = MarketDataUpdate::public_trade_update(
            "LIGHTER.MONUSDCP",
            PublicTradeUpdate::Lighter(LighterTradeUpdate {
                trade_type: Some("liquidation".into()),
                trade_id: Some(16_164_557_907),
                trade_update: base_trade,
                tx_hash: Some(lighter_hash),
                is_maker_ask: Some(true),
                ask_account_id: Some(10),
                bid_account_id: Some(20),
                ask_order_id: Some(100),
                bid_order_id: Some(200),
            }),
        );
        let lt_val = serde_json::to_value(&lighter).expect("lighter to_value");
        let lt_hash_str = lt_val["payload"]["PublicTrade"]["Lighter"]["tx_hash"]
            .as_str()
            .expect("lighter tx_hash string");
        assert!(lt_hash_str.starts_with("0x") && lt_hash_str.len() == 82);
        let lt_roundtrip: MarketDataUpdate =
            serde_json::from_value(lt_val).expect("lighter from_value");
        assert_eq!(lt_roundtrip, lighter);
    }
}
