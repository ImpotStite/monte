//! The event payload the level-change recorders share: Binance, Bybit, OKX,
//! Lighter, Coinbase and Kraken.
//!
//! Each records a book snapshot, absolute level changes, and trades, and
//! their schemas share that payload union; only a trade's extra fields
//! differ by venue. Replay reads the same payload back in
//! `replay::level_archive`.

use crate::live_publish::{LiveBookLevel, LiveMarketDataUpdate};
use crate::recorder_common::side_avro_enum;
use apache_avro::types::Value;
use monte_core::Side;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Level {
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LevelChange {
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

/// Normalize aggregate depth and already-filtered aggressor trades without
/// venue-specific trade fields. Preserve each row's venue time even when
/// multiple rows share one live envelope.
pub(crate) fn full_level_updates<E: TradeExtra>(
    instrument: &monte_core::InstrumentId,
    payload: &LevelPayload<E>,
    venue_ns: i64,
    received_ns: i64,
) -> anyhow::Result<Vec<LiveMarketDataUpdate>> {
    use crate::replay::level_archive::{LevelEvent, LevelEventKind};
    let kind = match payload {
        LevelPayload::Snapshot { bids, asks } => LevelEventKind::Snapshot {
            snapshot_kind: 0,
            bids: bids.clone(),
            asks: asks.clone(),
        },
        LevelPayload::Trade {
            side,
            price,
            size,
            trade_id,
            extra,
        } => LevelEventKind::Trade {
            side: *side,
            price: *price,
            size: *size,
            book_trade: true,
            extra: extra.level_trade_extra(trade_id),
        },
        LevelPayload::L2Update { changes } => LevelEventKind::L2Update {
            changes: changes.clone(),
        },
    };
    let event = LevelEvent {
        timestamp_ns: received_ns,
        venue_timestamp_ns: crate::replay::venue_time(venue_ns, received_ns),
        source_sequence: None,
        kind,
    };
    Ok(crate::live_publish::live_updates_from_market_data_updates(
        event.into_updates(instrument.clone())?,
    ))
}

/// The side a venue's trades record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArchivedTradeSide {
    Aggressor,
    /// Coinbase `matches.side` (and historical `market_trades.side`): the
    /// resting order's side, which replay and the live stream invert.
    Maker,
}

impl ArchivedTradeSide {
    pub(crate) fn aggressor_side(self, side: Side) -> Side {
        match self {
            Self::Aggressor => side,
            Self::Maker => match side {
                Side::Buy => Side::Sell,
                Side::Sell => Side::Buy,
            },
        }
    }
}

#[derive(Clone)]
pub(crate) enum LevelPayload<T> {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
        /// The venue's own trade fields, written after `tradeId`.
        extra: T,
    },
}

/// Lighter sends newest-first prints and a separate liquidation array.
/// Sort consecutive identified trades together. Book events, message
/// boundaries and older live trades without IDs must stay in place.
pub(crate) fn order_lighter_trades<T>(rows: &mut [T], id: impl Fn(&T) -> Option<u64>) {
    for trades in rows.split_mut(|row| id(row).is_none()) {
        if trades.len() > 1 {
            trades.sort_by_key(&id);
        }
    }
}

/// Whether a trade printed anything. A trade with no price or size says
/// nothing about the market, and a signal that took its price for a real one
/// would be wrong; the live stream and replay both drop one on every venue
/// here, so trade signals never see it. Binance's USD-M trade stream sends
/// such a trade as `X: NA`, which recordings from before 2026-10-26 hold
/// without a trade type to recognise it by, and Lighter sends deleveraging
/// records at a zero price.
pub(crate) fn is_print(price: f64, size: f64) -> bool {
    price > 0.0 && size > 0.0
}

/// Binance's `tradeType` for a trade that printed on the order book.
///
/// Binance's USD-M trade stream sends a type (`X`): `MARKET` is an
/// order-book trade, while `NA`, `INSURANCE_FUND` and `ADL` are not. Binance
/// spot sends no type, and all of its trades are order-book trades. Lighter
/// archives a `tradeType` of its own with no such meaning, so replay reads a
/// venue's trade type only where `LevelArchive::book_trade_type` names the
/// value to expect.
pub(crate) const BOOK_TRADE_TYPE: &str = "MARKET";

/// Binance's `tradeType` for a trade that filled a Retail Price Improvement
/// (RPI) order: a real trade, but the depth streams never showed the order.
pub(crate) const RPI_TRADE_TYPE: &str = "RPI";

/// Whether a Binance trade type is an order-book trade. `None`, which spot
/// sends, is one: see [`BOOK_TRADE_TYPE`].
pub(crate) fn is_book_trade_type(trade_type: Option<&str>) -> bool {
    trade_type.is_none_or(|kind| kind == BOOK_TRADE_TYPE)
}

/// A venue's trade fields beyond side, price, size and trade id.
pub(crate) trait TradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)>;

    /// Metadata passed to the shared normalizer for full-image venues.
    fn level_trade_extra(&self, _trade_id: &str) -> crate::replay::level_archive::LevelTradeExtra {
        Default::default()
    }

    fn starts_batch(&self) -> bool {
        false
    }

    /// Whether the trade printed on the order book. Only a venue that sends
    /// trades which are not order-book trades overrides this.
    fn is_book_trade(&self) -> bool {
        true
    }

    /// Optional venue-specific [`monte_feed::PublicTradeUpdate`] for live
    /// publishing so live consumers receive the exact same payload as replay.
    fn live_public_trade(
        &self,
        _trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        None
    }
}

/// The first retained trade starts a new exchange message even when several
/// messages share a receive timestamp. Old archives have no such marker.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TradeBatchStart(pub bool);

impl TradeExtra for TradeBatchStart {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![("batchStart".to_owned(), Value::Boolean(self.0))]
    }

    fn starts_batch(&self) -> bool {
        self.0
    }
}

impl TradeExtra for () {
    fn avro_fields(self) -> Vec<(String, Value)> {
        Vec::new()
    }
}

impl<T: TradeExtra> LevelPayload<T> {
    pub(crate) fn starts_trade_batch(&self) -> bool {
        matches!(self, Self::Trade { extra, .. } if extra.starts_batch())
    }

    pub(crate) fn event_type(&self) -> Value {
        match self {
            Self::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            Self::L2Update { .. } => Value::Enum(2, "L2Update".to_string()),
            Self::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        }
    }

    pub(crate) fn to_avro(self) -> Value {
        match self {
            Self::Snapshot { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            Self::L2Update { changes } => Value::Union(
                1,
                Box::new(Value::Record(vec![(
                    "changes".to_string(),
                    Value::Array(level_change_values(changes)),
                )])),
            ),
            Self::Trade {
                side,
                price,
                size,
                trade_id,
                extra,
            } => {
                let mut fields = vec![
                    ("side".to_string(), side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                ];
                fields.extend(extra.avro_fields());
                Value::Union(2, Box::new(Value::Record(fields)))
            }
        }
    }

    /// Raw trade batches need the original execution times for ordering
    /// and for the envelope time of the last trade after normalization.
    pub(crate) fn live_batch_updates(&self, timestamp_ns: i64) -> Vec<LiveMarketDataUpdate> {
        if let Self::Trade {
            side,
            price,
            size,
            trade_id,
            extra,
        } = self
        {
            if !is_print(*price, *size) || !extra.is_book_trade() {
                return Vec::new();
            }
            return vec![LiveMarketDataUpdate::TimedTrade {
                side: (*side).into(),
                price: *price,
                quantity: *size,
                trade_id: trade_id.clone(),
                trade_ts_ns: timestamp_ns,
            }];
        }
        self.live_updates(ArchivedTradeSide::Aggressor)
    }

    /// The live stream carries the venue's levels as sent, without a before
    /// quantity or level index, and replay builds the same updates
    /// (`LevelEvent::into_updates`).
    pub(crate) fn live_updates(&self, trade_side: ArchivedTradeSide) -> Vec<LiveMarketDataUpdate> {
        match self {
            Self::Snapshot { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: live_levels(bids),
                asks: live_levels(asks),
            }],
            Self::L2Update { changes } => changes
                .iter()
                .map(|change| LiveMarketDataUpdate::BookDelta {
                    side: change.side.into(),
                    price: change.price,
                    qty_before: None,
                    qty_after: change.size,
                    level: None,
                })
                .collect(),
            // The recorder archives these and still numbers them, so the
            // envelope goes out with no updates rather than leaving a hole.
            Self::Trade {
                price, size, extra, ..
            } if !is_print(*price, *size) || !extra.is_book_trade() => Vec::new(),
            Self::Trade {
                side,
                price,
                size,
                trade_id,
                ..
            } => vec![LiveMarketDataUpdate::Trade {
                side: trade_side.aggressor_side(*side).into(),
                price: *price,
                quantity: *size,
                trade_id: Some(trade_id.clone()),
            }],
        }
    }

    /// Like [`Self::live_updates`], but a trade with a venue-specific
    /// `PublicTradeUpdate` or a venue time goes out as the full
    /// `LiveMarketDataUpdate::Update` replay builds. A flat trade has neither.
    pub(crate) fn live_updates_for(
        &self,
        trade_side: ArchivedTradeSide,
        instrument: &monte_core::InstrumentId,
        received_timestamp_ns: i64,
        venue_timestamp_ns: Option<i64>,
    ) -> Vec<LiveMarketDataUpdate> {
        if let Self::Trade {
            side,
            price,
            size,
            extra,
            ..
        } = self
        {
            if !is_print(*price, *size) || !extra.is_book_trade() {
                return Vec::new();
            }
            if let Ok(ts) = monte_core::Timestamp::try_from(received_timestamp_ns) {
                let trade = monte_feed::TradeUpdate::new(
                    ts,
                    trade_side.aggressor_side(*side),
                    *price,
                    *size,
                );
                let public_trade = extra.live_public_trade(trade).or_else(|| {
                    venue_timestamp_ns.map(|_| monte_feed::PublicTradeUpdate::TradeUpdate(trade))
                });
                if let Some(public_trade) = public_trade {
                    let mut updates = vec![monte_engine::MarketDataUpdate::public_trade_update(
                        instrument.clone(),
                        public_trade,
                    )];
                    crate::replay::mark_venue_time(&mut updates, venue_timestamp_ns);
                    return updates
                        .into_iter()
                        .map(|u| LiveMarketDataUpdate::Update(Box::new(u)))
                        .collect();
                }
            }
        }
        self.live_updates(trade_side)
    }
}

fn live_levels(levels: &[Level]) -> Vec<LiveBookLevel> {
    levels
        .iter()
        .map(|level| LiveBookLevel::new(level.price, level.size))
        .collect()
}

fn level_values(levels: Vec<Level>) -> Vec<Value> {
    levels
        .into_iter()
        .map(|level| {
            Value::Record(vec![
                ("price".to_string(), Value::Double(level.price)),
                ("size".to_string(), Value::Double(level.size)),
            ])
        })
        .collect()
}

fn level_change_values(changes: Vec<LevelChange>) -> Vec<Value> {
    changes
        .into_iter()
        .map(|change| {
            Value::Record(vec![
                ("side".to_string(), side_avro_enum(change.side)),
                ("price".to_string(), Value::Double(change.price)),
                ("size".to_string(), Value::Double(change.size)),
            ])
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_publish::LiveSide;

    fn trade(side: Side) -> LevelPayload<()> {
        LevelPayload::Trade {
            side,
            price: 100.0,
            size: 2.0,
            trade_id: "1".to_string(),
            extra: (),
        }
    }

    fn live_trade_side(updates: Vec<LiveMarketDataUpdate>) -> LiveSide {
        match updates.as_slice() {
            [LiveMarketDataUpdate::Trade { side, .. }] => *side,
            other => panic!("expected one trade, got {other:?}"),
        }
    }

    #[test]
    fn live_trade_carries_the_aggressor_side() {
        let aggressor = ArchivedTradeSide::Aggressor;
        assert_eq!(
            live_trade_side(trade(Side::Sell).live_updates(aggressor)),
            LiveSide::Sell
        );
        // A resting sell was lifted: the aggressor bought.
        let maker = ArchivedTradeSide::Maker;
        assert_eq!(
            live_trade_side(trade(Side::Sell).live_updates(maker)),
            LiveSide::Buy
        );
        assert_eq!(
            live_trade_side(trade(Side::Buy).live_updates(maker)),
            LiveSide::Sell
        );
    }

    /// Without its own venue time, `AggressorTradeImpulse` merges the orders of
    /// one socket read and splits an order that arrives in two.
    #[test]
    fn live_trade_with_a_venue_time_is_the_update_replay_builds() {
        let instrument = monte_core::InstrumentId::from("GATE.BTCUSDTP");
        let payload = trade(Side::Buy);
        assert_eq!(
            payload.live_updates_for(ArchivedTradeSide::Aggressor, &instrument, 200, Some(100)),
            full_level_updates(&instrument, &payload, 100, 200).unwrap()
        );
    }

    /// The `()` extra stands for a venue that sends no trade type of its
    /// own, so this is the rule as Lighter's deleveraging records meet it.
    #[test]
    fn live_trade_with_no_price_or_size_publishes_nothing() {
        let payload = LevelPayload::Trade {
            side: Side::Buy,
            price: 0.0,
            size: 0.0,
            trade_id: "1".to_string(),
            extra: (),
        };
        assert!(
            payload
                .live_updates(ArchivedTradeSide::Aggressor)
                .is_empty()
        );
    }

    /// A venue whose trades are not all order-book trades, as Binance's
    /// USD-M stream is.
    struct NotABookTrade;

    impl TradeExtra for NotABookTrade {
        fn avro_fields(self) -> Vec<(String, Value)> {
            Vec::new()
        }

        fn is_book_trade(&self) -> bool {
            false
        }
    }

    #[test]
    fn live_trade_that_did_not_print_on_the_book_publishes_nothing() {
        let payload = LevelPayload::Trade {
            side: Side::Buy,
            price: 100.0,
            size: 2.0,
            trade_id: "1".to_string(),
            extra: NotABookTrade,
        };
        assert!(
            payload
                .live_updates(ArchivedTradeSide::Aggressor)
                .is_empty()
        );
    }

    #[test]
    fn live_level_changes_carry_the_quantity_after() {
        let updates = LevelPayload::<()>::L2Update {
            changes: vec![LevelChange {
                side: Side::Buy,
                price: 99.0,
                size: 0.0,
            }],
        }
        .live_updates(ArchivedTradeSide::Aggressor);
        assert_eq!(
            updates,
            vec![LiveMarketDataUpdate::BookDelta {
                side: LiveSide::Buy,
                price: 99.0,
                qty_before: None,
                qty_after: 0.0,
                level: None,
            }]
        );
    }
}

/// `[price, size]` decimal-string pairs, as Binance and Bybit send book
/// levels.
pub(crate) fn levels_from_string_pairs<S: std::ops::Deref<Target = str>>(
    venue: &str,
    values: Vec<[S; 2]>,
    field: &str,
) -> anyhow::Result<Vec<Level>> {
    values
        .into_iter()
        .map(|[price, size]| {
            Ok(Level {
                price: crate::recorder_common::parse_decimal_f64(venue, &price, field)?,
                size: crate::recorder_common::parse_decimal_f64(venue, &size, field)?,
            })
        })
        .collect()
}
