//! The market data a simulator on venue time matches, restamped onto venue
//! time. See "Venue Time" in
//! `docs/concepts/execution-and-simulator-semantics.md`.

use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate, SourceExchange};
use std::collections::BTreeMap;

/// Whether the simulator has a fill model and replay can supply venue
/// timestamps for this instrument. Even partial coverage (e.g. Binance spot
/// trades but no timestamps on partial book images) qualifies. Users decide
/// whether the recording's clock quality suits their simulation.
pub fn supports_venue_time(instrument: &InstrumentId) -> bool {
    // Chain replay uses block or checkpoint time only as a replay clock.
    // HelloTrade has no venue clock. PENDLELOB uses block time only for
    // trade pricing because the book has no corresponding clock.
    let source = SourceExchange::from_instrument(instrument);
    !source.is_onchain()
        && !matches!(
            source,
            SourceExchange::HelloTrade | SourceExchange::PendleLob
        )
        && crate::OrderBookExchangeSimulator::simulates(instrument)
}

/// The updates of `packets` (replay's packets, on receive time and in replay
/// order) for each instrument `on_venue_time` accepts, each restamped onto
/// venue time as its own packet, in venue-time order.
///
/// - **An instrument keeps its replay order.** Each update is stamped no
///   earlier than the one before it on its instrument, so a venue clock that
///   steps back, or a trade stamped before the book message that showed it,
///   never reorders the instrument's stream. The level queue model was
///   measured on that order.
/// - An untimed empty book clears liquidity at receipt, when the recorder
///   detected the loss. Untimed Kalshi venue snapshots also take receipt
///   time so a reseed cannot restore liquidity during the outage.
/// - **Other updates with no venue time take the one before them,** as a
///   recorder's minute image shows the book as of the update before it.
///   Updates before an instrument's first venue time take that first one,
///   or their receive time if it is earlier. An instrument with no venue
///   time at all stays on receive time.
pub fn venue_time_packets(
    packets: &[MarketDataPacket],
    on_venue_time: impl Fn(&InstrumentId) -> bool,
) -> Vec<MarketDataPacket> {
    let mut by_instrument: BTreeMap<&InstrumentId, Vec<(usize, &MarketDataUpdate)>> =
        BTreeMap::new();
    let mut order = 0;
    for update in packets.iter().flat_map(MarketDataPacket::updates) {
        if on_venue_time(update.instrument()) {
            by_instrument
                .entry(update.instrument())
                .or_default()
                .push((order, update));
            order += 1;
        }
    }

    let mut stamped = Vec::with_capacity(order);
    for updates in by_instrument.into_values() {
        let first_venue_ns = updates
            .iter()
            .find_map(|(_, update)| update.header.venue_timestamp_ns);
        let mut clock = VenueTimeClock::new(first_venue_ns);
        for (order, update) in updates {
            let mut update = update.clone();
            clock.restamp(&mut update);
            let venue_ns = update.timestamp();
            stamped.push((venue_ns, order, update));
        }
    }
    stamped.sort_unstable_by_key(|(venue_ns, order, _)| (*venue_ns, *order));
    stamped
        .into_iter()
        .map(|(_, _, update)| MarketDataPacket::single(update))
        .collect()
}

/// Venue-time stamping state for one instrument across all replay windows.
pub struct VenueTimeClock {
    first_venue_ns: Option<Timestamp>,
    floor: Option<Timestamp>,
}

impl VenueTimeClock {
    /// Pass the first venue timestamp in the run, or None for an untimed feed.
    pub fn new(first_venue_ns: Option<Timestamp>) -> Self {
        Self {
            first_venue_ns,
            floor: None,
        }
    }

    /// Apply the same timestamp rules as [`venue_time_packets`] in replay order.
    /// The receive time stays in the header, for the simulator to tell which
    /// trades a reconnect recovered.
    pub fn restamp(&mut self, update: &mut MarketDataUpdate) {
        let received = update.timestamp();
        update
            .header
            .source_received_timestamp_ns
            .get_or_insert(received);
        let venue_ns = match (
            update.header.venue_timestamp_ns,
            self.floor,
            self.first_venue_ns,
        ) {
            (Some(venue_ns), _, _) => venue_ns,
            (None, _, _)
                if update.as_book_snapshot().is_some_and(|book| {
                    update.header.source_exchange == SourceExchange::Kalshi
                        || (book.bids.is_empty() && book.asks.is_empty())
                }) && !update.is_recorder_book_snapshot() =>
            {
                update.timestamp()
            }
            (None, _, None) => update.timestamp(),
            (None, Some(floor), Some(_)) => floor,
            (None, None, Some(first)) => first.min(update.timestamp()),
        };
        let venue_ns = self.floor.map_or(venue_ns, |floor| venue_ns.max(floor));
        self.floor = Some(venue_ns);
        update.set_timestamp(venue_ns);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::Side;
    use monte_engine::BookSnapshot;
    use monte_feed::{FeedBookLevel, TradeUpdate};

    #[test]
    fn venue_time_requires_a_fill_model_and_timestamped_market_data() {
        let supported = |instrument: &str| supports_venue_time(&InstrumentId::from(instrument));
        for instrument in [
            "ATLAS.BTCUSDTP",
            "BASED.BTCUSDTP",
            "CDC.BTCUSD",
            "CDC.BTCUSDP",
            "KUCOIN.BTCUSDT",
            "KUCOIN.BTCUSDTP",
            "TRAVIX.BTCUSDCP",
            "UPBIT.BTCKRW",
            "HYPERLIQUID.BTCUSDCP",
            "BINANCE.BTCUSDTP",
            "BITGET.BTCUSDTP",
            "BITGET.BTCUSDT",
            "ARCUS.BTCUSDGP",
            "BULLET.BTCUSDCP",
            "BYBIT.BTCUSDTP",
            "BYBIT.BTCUSDT",
            "LIGHTER.BTCUSDCP",
            "OKX.BTCUSDTP",
            "OKX.BTCUSDT",
            "HYPERLIQUID.OUTCOME.53892_YES",
            "BINANCE.BTCUSDT",
            // Spot, though its symbol ends in `P`.
            "BINANCE.BTCGBP",
            "COINBASE.BTCUSD",
            "EDGEX.BTCUSDCP",
            "KALSHI.KXBTC-26DEC31-T100000",
            "KALSHI.PERP.XRPUSDP",
            "EXTENDED.BTCUSDCP",
            "EXTENDED.BTCUSDC",
            "GATE.BTCUSDT",
            "GATE.BTCUSDTP",
            "KRAKEN.BTCUSD",
            "KRAKEN.BTCUSDP",
            "QFEX.AAPLUSDP",
            "ONDO.BTCUSDP",
            "POLYMARKET.FED-JAN-2027_YES_01234567",
        ] {
            assert!(supported(instrument), "{instrument}");
        }
        for instrument in [
            "HELLOTRADE.BTCUSDCP",
            "ASTER.BTCUSDTP",
            "BULK.BTCUSDCP",
            "GUM.BTCUSDCP",
            "AFPERPS.BTCUSDCP",
            "KURU1.MONUSDC",
            "KURU2.MONUSDC",
            "CRYSTAL.MONUSDC",
            "UNIV4.ETHUSDC",
            "SLIPSTREAM.99901.HYPEUSDC_100",
            "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
            "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
        ] {
            assert!(!supported(instrument), "{instrument}");
        }
    }

    const A: &str = "BYBIT.BTCUSDTP";
    const B: &str = "OKX.BTCUSDTP";

    fn trade(
        instrument: &str,
        received_ns: Timestamp,
        venue_ns: Option<Timestamp>,
    ) -> MarketDataUpdate {
        let mut update = MarketDataUpdate::trade_update(
            instrument,
            TradeUpdate::new(received_ns, Side::Buy, 100.0, received_ns as f64),
        );
        update.header.venue_timestamp_ns = venue_ns;
        update
    }

    fn image(instrument: &str, received_ns: Timestamp) -> MarketDataUpdate {
        MarketDataUpdate::recorder_book_snapshot(BookSnapshot::new(
            received_ns,
            InstrumentId::from(instrument),
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ))
    }

    /// Each restamped update as (instrument, venue time, receive time), the
    /// receive time read back from the trade's quantity.
    fn stamps(packets: &[MarketDataPacket]) -> Vec<(String, Timestamp, Option<Timestamp>)> {
        packets
            .iter()
            .map(|packet| {
                assert_eq!(packet.len(), 1);
                let update = &packet.updates()[0];
                (
                    update.instrument().to_string(),
                    update.timestamp(),
                    update
                        .as_trade_update()
                        .map(|trade| trade.size as Timestamp),
                )
            })
            .collect()
    }

    #[test]
    fn updates_match_on_venue_time_across_instruments() {
        // B's trade happened first at the venue but arrived last.
        let packets = [
            MarketDataPacket::single(trade(A, 100, Some(60))),
            MarketDataPacket::single(trade(A, 110, Some(70))),
            MarketDataPacket::single(trade(B, 120, Some(50))),
        ];
        assert_eq!(
            stamps(&venue_time_packets(&packets, |_| true)),
            vec![
                (B.to_string(), 50, Some(120)),
                (A.to_string(), 60, Some(100)),
                (A.to_string(), 70, Some(110)),
            ]
        );
    }

    #[test]
    fn an_instrument_never_steps_back_in_venue_time() {
        let packets = [
            MarketDataPacket::single(trade(A, 100, Some(60))),
            MarketDataPacket::single(trade(A, 110, Some(55))),
            MarketDataPacket::single(trade(A, 120, Some(80))),
        ];
        assert_eq!(
            stamps(&venue_time_packets(&packets, |_| true)),
            vec![
                (A.to_string(), 60, Some(100)),
                (A.to_string(), 60, Some(110)),
                (A.to_string(), 80, Some(120)),
            ]
        );
    }

    #[test]
    fn disconnect_clears_the_book_at_receipt_and_keeps_recovery_in_order() {
        let instrument = "HYPERLIQUID.BTCUSDCP";
        // Archive replay also emits ordinary snapshots for periodic images.
        let minute = MarketDataUpdate::book_snapshot(BookSnapshot::new(
            140,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(99.0, 1.0)],
            vec![FeedBookLevel::aggregate(101.0, 1.0)],
        ));
        let loss = MarketDataUpdate::book_snapshot(BookSnapshot::new(
            200,
            InstrumentId::from(instrument),
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ));
        let packets = [
            MarketDataPacket::single(trade(instrument, 100, Some(90))),
            MarketDataPacket::single(minute),
            MarketDataPacket::single(image(instrument, 150)),
            MarketDataPacket::single(loss),
            MarketDataPacket::single(trade(instrument, 210, Some(190))),
        ];
        let stamped = venue_time_packets(&packets, supports_venue_time);
        let times: Vec<_> = stamped.iter().map(MarketDataPacket::timestamp).collect();
        assert_eq!(times, [90, 90, 90, 200, 200]);
    }

    #[test]
    fn kalshi_untimed_reseed_cannot_restore_liquidity_during_a_gap() {
        let instrument = "KALSHI.TEST";
        let snapshot = |ts, asks: Vec<FeedBookLevel>| {
            MarketDataPacket::book_snapshot(BookSnapshot::new(
                ts,
                instrument,
                Vec::<FeedBookLevel>::new(),
                asks,
            ))
        };
        let packets = [
            MarketDataPacket::single(trade(instrument, 70, Some(60))),
            snapshot(100, vec![]),
            snapshot(200, vec![FeedBookLevel::aggregate(0.50, 5.)]),
            MarketDataPacket::single(image(instrument, 220)),
        ];
        let stamped = venue_time_packets(&packets, supports_venue_time);
        // The venue seed must wait for receipt. The subsequent recorder
        // image still inherits the preceding timestamp.
        let times: Vec<_> = stamped.iter().map(MarketDataPacket::timestamp).collect();
        assert_eq!(times, [60, 100, 200, 200]);
    }

    #[test]
    fn an_update_without_venue_time_takes_the_one_before_it() {
        // Binance spot partial book images are untimed, but trades carry venue time.
        let spot = "BINANCE.BTCUSDT";
        let packets = [
            MarketDataPacket::single(image(spot, 90)),
            MarketDataPacket::single(trade(spot, 100, Some(60))),
            MarketDataPacket::single(image(spot, 105)),
            MarketDataPacket::single(trade(spot, 110, Some(70))),
        ];
        let stamped = stamps(&venue_time_packets(&packets, supports_venue_time));
        assert_eq!(
            stamped,
            vec![
                (spot.to_string(), 60, None),
                (spot.to_string(), 60, Some(100)),
                (spot.to_string(), 60, None),
                (spot.to_string(), 70, Some(110)),
            ]
        );
    }

    #[test]
    fn an_update_before_the_first_venue_time_keeps_an_earlier_receive_time() {
        let packets = [
            MarketDataPacket::single(image(A, 40)),
            MarketDataPacket::single(trade(A, 100, Some(60))),
        ];
        assert_eq!(
            stamps(&venue_time_packets(&packets, |_| true)),
            vec![(A.to_string(), 40, None), (A.to_string(), 60, Some(100))]
        );
    }

    #[test]
    fn an_instrument_without_venue_time_stays_on_receive_time() {
        let packets = [
            MarketDataPacket::single(trade(A, 100, None)),
            MarketDataPacket::single(trade(A, 110, None)),
        ];
        assert_eq!(
            stamps(&venue_time_packets(&packets, |_| true)),
            vec![
                (A.to_string(), 100, Some(100)),
                (A.to_string(), 110, Some(110))
            ]
        );
    }

    #[test]
    fn only_the_instruments_on_venue_time_are_kept() {
        let packets = [MarketDataPacket::new(vec![
            trade(A, 100, Some(60)),
            trade(B, 100, Some(50)),
        ])];
        let on_venue_time = |instrument: &InstrumentId| instrument.as_str() == A;
        assert_eq!(
            stamps(&venue_time_packets(&packets, on_venue_time)),
            vec![(A.to_string(), 60, Some(100))]
        );
    }
}
