use monte_core::InstrumentId;
use monte_core::venue_capabilities::{venue_capabilities, venue_capabilities_for_instrument};
use monte_engine::SourceExchange;
use monte_execution::CancelOrderIdentifier;

/// How a venue's orders are cancelled, from the venue capability table
/// (`monte_core::venue_capabilities`). The live runtime and strategy
/// simulation both read it, so a simulated order waits for its ack exactly
/// when a live order on its venue does: Kuru, KURU2, and Coinbase cancel by an ID
/// only the ack provides; Crystal, HelloTrade, Hyperliquid, and Lighter by one
/// the adapter assigns before sending.
pub fn cancel_identifier_for_exchange(exchange: &SourceExchange) -> CancelOrderIdentifier {
    let venue = match exchange {
        SourceExchange::AftermathPerps => "AFPERPS",
        SourceExchange::Aster => "ASTER",
        SourceExchange::Bulk => "BULK",
        SourceExchange::Atlas => "ATLAS",
        SourceExchange::Based => "BASED",
        SourceExchange::Binance => "BINANCE",
        SourceExchange::Bitget => "BITGET",
        SourceExchange::Bybit => "BYBIT",
        SourceExchange::Cdc => "CDC",
        SourceExchange::Coinbase => "COINBASE",
        SourceExchange::EdgeX => "EDGEX",
        SourceExchange::Extended => "EXTENDED",
        SourceExchange::Gate => "GATE",
        SourceExchange::Hyperliquid => "HYPERLIQUID",
        SourceExchange::Kraken | SourceExchange::KrakenFutures => "KRAKEN",
        SourceExchange::Kucoin => "KUCOIN",
        SourceExchange::Ondo => "ONDO",
        SourceExchange::Arcus => "ARCUS",
        SourceExchange::Bullet => "BULLET",
        SourceExchange::Gum => "GUM",
        SourceExchange::Kuru => "KURU1",
        SourceExchange::Kuru2 => "KURU2",
        SourceExchange::Lighter => "LIGHTER",
        SourceExchange::Okx => "OKX",
        SourceExchange::Phoenix => "PHOENIX",
        SourceExchange::Polymarket => "POLYMARKET",
        SourceExchange::Qfex => "QFEX",
        SourceExchange::Kalshi => "KALSHI",
        SourceExchange::Travix => "TRAVIX",
        SourceExchange::Crystal => "CRYSTAL",
        SourceExchange::HelloTrade => "HELLOTRADE",
        SourceExchange::Univ3 => "UNIV3",
        SourceExchange::Univ4 => "UNIV4",
        SourceExchange::Slipstream => "SLIPSTREAM",
        SourceExchange::Pendle => "PENDLE",
        SourceExchange::PendleLob => "PENDLELOB",
        SourceExchange::Upbit => "UPBIT",
        SourceExchange::DatabentoMbo(venue) => venue.as_str(),
        SourceExchange::Other(venue) => venue.as_str(),
    };
    cancel_identifier(venue_capabilities(venue).cancels_before_ack())
}

fn cancel_identifier(cancels_before_ack: bool) -> CancelOrderIdentifier {
    if cancels_before_ack {
        CancelOrderIdentifier::InternalOrderId
    } else {
        CancelOrderIdentifier::VenueOrderId
    }
}

/// [`cancel_identifier_for_exchange`] for the venue of an instrument.
pub fn cancel_identifier_for_instrument(instrument: &InstrumentId) -> CancelOrderIdentifier {
    cancel_identifier(venue_capabilities_for_instrument(instrument).cancels_before_ack())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instruments_cancel_as_their_live_venue_does() {
        for instrument in [
            "AFPERPS.BTCUSDCP",
            "KURU1.MONUSDC",
            "KURU2.MONUSDC",
            "COINBASE.BTCUSD",
            "EDGEX.BTCUSDCP",
            "TRAVIX.MONUSDCP",
            "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
        ] {
            assert_eq!(
                cancel_identifier_for_instrument(&InstrumentId::from(instrument)),
                CancelOrderIdentifier::VenueOrderId,
                "{instrument}"
            );
        }
        for instrument in [
            "ATLAS.BTCUSDTP",
            "CRYSTAL.MONUSDC",
            "HELLOTRADE.BTCUSD",
            "HYPERLIQUID.MONUSDCP",
            "LIGHTER.MONUSDCP",
            "EXTENDED.BTCUSDCP",
            "BINANCE.MONUSDTP",
            "MONUSDC",
        ] {
            assert_eq!(
                cancel_identifier_for_instrument(&InstrumentId::from(instrument)),
                CancelOrderIdentifier::InternalOrderId,
                "{instrument}"
            );
        }
    }
}
