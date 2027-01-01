use monte_core::InstrumentId;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceExchange {
    AftermathPerps,
    /// ATLAS: absolute level changes from its `order_book` stream after a
    /// snapshot on subscribe, and trades.
    Atlas,
    /// Arcus perpetuals: sequenced changes to the best 100 levels a side, and
    /// trades.
    Arcus,
    Based,
    Binance,
    Bitget,
    /// Bullet perpetual futures: top-100 sequenced depth updates (`@depth100`) and trades (`@aggTrade`).
    Bullet,
    Bybit,
    Cdc,
    Coinbase,
    Extended,
    EdgeX,
    Gate,
    /// Gum Perps: a whole aggregate book image on every change, and trades.
    Gum,
    Hyperliquid,
    Kalshi,
    Kraken,
    KrakenFutures,
    Kucoin,
    Ondo,
    Kuru,
    /// Kuru's second-generation spot protocol (AccountCore custody, packed
    /// book and trade events). Separate from [`Self::Kuru`]: different
    /// contracts, events, and archive.
    Kuru2,
    Lighter,
    Okx,
    /// Phoenix Eternal on Solana: top-50 unified (FIFO + Spline) end-of-slot
    /// L2 book images and per-fill trades.
    Phoenix,
    Polymarket,
    Qfex,
    Crystal,
    HelloTrade,
    Travix,
    /// Uniswap v3 pools, drawn as a book of one-tick levels.
    Univ3,
    /// Uniswap v4 pools, drawn as a book of one-tick levels.
    Univ4,
    /// Aerodrome/Velodrome Slipstream CLMM pools, drawn as a book of one-tick levels.
    Slipstream,
    /// Pendle V2 AMM pools (`PT` and `YT`), projected into coupled books in `accountingAsset`.
    Pendle,
    /// Pendle off-chain Limit Order Book (`PT` and `YT`), pulsed Socket.IO snapshots in `accountingAsset`.
    PendleLob,
    Upbit,
    /// Databento order-by-order subscriptions (`XNAS.DBMBO.*`, `ARCX.DBMBO.*`,
    /// `BATS.DBMBO.*`, `XNYS.DBMBO.*`, `EDGX.DBMBO.*`), carrying the exchange
    /// venue prefix.
    DatabentoMbo(String),
    Other(String),
    Aster,
    /// BULK perpetual futures (market data only).
    Bulk,
}

fn is_databento_mbo_instrument(venue: &str, rest: &str) -> bool {
    matches!(venue, "XNAS" | "ARCX" | "BATS" | "XNYS" | "EDGX")
        && rest
            .split_once('.')
            .is_some_and(|(ns, sym)| ns == "DBMBO" && !sym.is_empty())
}

impl SourceExchange {
    /// Whether `instrument` names an order-by-order venue, read off its venue
    /// prefix without allocating; the same answer as
    /// `SourceExchange::from_instrument(instrument).is_order_by_order()`.
    pub fn instrument_is_order_by_order(instrument: &InstrumentId) -> bool {
        match instrument.as_str().split_once('.') {
            Some(("AFPERPS" | "KURU1" | "KURU2" | "CRYSTAL", _)) => true,
            Some((venue, rest)) if is_databento_mbo_instrument(venue, rest) => true,
            _ => false,
        }
    }

    pub fn from_instrument(instrument: &InstrumentId) -> Self {
        match instrument.as_str().split_once('.') {
            Some(("AFPERPS", _)) => Self::AftermathPerps,
            Some(("ARCUS", _)) => Self::Arcus,
            Some(("ASTER", _)) => Self::Aster,
            Some(("BULK", _)) => Self::Bulk,
            Some(("ATLAS", _)) => Self::Atlas,
            Some(("BASED", _)) => Self::Based,
            Some(("BINANCE", _)) => Self::Binance,
            Some(("BITGET", _)) => Self::Bitget,
            Some(("BULLET", _)) => Self::Bullet,
            Some(("BYBIT", _)) => Self::Bybit,
            Some(("CDC", _)) => Self::Cdc,
            Some(("COINBASE", _)) => Self::Coinbase,
            Some(("EXTENDED", _)) => Self::Extended,
            Some(("EDGEX", _)) => Self::EdgeX,
            Some(("GATE", _)) => Self::Gate,
            Some(("GUM", _)) => Self::Gum,
            Some(("HYPERLIQUID", _)) => Self::Hyperliquid,
            Some(("KALSHI", _)) => Self::Kalshi,
            Some(("KRAKEN", symbol)) if monte_core::is_perp_symbol(symbol) => Self::KrakenFutures,
            Some(("KRAKEN", _)) => Self::Kraken,
            Some(("ONDO", _)) => Self::Ondo,
            Some(("KUCOIN", _)) => Self::Kucoin,
            Some(("KURU1", _)) => Self::Kuru,
            Some(("KURU2", _)) => Self::Kuru2,
            Some(("LIGHTER", _)) => Self::Lighter,
            Some(("OKX", _)) => Self::Okx,
            Some(("PHOENIX", _)) => Self::Phoenix,
            Some(("POLYMARKET", _)) => Self::Polymarket,
            Some(("QFEX", _)) => Self::Qfex,
            Some(("CRYSTAL", _)) => Self::Crystal,
            Some(("HELLOTRADE", _)) => Self::HelloTrade,
            Some(("TRAVIX", _)) => Self::Travix,
            Some(("UNIV3", _)) => Self::Univ3,
            Some(("UNIV4", _)) => Self::Univ4,
            Some(("SLIPSTREAM", _)) => Self::Slipstream,
            Some(("PENDLE", _)) => Self::Pendle,
            Some(("PENDLELOB", _)) => Self::PendleLob,
            Some(("UPBIT", _)) => Self::Upbit,
            Some((venue, rest)) if is_databento_mbo_instrument(venue, rest) => {
                Self::DatabentoMbo(venue.to_owned())
            }
            Some((other, _)) => Self::Other(other.to_owned()),
            None => Self::Other(String::new()),
        }
    }

    /// Whether this venue's events are chain events. Those are timestamped by
    /// the block or checkpoint that contains them; everywhere else the honest
    /// clock is when the feed was received, which is what a live strategy
    /// actually had.
    pub fn is_onchain(&self) -> bool {
        match self {
            Self::AftermathPerps
            | Self::Kuru
            | Self::Kuru2
            | Self::Crystal
            | Self::Univ3
            | Self::Univ4
            | Self::Slipstream
            | Self::Pendle => true,
            Self::Arcus
            | Self::Aster
            | Self::Bulk
            | Self::Atlas
            | Self::Based
            | Self::Binance
            | Self::Bitget
            | Self::Bullet
            | Self::Bybit
            | Self::Cdc
            | Self::Coinbase
            | Self::Extended
            | Self::EdgeX
            | Self::Gate
            | Self::Gum
            | Self::Hyperliquid
            | Self::Kalshi
            | Self::Kraken
            | Self::KrakenFutures
            | Self::Kucoin
            | Self::Ondo
            | Self::Lighter
            | Self::Okx
            | Self::PendleLob
            | Self::Phoenix
            | Self::Polymarket
            | Self::Qfex
            | Self::HelloTrade
            | Self::Travix
            | Self::Upbit
            | Self::DatabentoMbo(_)
            | Self::Other(_) => false,
        }
    }

    /// Whether this venue's book is keyed by order. Only such a book can say
    /// which orders a trade or a newly resting order proves stale; see
    /// `Feed::remove_stale_orders`, and only such a book has the ids the
    /// simulator queues an order of ours behind.
    pub fn is_order_by_order(&self) -> bool {
        match self {
            Self::AftermathPerps
            | Self::Kuru
            | Self::Kuru2
            | Self::Crystal
            | Self::DatabentoMbo(_) => true,
            Self::Arcus
            | Self::Aster
            | Self::Bulk
            | Self::Atlas
            | Self::Based
            | Self::Binance
            | Self::Bitget
            | Self::Bullet
            | Self::Bybit
            | Self::Cdc
            | Self::Coinbase
            | Self::Extended
            | Self::EdgeX
            | Self::Gate
            | Self::Gum
            | Self::Hyperliquid
            | Self::Kalshi
            | Self::Kraken
            | Self::KrakenFutures
            | Self::Kucoin
            | Self::Ondo
            | Self::Lighter
            | Self::Okx
            | Self::Phoenix
            | Self::Polymarket
            | Self::Qfex
            | Self::HelloTrade
            | Self::Travix
            | Self::Univ3
            | Self::Univ4
            | Self::Slipstream
            | Self::Pendle
            | Self::PendleLob
            | Self::Upbit
            | Self::Other(_) => false,
        }
    }

    /// Whether this venue streams absolute level quantities for a book deep
    /// enough that a feed of it is worth capping, rather than the shallow
    /// image Hyperliquid sends on every message. A Coinbase ETH-USD book runs
    /// to about 19,500 levels, and a Binance BTCUSDT perp book from the
    /// diff-depth recorder to thousands, and a UNIV3, UNIV4, or SLIPSTREAM
    /// pool's drawn book to 501 levels a side. See `max_book_depth_bps` in
    /// `docs/concepts/strategies/README.md`.
    ///
    /// A Binance recording from the 20-level partial stream takes the cap too,
    /// but `MIN_RETAINED_LEVELS` never cuts it, so it does nothing there.
    pub fn caps_book_depth(&self) -> bool {
        match self {
            Self::Atlas
            | Self::Based
            | Self::Binance
            | Self::Bitget
            | Self::Bybit
            | Self::Cdc
            | Self::Coinbase
            | Self::Extended
            | Self::EdgeX
            | Self::Gate
            | Self::Kraken
            | Self::KrakenFutures
            | Self::Kucoin
            | Self::Ondo
            | Self::Lighter
            | Self::Okx
            | Self::Travix
            | Self::Univ3
            | Self::Univ4
            | Self::Slipstream => true,
            // Aster consumers skip periodic images. A trimmed level can
            // move back inside the cap without receiving another delta.
            Self::Aster
            | Self::Bulk
            | Self::AftermathPerps
            // At most 100 levels a side.
            | Self::Arcus
            | Self::Bullet
            | Self::Gum
            | Self::Hyperliquid
            | Self::Kalshi
            | Self::Kuru
            | Self::Kuru2
            | Self::Pendle
            | Self::PendleLob
            | Self::Phoenix
            | Self::Polymarket
            | Self::Qfex
            | Self::Crystal
            | Self::HelloTrade
            | Self::Upbit
            | Self::DatabentoMbo(_)
            | Self::Other(_) => false,
        }
    }

    /// Whether a feed of this venue has a whole book coming without asking,
    /// so it waits for that rather than seeding from `LEVEL_UPDATES_TO_SEED`
    /// level updates, which would price against only the levels that moved
    /// since the consumer connected. A venue that snapshots on subscribe
    /// alone (Coinbase, Lighter, OKX) has nothing to wait for, so its level
    /// updates still seed. So do Bybit's: its recorder has archived and
    /// published an image of its merged book every minute since 2026-10-29,
    /// but a replay of an older recording would wait for one that never
    /// comes.
    ///
    /// This asks what the feed can count on arriving, not who sends it or how
    /// it is tagged: Gum, Hyperliquid, HelloTrade, Ondo, PENDLELOB, QFEX, and Upbit send a whole book as
    /// every book message, Binance's diff-depth recorder, Bitget's recorder,
    /// CDC's book recorder, Extended's recorder (1-minute merged-book snapshots),
    /// Gate's OBU recorder, KuCoin's OBU recorder, the Kraken
    /// recorder, Polymarket's recorder, and the Travix recorder archive an image
    /// of their own book every minute and publish it as a venue snapshot (Bitget's,
    /// CDC's, Extended's, Gate's, KuCoin's, Kraken's, Polymarket's, and
    /// Travix's from their first recording). Kalshi, the order-keyed recorders and
    /// the PENDLE, UNIV3, UNIV4, and SLIPSTREAM recorders publish one a minute as a recorder
    /// snapshot (`MarketDataUpdate::is_recorder_book_snapshot`). All three
    /// wait. See `Feed::is_valid` and `docs/architecture/feed-validity.md`.
    ///
    /// Only Aster, Binance, Bitget, CDC, Extended, Gate, Kalshi, KuCoin, Kraken,
    /// Polymarket, and Travix are held back by this. Every other venue answering true
    /// publishes no level update for the seeding count to reach: the four
    /// above send whole books alone, and an order-keyed venue's updates go
    /// through `Feed::apply_order_book_update`, which never counted. Non-MBO
    /// Databento subscriptions send a whole book as every message, so `Other`
    /// leaves them where they already were; Databento MBO (`XNAS.DBMBO.*`,
    /// `ARCX.DBMBO.*`, `BATS.DBMBO.*`, `XNYS.DBMBO.*`, `EDGX.DBMBO.*`) maps
    /// to `DatabentoMbo` and waits for a snapshot like every other order-keyed
    /// venue.
    pub fn feed_waits_for_a_snapshot(&self) -> bool {
        match self {
            Self::AftermathPerps
            | Self::Arcus
            | Self::Aster
            | Self::Based
            | Self::Binance
            | Self::Bitget
            | Self::Bullet
            | Self::Bulk
            | Self::Cdc
            | Self::Extended
            | Self::EdgeX
            | Self::Gate
            | Self::Gum
            | Self::Hyperliquid
            | Self::HelloTrade
            | Self::Kalshi
            | Self::Kraken
            | Self::KrakenFutures
            | Self::Kucoin
            | Self::Ondo
            | Self::Kuru
            | Self::Kuru2
            | Self::Pendle
            | Self::PendleLob
            | Self::Phoenix
            | Self::Polymarket
            | Self::Qfex
            | Self::Crystal
            | Self::Travix
            | Self::Univ3
            | Self::Univ4
            | Self::Slipstream
            | Self::Upbit
            | Self::DatabentoMbo(_) => true,
            // ATLAS, like Lighter, snapshots only on subscribe.
            Self::Atlas | Self::Bybit | Self::Coinbase | Self::Lighter | Self::Okx => false,
            // An unknown venue keeps the seeding it had before it was named.
            Self::Other(_) => false,
        }
    }

    /// Whether this venue's public trades lead the book update that takes the
    /// liquidity they traded, so a feed applies the trade to its own book
    /// rather than waiting. Measured per venue over recorded data, not a
    /// venue guarantee: see `docs/analysis/leading-trades.md`.
    /// An order-by-order venue needs none of it, since its order events
    /// already carry the book change.
    pub fn trades_lead_the_book(&self) -> bool {
        match self {
            Self::Bullet
            | Self::Bybit
            | Self::EdgeX
            | Self::Cdc
            | Self::HelloTrade
            | Self::Kraken
            | Self::Okx
            | Self::Ondo
            | Self::Qfex => true,
            // ATLAS uses sequence-gated cleaning (`trades_lead_the_book_by_sequence`);
            // Based and Kalshi are not measured yet.
            // BULK stays off: subtracting trades left the best bid or ask wrong for
            // longer on its one three-hour weekday recording (see leading-trades.md).
            Self::AftermathPerps
            | Self::Arcus
            | Self::Aster
            | Self::Atlas
            | Self::Based
            | Self::Binance
            | Self::Bitget
            | Self::Bulk
            | Self::Coinbase
            | Self::Extended
            | Self::Gate
            | Self::Gum
            | Self::Hyperliquid
            | Self::Kalshi
            | Self::Kucoin
            | Self::Kuru
            | Self::Kuru2
            | Self::Lighter
            | Self::Pendle
            | Self::PendleLob
            | Self::Phoenix
            | Self::Polymarket
            | Self::Crystal
            | Self::Travix
            | Self::Univ3
            | Self::Univ4
            | Self::Slipstream
            | Self::Upbit
            | Self::DatabentoMbo(_)
            | Self::KrakenFutures
            | Self::Other(_) => false,
        }
    }

    /// Whether a public trade may be applied to the local book only when its
    /// source sequence (and venue timestamp, when present) proves the book has
    /// not yet reflected it.
    ///
    /// Used for ATLAS, where `trades` carries `core:<seq>:<idx>` in the same
    /// sequence space as `order_book`'s `updateId` and usually leads the 50 ms
    /// `order_book` flush (~88–90%), but trails on fills occurring within ~5–6 ms
    /// before a flush tick (and trails real-time `bbo` updates).
    pub fn trades_lead_the_book_by_sequence(&self) -> bool {
        matches!(self, Self::Atlas)
    }
}
