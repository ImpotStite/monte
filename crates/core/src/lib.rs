pub mod build_info;
pub mod clock;
pub mod endpoint_url;
pub mod fees;
pub mod logging;
pub mod nats_auth;
pub mod signal_envelope;
pub mod strategy_subjects;
pub mod strategy_telemetry;
pub mod venue_capabilities;

use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Venue IDs renamed after data was recorded under the old name, as
/// `(old, new)`. Archived segments, sidecars, configs, and database rows keep
/// the old name, so every instrument and feed ID is read through
/// [`canonical_id`], which rewrites an old venue prefix to the new one.
pub const RENAMED_VENUES: &[(&str, &str)] = &[("KURU", "KURU1")];

/// `value` with a renamed venue prefix (`KURU.MONUSDC`) rewritten to its
/// current name (`KURU1.MONUSDC`); any other value unchanged.
pub fn canonical_id(value: &str) -> std::borrow::Cow<'_, str> {
    for (old, new) in RENAMED_VENUES {
        if let Some(rest) = value.strip_prefix(old) {
            if rest.starts_with('.') {
                return std::borrow::Cow::Owned(format!("{new}{rest}"));
            }
        }
    }
    std::borrow::Cow::Borrowed(value)
}

/// The name persisted data uses for `venue`: `KURU` for `KURU1`. Archive
/// paths, catalogs, and live subjects keep the old name.
pub fn persisted_venue(venue: &str) -> &str {
    RENAMED_VENUES
        .iter()
        .find(|(_, new)| *new == venue)
        .map_or(venue, |(old, _)| old)
}

/// Spot quote currencies that end in `P`, so a spot pair quoted in one
/// (`BINANCE.BTCGBP`) would otherwise read as a perp.
const SPOT_QUOTES_ENDING_IN_P: &[&str] = &["GBP"];

/// Whether `symbol`, the part of an instrument ID after the venue
/// (`BTCUSDTP` in `BINANCE.BTCUSDTP`), names a perp. Naming rules end a
/// perp's symbol in `P`, but on a venue that names spot by the raw pair
/// (Binance, Bybit) a spot pair quoted in a currency ending in `P` does too;
/// those are spot. `PENDLE.`, `PENDLELOB.`, and `POLYMARKET.` instruments and `OUTCOME.`
/// symbols/instruments (such as Hyperliquid HIP-4 outcomes) always return
/// `false`.
/// Kalshi uses the `PERP.` namespace for perps, even when an event ticker ends in `P`.
pub fn is_perp_symbol(symbol: &str) -> bool {
    if let Some((first, tail)) = symbol.split_once('.') {
        if first.eq_ignore_ascii_case("POLYMARKET")
            || first.eq_ignore_ascii_case("PENDLE")
            || first.eq_ignore_ascii_case("PENDLELOB")
            || first.eq_ignore_ascii_case("OUTCOME")
            || tail
                .split_once('.')
                .is_some_and(|(ns, _)| ns.eq_ignore_ascii_case("OUTCOME"))
        {
            return false;
        }
        if first.eq_ignore_ascii_case("KALSHI") {
            return tail.starts_with("PERP.");
        }
    }
    if symbol.starts_with("PERP.") {
        return true;
    }
    symbol.ends_with('P')
        && !SPOT_QUOTES_ENDING_IN_P
            .iter()
            .any(|quote| symbol.ends_with(quote))
}

/// Whether a full `EXCHANGE.SYMBOL` instrument ID names a perpetual swap.
/// Venues that never list perpetuals (such as `PENDLE`, `PENDLELOB`, and `POLYMARKET`)
/// always return `false` regardless of the symbol suffix.
/// Kalshi perpetuals use the `KALSHI.PERP.` namespace.
pub fn is_perp_instrument(instrument: &str) -> bool {
    let Some((venue, symbol)) = instrument.split_once('.') else {
        return is_perp_symbol(instrument);
    };
    if venue.eq_ignore_ascii_case("POLYMARKET")
        || venue.eq_ignore_ascii_case("PENDLE")
        || venue.eq_ignore_ascii_case("PENDLELOB")
    {
        return false;
    }
    if venue.eq_ignore_ascii_case("KALSHI") {
        return symbol.starts_with("PERP.");
    }
    is_perp_symbol(symbol)
}

fn keep_id(value: &str) -> std::borrow::Cow<'_, str> {
    std::borrow::Cow::Borrowed(value)
}

/// A new allocation for every id: for kinds with no bound on how many a
/// process makes, such as order ids.
fn allocated_id(value: &str) -> Arc<str> {
    Arc::from(value)
}

/// The one allocation every equal id of a bounded kind shares, so comparing
/// two of them usually stops at their pointers. Each distinct value is kept
/// for the life of the process, which is why only kinds a process makes a
/// handful of (instruments, feeds, signals) are interned.
fn interned_id(value: &str) -> Arc<str> {
    use std::collections::HashSet;
    use std::sync::{OnceLock, RwLock};
    static IDS: OnceLock<RwLock<HashSet<Arc<str>>>> = OnceLock::new();
    let ids = IDS.get_or_init(Default::default);
    if let Some(id) = ids.read().unwrap().get(value) {
        return Arc::clone(id);
    }
    let mut ids = ids.write().unwrap();
    if let Some(id) = ids.get(value) {
        return Arc::clone(id);
    }
    let id: Arc<str> = Arc::from(value);
    ids.insert(Arc::clone(&id));
    id
}

macro_rules! id_type {
    ($name:ident, $store:path) => {
        id_type!($name, keep_id, $store);
    };
    ($name:ident, $normalize:path, $store:path) => {
        /// Shared, so cloning one copies a pointer: books and signal
        /// snapshots clone ids on every update. Equality and order are the
        /// string's; two ids on one allocation are equal without reading it.
        #[derive(Clone, Debug)]
        pub struct $name(Arc<str>);

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                Arc::ptr_eq(&self.0, &other.0) || self.0 == other.0
            }
        }

        impl Eq for $name {}

        impl PartialOrd for $name {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }

        impl Ord for $name {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                if Arc::ptr_eq(&self.0, &other.0) {
                    return std::cmp::Ordering::Equal;
                }
                self.0.cmp(&other.0)
            }
        }

        /// The string's hash, as equality is the string's: an id on its own
        /// allocation must hash as an interned one does.
        impl std::hash::Hash for $name {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.0.hash(state)
            }
        }

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self::from(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self::from(value.as_str())
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self($store($normalize(value).as_ref()))
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                String::deserialize(deserializer).map(Self::from)
            }
        }
    };
}

id_type!(ExchangeId, interned_id);
id_type!(InstrumentId, canonical_id, interned_id);
id_type!(FeedId, canonical_id, interned_id);
id_type!(SignalId, interned_id);
id_type!(ActorId, interned_id);
id_type!(StrategyId, interned_id);
id_type!(OrderId, allocated_id);
mod internal_order_id;
pub use internal_order_id::{InternalOrderId, OrderIdBuffer};
id_type!(VenueOrderId, allocated_id);

/// The book that orders in `instrument` execute against, named by the
/// instrument ID its market data arrives under. Today that is always
/// `instrument` itself. It follows from the ID rather than from a setting,
/// since a wrong one would fill orders against another market.
pub fn execution_book(instrument: &InstrumentId) -> InstrumentId {
    instrument.clone()
}

/// Event timestamp in nanoseconds since the Unix epoch.
pub type Timestamp = u64;

/// One completed interval. Prices are in quote per base and volume is in base.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Candle {
    pub start_ns: Timestamp,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

/// Identity of the packet driving an action, to the extent recorded by the feed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MarketDataTrigger {
    pub exchange: String,
    pub instrument: InstrumentId,
    #[serde(default)]
    pub channel: Option<String>,
    pub publisher_session_id: Option<String>,
    pub publisher_sequence: Option<u64>,
    pub source_sequence: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionLifecycleTimestamps {
    pub source_event_ts: Option<Timestamp>,
    pub feed_receive_ts: Option<Timestamp>,
    pub packet_publish_ts: Option<Timestamp>,
    pub packet_receive_ts: Option<Timestamp>,
    pub decision_ts: Option<Timestamp>,
    /// The request leaves the queue between the strategy and the venue
    /// client's worker, which has not signed or batched it yet. It entered
    /// just after `decision_ts`. Empty where nothing was sent.
    pub worker_receive_ts: Option<Timestamp>,
    /// The send to the venue starts, after signing. Post-trade files written
    /// before the rename call it `rpc_submit_start_ts`.
    #[serde(alias = "rpc_submit_start_ts")]
    pub send_start_ts: Option<Timestamp>,
    /// We finished writing the request. Empty where nothing measures that,
    /// such as an HTTP or gRPC call that returns only with the response, so
    /// `send_start_ts` alone says a request was sent. In older files, REST
    /// and RPC sends recorded the response's time here. Formerly
    /// `rpc_submit_done_ts`.
    #[serde(alias = "rpc_submit_done_ts")]
    pub send_done_ts: Option<Timestamp>,
    pub receipt_poll_start_ts: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseLifecycleTimestamps {
    /// The venue's answer is seen. Formerly `receipt_observed_ts`.
    #[serde(alias = "receipt_observed_ts")]
    pub answer_observed_ts: Option<Timestamp>,
    /// The venue's own time for the answer, where it gave one: the time in
    /// the venue's message off chain, the block's time on chain. Never our
    /// clock; `None` for an answer the venue gave no time for, such as a
    /// local refusal. Formerly `chain_block_ts`.
    #[serde(alias = "chain_block_ts")]
    pub venue_ts: Option<Timestamp>,
    pub response_apply_ts: Option<Timestamp>,
    pub latest_market_data_source_ts_seen: Option<Timestamp>,
    pub latest_market_data_receive_ts_seen: Option<Timestamp>,
}

pub fn wall_timestamp_ns() -> Timestamp {
    if let Some(now_ns) = clock::simulated_now_ns() {
        return now_ns;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before Unix epoch")
        .as_nanos()
        .min(u128::from(Timestamp::MAX)) as Timestamp
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    /// The snake_case name, matching the serde encoding.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Limit,
    Ioc,
}

impl OrderType {
    /// The snake_case name, matching the serde encoding.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::Ioc => "ioc",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    Gtc,
    Ioc,
}

impl TimeInForce {
    /// The snake_case name, matching the serde encoding.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gtc => "gtc",
            Self::Ioc => "ioc",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: f64,
    pub quantity: f64,
}

impl BookLevel {
    pub fn new(price: f64, quantity: f64) -> Self {
        Self { price, quantity }
    }
}

/// A book as the strategy prices against it.
///
/// The levels are shared rather than owned: a feed hands out the side it
/// already holds, so building one of these is a pair of reference counts
/// instead of a copy of the whole book.
#[derive(Clone, Debug, PartialEq)]
pub struct BookEvent {
    pub instrument: InstrumentId,
    pub bids: Arc<Vec<BookLevel>>,
    pub asks: Arc<Vec<BookLevel>>,
    /// Timestamp (nanoseconds since the Unix epoch) of the most recent book
    /// update applied to this book, or `None` when none has been recorded.
    pub timestamp: Option<Timestamp>,
}

impl BookEvent {
    pub fn new(
        instrument: impl Into<InstrumentId>,
        bids: impl Into<Vec<BookLevel>>,
        asks: impl Into<Vec<BookLevel>>,
    ) -> Self {
        Self::from_shared(instrument, Arc::new(bids.into()), Arc::new(asks.into()))
    }

    /// Takes the sides as they already rest, without copying them.
    pub fn from_shared(
        instrument: impl Into<InstrumentId>,
        bids: Arc<Vec<BookLevel>>,
        asks: Arc<Vec<BookLevel>>,
    ) -> Self {
        Self {
            instrument: instrument.into(),
            bids,
            asks,
            timestamp: None,
        }
    }

    pub fn with_timestamp(mut self, timestamp: Option<Timestamp>) -> Self {
        self.timestamp = timestamp;
        self
    }

    pub fn best_bid(&self) -> Option<BookLevel> {
        self.bids.first().copied()
    }

    pub fn best_ask(&self) -> Option<BookLevel> {
        self.asks.first().copied()
    }

    /// Best bid above best ask: a book no venue can have, so it is wrong.
    pub fn is_crossed(&self) -> bool {
        matches!(
            (self.best_bid(), self.best_ask()),
            (Some(bid), Some(ask)) if bid.price > ask.price
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeEvent {
    pub instrument: InstrumentId,
    pub price: f64,
    pub quantity: f64,
}

impl TradeEvent {
    pub fn new(instrument: impl Into<InstrumentId>, price: f64, quantity: f64) -> Self {
        Self {
            instrument: instrument.into(),
            price,
            quantity,
        }
    }
}

#[cfg(test)]
mod is_perp_symbol_tests {
    use super::{is_perp_instrument, is_perp_symbol};

    #[test]
    fn a_trailing_p_names_a_perp_unless_it_ends_a_spot_quote() {
        for (symbol, perp) in [
            ("BTCUSDTP", true),
            ("BTCUSDCP", true),
            ("XYZ.TSLAUSDCP", true),
            ("MONAUSDP", true),
            ("BTCUSDT", false),
            ("HYPEUSDC", false),
            ("BTCGBP", false),
            ("POLYMARKET.BTC-UPDOWN-5M-1796977800_UP", false),
            ("POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172", false),
            ("KALSHI.KXTRUMP", false),
            ("KALSHI.PERP.BTCUSDP", true),
            ("PERP.BTCUSDP", true),
            ("KALSHI.PERP.USDJPYP", true),
            ("KALSHI.PERP.BRENTUSDP", true),
            ("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C", false),
            ("PENDLE.143.YT_SUSDE_28JAN2027_9BF15P", false),
            ("PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C", false),
            ("PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15P", false),
            ("OUTCOME.53892_YES", false),
            ("OUTCOME.70373_NOP", false),
            ("HYPERLIQUID.OUTCOME.70373_NOP", false),
        ] {
            assert_eq!(is_perp_symbol(symbol), perp, "{symbol}");
        }
    }

    #[test]
    fn polymarket_and_pendle_instruments_are_never_perps() {
        for (instrument, perp) in [
            ("BINANCE.BTCUSDTP", true),
            ("BINANCE.BTCGBP", false),
            ("HYPERLIQUID.XYZ.TSLAUSDCP", true),
            ("HYPERLIQUID.OUTCOME.53892_YES", false),
            ("HYPERLIQUID.OUTCOME.70373_NOP", false),
            ("POLYMARKET.BTC-UPDOWN-5M-1796977800_UP", false),
            ("POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172", false),
            ("KALSHI.KXBTC-26DEC31-T100000", false),
            ("KALSHI.KXTRUMP", false),
            ("KALSHI.PERP.BTCUSDP", true),
            ("KALSHI.PERP.XRPUSDP", true),
            ("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C", false),
            ("PENDLE.143.YT_SUSDE_28JAN2027_9BF15P", false),
            ("PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C", false),
            ("PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15P", false),
        ] {
            assert_eq!(is_perp_instrument(instrument), perp, "{instrument}");
        }
    }
}

#[cfg(test)]
mod canonical_id_tests {
    use super::*;

    #[test]
    fn a_renamed_venue_prefix_reads_as_its_new_name() {
        assert_eq!(InstrumentId::from("KURU.MONUSDC").as_str(), "KURU1.MONUSDC");
        assert_eq!(
            InstrumentId::new("KURU.MONUSDC".to_string()).as_str(),
            "KURU1.MONUSDC"
        );
        assert_eq!(
            FeedId::from("KURU.MONUSDC.default").as_str(),
            "KURU1.MONUSDC.default"
        );
        let parsed: InstrumentId = serde_json::from_str("\"KURU.MONUSDC\"").unwrap();
        assert_eq!(parsed, InstrumentId::from("KURU1.MONUSDC"));
    }

    #[test]
    fn other_ids_are_unchanged() {
        for id in [
            "KURU1.MONUSDC",
            "KURU2.MONUSDC",
            "KURUX.MONUSDC",
            "COINBASE.MONUSD",
            "KURU",
        ] {
            assert_eq!(InstrumentId::from(id).as_str(), id);
        }
        assert_eq!(SignalId::from("KURU.MONUSDC").as_str(), "KURU.MONUSDC");
    }
}

#[cfg(test)]
mod lifecycle_timestamp_tests {
    use super::*;

    /// Post-trade JSONL written before the send and answer times were renamed
    /// still reads, under the new names.
    #[test]
    fn records_written_under_the_old_names_still_read() {
        let action: ActionLifecycleTimestamps =
            serde_json::from_str(r#"{"rpc_submit_start_ts": 7, "rpc_submit_done_ts": 9}"#).unwrap();
        assert_eq!(action.send_start_ts, Some(7));
        assert_eq!(action.send_done_ts, Some(9));
        let response: ResponseLifecycleTimestamps =
            serde_json::from_str(r#"{"receipt_observed_ts": 11, "chain_block_ts": 10}"#).unwrap();
        assert_eq!(response.answer_observed_ts, Some(11));
        assert_eq!(response.venue_ts, Some(10));
        let written = serde_json::to_string(&action).unwrap();
        assert!(written.contains("\"send_start_ts\":7"), "{written}");
    }
}

#[cfg(test)]
mod id_tests {
    use super::*;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    fn hash_of(id: &impl Hash) -> u64 {
        let mut hasher = DefaultHasher::new();
        id.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn equal_instrument_ids_share_one_allocation_however_they_are_made() {
        let parsed: InstrumentId = serde_json::from_str("\"KURU2.MONUSDC\"").unwrap();
        let from_string = InstrumentId::from(String::from("KURU2.MONUSDC"));
        let from_str = InstrumentId::from("KURU2.MONUSDC");
        assert!(Arc::ptr_eq(&parsed.0, &from_string.0));
        assert!(Arc::ptr_eq(&parsed.0, &from_str.0));
        // A renamed venue's old name lands on the current name's allocation.
        assert!(Arc::ptr_eq(
            &InstrumentId::from("KURU.MONUSDC").0,
            &InstrumentId::from("KURU1.MONUSDC").0
        ));
    }

    #[test]
    fn order_ids_are_not_kept_for_the_life_of_the_process() {
        let first = OrderId::from("order-1");
        let second = OrderId::from("order-1");
        assert!(!Arc::ptr_eq(&first.0, &second.0));
        assert_eq!(first, second);
        assert_eq!(first.cmp(&second), std::cmp::Ordering::Equal);
        assert_eq!(hash_of(&first), hash_of(&second));
    }

    #[test]
    fn ids_compare_and_hash_as_their_strings() {
        let btc = InstrumentId::from("BINANCE.BTCUSDTP");
        let eth = InstrumentId::from("BINANCE.ETHUSDTP");
        assert!(btc < eth);
        assert_ne!(btc, eth);
        assert_eq!(
            hash_of(&btc),
            hash_of(&"BINANCE.BTCUSDTP".to_owned().as_str())
        );
        let mut sorted = vec![eth.clone(), btc.clone()];
        sorted.sort();
        assert_eq!(sorted, [btc, eth]);
    }
}
