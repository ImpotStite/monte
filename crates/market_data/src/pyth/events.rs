//! One Pyth Pro tick: how it reads from the live stream and from REST
//! history, how it is archived, and the normalizer that turns it into
//! market data updates for replay and the live stream alike.
//!
//! A fixed-rate channel sends every feed on every tick whether or not its
//! price changed. Every tick is archived as published. Only a fresh quote
//! becomes a book update: one whose `feedUpdateTimestamp` is later than the
//! last one applied (or, where history reports none, whose bid, ask, or price
//! differs from the tick before). A tick that carries a price forward (a
//! closed market, or too few publishers) normalizes to nothing, except that
//! the book is cleared, once, when its quote stops being one to act on: the
//! market's session is `closed`, or the quote is more than
//! [`STALE_QUOTE_AGE_NS`] older than the tick. A cleared book leaves the feed
//! unseeded, which holds every strategy reading it until a fresh quote
//! arrives.

use crate::recorder_common::{optional_long_value, optional_value, timestamp_us_to_ns};
use anyhow::{Context, Result, bail};
use apache_avro::types::Value;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::FeedBookLevel;
use monte_venues::pyth::NOMINAL_QUANTITY;
use serde::Deserialize;

/// How much older than its tick a quote (`feedUpdateTimestamp`) may be and
/// still be acted on: the age at which the live runtime judges arriving data
/// stale.
pub(crate) const STALE_QUOTE_AGE_NS: i64 = 30_000_000_000;

/// The `marketSession` of a market outside its trading hours.
const CLOSED_SESSION: &str = "closed";

/// One feed's quote at one tick, as archived.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PythTick {
    /// The tick (`timestampUs` / `publish_time`), in ns: the replay clock.
    pub(crate) ts_update_ns: i64,
    /// When the price was generated (`feedUpdateTimestamp`), in ns.
    pub(crate) ts_feed_ns: Option<i64>,
    /// When our socket read returned it; `None` when backfilled.
    pub(crate) ts_local_recv_ns: Option<i64>,
    pub(crate) price_feed_id: u32,
    pub(crate) exponent: i32,
    pub(crate) price: Option<i64>,
    pub(crate) best_bid_price: Option<i64>,
    pub(crate) best_ask_price: Option<i64>,
    pub(crate) confidence: Option<i64>,
    pub(crate) publisher_count: Option<i32>,
    pub(crate) market_session: Option<String>,
    pub(crate) update_market_session: Option<String>,
}

impl PythTick {
    /// The archive row, carrying the envelope's `sequence_number`.
    pub(crate) fn to_avro(&self, sequence_number: i64, symbol: &str, channel: &str) -> Value {
        Value::Record(vec![
            ("eventType".into(), Value::Enum(1, "Quote".into())),
            ("sequenceNumber".into(), Value::Long(sequence_number)),
            ("tsUpdateNs".into(), Value::Long(self.ts_update_ns)),
            ("tsFeedNs".into(), optional_long_value(self.ts_feed_ns)),
            (
                "tsLocalRecvNs".into(),
                optional_long_value(self.ts_local_recv_ns),
            ),
            ("priceFeedId".into(), Value::Int(self.price_feed_id as i32)),
            ("symbol".into(), Value::String(symbol.to_owned())),
            ("channel".into(), Value::String(channel.to_owned())),
            ("exponent".into(), Value::Int(self.exponent)),
            ("price".into(), optional_long_value(self.price)),
            (
                "bestBidPrice".into(),
                optional_long_value(self.best_bid_price),
            ),
            (
                "bestAskPrice".into(),
                optional_long_value(self.best_ask_price),
            ),
            ("confidence".into(), optional_long_value(self.confidence)),
            (
                "publisherCount".into(),
                optional_value(self.publisher_count.map(Value::Int)),
            ),
            (
                "marketSession".into(),
                optional_value(self.market_session.clone().map(Value::String)),
            ),
            (
                "updateMarketSession".into(),
                optional_value(self.update_market_session.clone().map(Value::String)),
            ),
        ])
    }

    /// One feed of a live `streamUpdated` message published at
    /// `timestamp_us`, received at `received_ns`.
    pub(crate) fn from_stream(
        feed: &StreamFeed,
        timestamp_us: i64,
        received_ns: i64,
    ) -> Result<Self> {
        Ok(Self {
            ts_update_ns: timestamp_us_to_ns("Pyth", timestamp_us)?,
            ts_feed_ns: feed
                .feed_update_timestamp
                .as_ref()
                .map(|value| {
                    value
                        .mantissa("feedUpdateTimestamp")
                        .and_then(|us| timestamp_us_to_ns("Pyth", us))
                })
                .transpose()?,
            ts_local_recv_ns: Some(received_ns),
            price_feed_id: feed.price_feed_id,
            exponent: feed
                .exponent
                .with_context(|| format!("Pyth feed {} sent no exponent", feed.price_feed_id))?,
            price: feed
                .price
                .as_ref()
                .map(|value| value.mantissa("price"))
                .transpose()?,
            best_bid_price: feed
                .best_bid_price
                .as_ref()
                .map(|value| value.mantissa("bestBidPrice"))
                .transpose()?,
            best_ask_price: feed
                .best_ask_price
                .as_ref()
                .map(|value| value.mantissa("bestAskPrice"))
                .transpose()?,
            confidence: feed
                .confidence
                .as_ref()
                .map(|value| value.mantissa("confidence"))
                .transpose()?,
            publisher_count: feed.publisher_count,
            market_session: feed.market_session.clone(),
            update_market_session: feed.update_market_session.clone(),
        })
    }

    /// One row of REST `price/range`.
    pub(crate) fn from_history(row: &HistoryRow) -> Result<Self> {
        Ok(Self {
            ts_update_ns: timestamp_us_to_ns("Pyth", row.publish_time)?,
            ts_feed_ns: row
                .feed_update_timestamp
                .as_ref()
                .map(|value| {
                    value
                        .mantissa("feed_update_timestamp")
                        .and_then(|us| timestamp_us_to_ns("Pyth", us))
                })
                .transpose()?,
            ts_local_recv_ns: None,
            price_feed_id: row.price_feed_id,
            exponent: row.exponent.with_context(|| {
                format!(
                    "Pyth feed {} history row has no exponent",
                    row.price_feed_id
                )
            })?,
            price: row
                .price
                .as_ref()
                .map(|value| value.mantissa("price"))
                .transpose()?,
            best_bid_price: row
                .best_bid_price
                .as_ref()
                .map(|value| value.mantissa("best_bid_price"))
                .transpose()?,
            best_ask_price: row
                .best_ask_price
                .as_ref()
                .map(|value| value.mantissa("best_ask_price"))
                .transpose()?,
            confidence: row
                .confidence
                .as_ref()
                .map(|value| value.mantissa("confidence"))
                .transpose()?,
            publisher_count: row.publisher_count,
            market_session: row.market_session.clone(),
            update_market_session: row.update_market_session.clone(),
        })
    }

    /// The tick of an archived row.
    pub(crate) fn from_archived(row: ArchivedTick) -> Self {
        Self {
            ts_update_ns: row.ts_update_ns,
            ts_feed_ns: row.ts_feed_ns,
            ts_local_recv_ns: row.ts_local_recv_ns,
            price_feed_id: row.price_feed_id as u32,
            exponent: row.exponent,
            price: row.price,
            best_bid_price: row.best_bid_price,
            best_ask_price: row.best_ask_price,
            confidence: row.confidence,
            publisher_count: row.publisher_count,
            market_session: row.market_session,
            update_market_session: row.update_market_session,
        }
    }
}

fn mantissa(value: Option<&str>, field: &str) -> Result<Option<i64>> {
    value
        .map(|text| {
            text.parse::<i64>()
                .with_context(|| format!("Pyth {field} {text:?} is not an integer mantissa"))
        })
        .transpose()
}

/// One feed of a `streamUpdated` message's `parsed.priceFeeds`. A property
/// is present only if it was requested and Pyth has a value for it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StreamFeed {
    pub(crate) price_feed_id: u32,
    #[serde(default)]
    pub(crate) price: Option<IntOrString>,
    #[serde(default)]
    pub(crate) best_bid_price: Option<IntOrString>,
    #[serde(default)]
    pub(crate) best_ask_price: Option<IntOrString>,
    #[serde(default)]
    pub(crate) exponent: Option<i32>,
    #[serde(default)]
    pub(crate) confidence: Option<IntOrString>,
    #[serde(default)]
    pub(crate) publisher_count: Option<i32>,
    #[serde(default)]
    pub(crate) market_session: Option<String>,
    #[serde(default)]
    pub(crate) feed_update_timestamp: Option<IntOrString>,
    #[serde(default)]
    pub(crate) update_market_session: Option<String>,
}

/// A number Pyth sends as a decimal string or a bare integer.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum IntOrString {
    Int(i64),
    String(String),
}

impl IntOrString {
    fn mantissa(&self, field: &str) -> Result<i64> {
        match self {
            Self::Int(value) => Ok(*value),
            Self::String(text) => mantissa(Some(text), field).map(|v| v.expect("some")),
        }
    }
}

/// One row of REST `price/range`. Fields Pyth reports as `null` (older
/// history has no `feed_update_timestamp`) are absent, not zero.
#[derive(Debug, Deserialize)]
pub(crate) struct HistoryRow {
    pub(crate) price_feed_id: u32,
    pub(crate) publish_time: i64,
    #[serde(default)]
    pub(crate) price: Option<IntOrString>,
    #[serde(default)]
    pub(crate) best_bid_price: Option<IntOrString>,
    #[serde(default)]
    pub(crate) best_ask_price: Option<IntOrString>,
    #[serde(default)]
    pub(crate) exponent: Option<i32>,
    #[serde(default)]
    pub(crate) confidence: Option<IntOrString>,
    #[serde(default)]
    pub(crate) publisher_count: Option<i32>,
    #[serde(default)]
    pub(crate) market_session: Option<String>,
    #[serde(default)]
    pub(crate) feed_update_timestamp: Option<IntOrString>,
    #[serde(default)]
    pub(crate) update_market_session: Option<String>,
}

/// An archived row, as far as replay reads it.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchivedTick {
    pub(crate) sequence_number: i64,
    pub(crate) ts_update_ns: i64,
    pub(crate) ts_feed_ns: Option<i64>,
    pub(crate) ts_local_recv_ns: Option<i64>,
    pub(crate) price_feed_id: i32,
    pub(crate) exponent: i32,
    pub(crate) price: Option<i64>,
    pub(crate) best_bid_price: Option<i64>,
    pub(crate) best_ask_price: Option<i64>,
    pub(crate) confidence: Option<i64>,
    pub(crate) publisher_count: Option<i32>,
    pub(crate) market_session: Option<String>,
    pub(crate) update_market_session: Option<String>,
}

/// `mantissa` x 10^`exponent`.
pub(crate) fn scaled(mantissa: i64, exponent: i32) -> f64 {
    // Dividing by an exact power of ten rounds once; multiplying by an
    // inexact negative power would round twice.
    if exponent < 0 {
        let Some(neg) = exponent.checked_neg() else {
            return 0.0;
        };
        mantissa as f64 / 10f64.powi(neg)
    } else {
        mantissa as f64 * 10f64.powi(exponent)
    }
}

/// The book a Pyth feed's ticks build: each fresh quote replaces it whole.
/// Replay carries one per feed across windows (`ReplayContinuation`), and the
/// recorder one per market, so both apply the same ticks the same way.
#[derive(Debug, Default)]
pub(crate) struct PythQuoteNormalizer {
    /// The newest `feedUpdateTimestamp` applied.
    last_feed_ns: Option<i64>,
    /// The bid, ask, price, and exponent of the tick before.
    last_quote: Option<(Option<i64>, Option<i64>, Option<i64>, i32)>,
    /// Whether the last book published has a bid and an ask.
    holds_quote: bool,
}

impl PythQuoteNormalizer {
    /// Whether `tick` is a new quote rather than one carried forward.
    fn take_fresh(&mut self, tick: &PythTick) -> bool {
        let quote = (
            tick.best_bid_price,
            tick.best_ask_price,
            tick.price,
            tick.exponent,
        );
        let fresh = match tick.ts_feed_ns {
            Some(feed_ns) => self.last_feed_ns.is_none_or(|last| feed_ns > last),
            None => self.last_quote != Some(quote),
        };
        if let Some(feed_ns) = tick.ts_feed_ns {
            self.last_feed_ns = Some(self.last_feed_ns.map_or(feed_ns, |last| last.max(feed_ns)));
        }
        self.last_quote = Some(quote);
        fresh
    }

    /// The updates `tick` makes on `instrument`: one book snapshot for a
    /// fresh quote, with no levels when the quote is unusable (a side absent
    /// or not positive, the bid at or above the ask) or not current (see
    /// [`is_current`]), so the feed goes unseeded rather than keep a stale
    /// book. A carried-forward tick makes nothing, unless it is the first
    /// that is not current while the book holds a quote: that one clears the
    /// book. If the book is already empty, an unusable or non-current tick
    /// emits nothing rather than a redundant empty snapshot.
    pub(crate) fn apply(
        &mut self,
        tick: &PythTick,
        instrument: &InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let fresh = self.take_fresh(tick);
        let current = is_current(tick);
        if !fresh && (current || !self.holds_quote) {
            return Ok(Vec::new());
        }
        let Ok(timestamp) = Timestamp::try_from(tick.ts_update_ns) else {
            bail!("Pyth tick at negative time {}", tick.ts_update_ns);
        };
        let quote = if current { usable_quote(tick) } else { None };
        if quote.is_none() && !self.holds_quote {
            self.last_quote = None;
            return Ok(Vec::new());
        }
        self.holds_quote = quote.is_some();
        if !self.holds_quote {
            self.last_quote = None;
        }
        let (bids, asks) = match quote {
            Some((bid, ask)) => (
                vec![FeedBookLevel::aggregate(bid, NOMINAL_QUANTITY)],
                vec![FeedBookLevel::aggregate(ask, NOMINAL_QUANTITY)],
            ),
            None => (Vec::new(), Vec::new()),
        };
        let mut updates = vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            timestamp,
            instrument.clone(),
            bids,
            asks,
        ))];
        crate::replay::mark_venue_time(
            &mut updates,
            tick.ts_feed_ns
                .and_then(|feed_ns| crate::replay::venue_time(feed_ns, tick.ts_update_ns)),
        );
        Ok(updates)
    }
}

/// Whether `tick`'s quote is one to act on: its market is not `closed`, and
/// its price was generated no more than [`STALE_QUOTE_AGE_NS`] before the
/// tick (history too old to report when a price was generated passes).
pub(crate) fn is_current(tick: &PythTick) -> bool {
    tick.market_session.as_deref() != Some(CLOSED_SESSION)
        && tick
            .ts_feed_ns
            .is_none_or(|feed_ns| tick.ts_update_ns.saturating_sub(feed_ns) <= STALE_QUOTE_AGE_NS)
}

/// The bid and ask of `tick`, scaled, when both are present, positive, finite,
/// and uncrossed after scaling.
pub(crate) fn usable_quote(tick: &PythTick) -> Option<(f64, f64)> {
    let (bid, ask) = (tick.best_bid_price?, tick.best_ask_price?);
    if !(bid > 0 && ask > 0 && bid < ask) {
        return None;
    }
    let (bid, ask) = (scaled(bid, tick.exponent), scaled(ask, tick.exponent));
    (bid.is_finite() && ask.is_finite() && bid > 0.0 && ask > 0.0 && bid < ask)
        .then_some((bid, ask))
}
