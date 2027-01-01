use crate::instrument_list::ListedMarket;
use monte_core::Side;
use monte_engine::MarketDataUpdate;
#[cfg(test)]
use serde_json::{Value as JsonValue, json};
use std::{
    env,
    io::Write,
    path::Path,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const DEFAULT_NATS_BACKLOG_BYTES: usize = 8 << 20;
const DEFAULT_CHANNEL: &str = "default";

/// Publishes live envelopes to NATS from the caller's own thread.
///
/// Each envelope is written straight to the socket without blocking, so the
/// live stream never waits on a hand-off to another thread. What the socket
/// will not take at once waits in a backlog bounded in bytes; an envelope
/// that would overflow it, or that comes while NATS is disconnected, is
/// dropped. A connection thread connects and reconnects, answers the
/// server's pings, and retries the backlog while the publisher is idle.
///
/// With [`DIRECT_SOCKET_ENV`] set, strategies on the same host can also read
/// envelopes from shared memory. They go there first, then to NATS, which
/// still carries every envelope for everyone else.
#[derive(Clone)]
pub struct BestEffortNatsPublisher {
    inner: Option<Arc<nats::NatsPublisher>>,
    direct: Option<Arc<direct::DirectPublisher>>,
}

/// The path of the Unix socket where direct readers subscribe. Unset or empty
/// serves none.
pub const DIRECT_SOCKET_ENV: &str = "MARKET_DATA_DIRECT_SOCKET";

impl BestEffortNatsPublisher {
    pub fn from_env(name: &str) -> Self {
        Self {
            inner: Self::nats_from_env(name),
            direct: Self::direct_from_env(),
        }
    }

    fn nats_from_env(name: &str) -> Option<Arc<nats::NatsPublisher>> {
        let url = env_var_any(&["MARKET_DATA_NATS_URL", "NATS_URL", "NATS_ADDR"])?;
        let addr = match nats_addr_from_url(&url) {
            Ok(addr) => addr,
            Err(error) => {
                eprintln!(
                    "live market-data NATS disabled: invalid address {}: {error}",
                    crate::nats_auth::redact_nats_url(&url)
                );
                return None;
            }
        };
        let backlog_limit = env::var("MARKET_DATA_NATS_BACKLOG_BYTES")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_NATS_BACKLOG_BYTES);
        nats::NatsPublisher::connect(addr, name, backlog_limit)
    }

    /// A socket that cannot be served is logged, not fatal: recording and
    /// NATS go on without it.
    fn direct_from_env() -> Option<Arc<direct::DirectPublisher>> {
        let path = env_var_any(&[DIRECT_SOCKET_ENV])?;
        let ring_mib = env_var_any(&[direct::RING_MIB_ENV]);
        let overrides = env_var_any(&[direct::RING_MIB_OVERRIDES_ENV]);
        let waker = env_var_any(&[crate::live_waker::SOCKET_ENV]);
        let publisher = direct::RingSizes::from_settings(ring_mib.as_deref(), overrides.as_deref())
            .and_then(|sizes| {
                direct::DirectPublisher::shared(
                    Path::new(&path),
                    sizes,
                    waker.as_deref().map(Path::new),
                )
            });
        match publisher {
            Ok(publisher) => {
                eprintln!("serving direct market data at {path}");
                Some(publisher)
            }
            Err(error) => {
                eprintln!("direct market data disabled: {error:#}");
                None
            }
        }
    }

    #[cfg(test)]
    fn connect(addr: String, name: &str, backlog_limit: usize) -> Self {
        Self {
            inner: nats::NatsPublisher::connect(addr, name, backlog_limit),
            direct: None,
        }
    }

    /// Serve direct readers at `path` and nothing else, for a test or a tool
    /// that needs a recorder's side of the direct socket without NATS.
    pub fn direct_only(path: &Path) -> anyhow::Result<Self> {
        let sizes = direct::RingSizes::from_settings(None, None)?;
        Ok(Self {
            inner: None,
            direct: Some(direct::DirectPublisher::shared(path, sizes, None)?),
        })
    }

    pub fn disabled() -> Self {
        Self {
            inner: None,
            direct: None,
        }
    }

    /// Publish one envelope, serializing its whole header. A recorder
    /// publishing a market's envelopes in a stream should build the market's
    /// [`LiveEnvelopeHeader`] once and use [`Self::publish`].
    pub fn publish_envelope(&self, meta: LiveEnvelopeMeta, updates: Vec<LiveMarketDataUpdate>) {
        if self.inner.is_some() || self.direct.is_some() {
            self.publish(
                &LiveEnvelopeHeader::new(&meta),
                LiveEnvelopeFields::from(&meta),
                &updates,
            );
        }
    }

    /// Publish one of a market's envelopes: its header, serialized when the
    /// market's publishing began, then what changes from one to the next.
    pub fn publish(
        &self,
        header: &LiveEnvelopeHeader,
        fields: LiveEnvelopeFields,
        updates: &[LiveMarketDataUpdate],
    ) {
        self.publish_with_books(header, fields, updates, &[]);
    }

    fn publish_with_books(
        &self,
        header: &LiveEnvelopeHeader,
        fields: LiveEnvelopeFields,
        updates: &[LiveMarketDataUpdate],
        books: &[batch::BookRow],
    ) {
        // NATS takes every envelope; without it, only a wanted one is worth
        // serializing.
        if self.inner.is_none()
            && !self
                .direct
                .as_ref()
                .is_some_and(|direct| direct.wants(&header.subject))
        {
            return;
        }
        let body = match EnvelopeBody::encode_with_books(header, &fields, updates, books) {
            Ok(body) => body,
            Err(error) => {
                eprintln!("failed to serialize live market-data envelope: {error}");
                return;
            }
        };
        if let Some(direct) = &self.direct {
            direct.publish(&header.subject, &body);
        }
        if let Some(inner) = &self.inner {
            inner.publish(&header.subject, &header.market, &body);
        }
    }
}

/// The parts of a market's envelopes that never change, with the subject
/// they go to, serialized once: the exchange, instrument, market type,
/// channel, and publisher session of a [`LiveEnvelopeMeta`].
#[derive(Clone, Debug)]
pub struct LiveEnvelopeHeader {
    subject: String,
    wire: wire::Header,
    /// The market as the publisher's instrument list names it.
    market: Arc<ListedMarket>,
}

impl LiveEnvelopeHeader {
    /// The header of a market's envelopes on the default channel.
    pub fn for_market(
        exchange: &str,
        instrument: &str,
        market_type: Option<&str>,
        publisher_session_id: &str,
    ) -> Self {
        let mut meta = LiveEnvelopeMeta::new(exchange, instrument, 0, publisher_session_id, 0, 0);
        meta.market_type = market_type.map(str::to_string);
        Self::new(&meta)
    }

    /// The header of `meta`'s envelopes; its sequence, timestamps, and source
    /// sequence are ignored.
    pub fn new(meta: &LiveEnvelopeMeta) -> Self {
        let subject = market_data_subject(&meta.exchange, &meta.instrument, &meta.channel);
        Self {
            market: Arc::new(ListedMarket {
                subject: subject.clone(),
                exchange: meta.exchange.clone(),
                instrument: meta.instrument.clone(),
            }),
            subject,
            wire: wire::Header::new(meta),
        }
    }
}

/// What changes from one of a market's envelopes to the next.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LiveEnvelopeFields(wire::Fields);

impl LiveEnvelopeFields {
    /// As [`LiveEnvelopeMeta::new`] takes them.
    pub fn new(publisher_sequence: i64, event_ts_ns: i64, received_ts_ns: i64) -> Self {
        let event_ts_ns = ns_i64_to_u64(event_ts_ns);
        Self(wire::Fields {
            publisher_sequence: publisher_sequence.max(0) as u64,
            event_ts_ns,
            received_ts_ns: ns_i64_to_u64(received_ts_ns),
            normalized_ts_ns: event_ts_ns,
            source_sequence: None,
        })
    }

    pub fn with_source_sequence(mut self, source_sequence: Option<i64>) -> Self {
        self.0.source_sequence = source_sequence;
        self
    }
}

impl From<&LiveEnvelopeMeta> for LiveEnvelopeFields {
    fn from(meta: &LiveEnvelopeMeta) -> Self {
        Self(wire::Fields::from(meta))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LiveEnvelopeMeta {
    pub exchange: String,
    pub instrument: String,
    pub market_type: Option<String>,
    pub channel: String,
    pub publisher_sequence: u64,
    pub publisher_session_id: String,
    pub event_ts_ns: u64,
    pub received_ts_ns: u64,
    pub normalized_ts_ns: u64,
    pub source_sequence: Option<i64>,
}

impl LiveEnvelopeMeta {
    pub fn new(
        exchange: impl Into<String>,
        instrument: impl Into<String>,
        publisher_sequence: i64,
        publisher_session_id: impl Into<String>,
        event_ts_ns: i64,
        received_ts_ns: i64,
    ) -> Self {
        let event_ts_ns = ns_i64_to_u64(event_ts_ns);
        let received_ts_ns = ns_i64_to_u64(received_ts_ns);
        Self {
            exchange: exchange.into(),
            instrument: instrument.into(),
            market_type: None,
            channel: DEFAULT_CHANNEL.to_string(),
            publisher_sequence: publisher_sequence.max(0) as u64,
            publisher_session_id: publisher_session_id.into(),
            event_ts_ns,
            received_ts_ns,
            normalized_ts_ns: event_ts_ns,
            source_sequence: None,
        }
    }

    pub fn with_market_type(mut self, market_type: impl Into<String>) -> Self {
        self.market_type = Some(market_type.into());
        self
    }

    pub fn with_source_sequence(mut self, source_sequence: Option<i64>) -> Self {
        self.source_sequence = source_sequence;
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum LiveMarketDataUpdate {
    /// A normalized update, sent whole so the consumer gets back exactly what
    /// the recorder built: payload, source event type, and every field. Every
    /// recorder that builds `MarketDataUpdate`s publishes them this way.
    Update(Box<MarketDataUpdate>),
    BookSnapshot {
        bids: Vec<LiveBookLevel>,
        asks: Vec<LiveBookLevel>,
    },
    BookDelta {
        side: LiveSide,
        price: f64,
        qty_before: Option<f64>,
        qty_after: f64,
        level: Option<u64>,
    },
    Trade {
        side: LiveSide,
        price: f64,
        quantity: f64,
        trade_id: Option<String>,
    },
    /// A trade in exchange order, with its own execution time.
    TimedTrade {
        side: LiveSide,
        price: f64,
        quantity: f64,
        trade_id: String,
        trade_ts_ns: i64,
    },
    Scalar {
        key: String,
        value: Option<f64>,
    },
    Status {
        message: String,
    },
    /// Separates book delta rows or trade messages in one envelope.
    /// Ends the current batch without emitting an engine update.
    RowBoundary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveSide {
    Buy,
    Sell,
}

impl From<Side> for LiveSide {
    fn from(side: Side) -> Self {
        match side {
            Side::Buy => Self::Buy,
            Side::Sell => Self::Sell,
        }
    }
}
pub fn live_updates_from_market_data_updates(
    updates: Vec<MarketDataUpdate>,
) -> Vec<LiveMarketDataUpdate> {
    updates
        .into_iter()
        .map(|update| LiveMarketDataUpdate::Update(Box::new(update)))
        .collect()
}

/// Whether `header` holds only fields the live consumer rebuilds from the
/// envelope (`timestamp_ns`, `instrument`, default `source_exchange`, and
/// `expected_event_type`), so flattening the update is lossless.
fn header_is_plain(
    header: &monte_engine::MarketUpdateHeader,
    expected_event_type: monte_engine::SourceEventType,
) -> bool {
    header.source_event_type == expected_event_type
        && header.source_exchange
            == monte_engine::SourceExchange::from_instrument(&header.instrument)
        && header.source_received_timestamp_ns.is_none()
        && header.venue_timestamp_ns.is_none()
        && header.writer_sequence.is_none()
        && header.source_sequence.is_none()
        && header.source_message_id.is_none()
}

fn flat_book_delta(book: monte_feed::BookUpdate) -> LiveMarketDataUpdate {
    LiveMarketDataUpdate::BookDelta {
        side: LiveSide::from(book.side),
        price: book.price,
        qty_before: (book.qty_before.is_finite() && book.qty_before != 0.0)
            .then_some(book.qty_before),
        qty_after: book.qty_after,
        level: book.level.map(|level| level as u64),
    }
}

/// Convert normalized updates into the flat wire variants where lossless, so
/// publishers and archivers use the hand-written serializer and consumers stay
/// on the fast canonical parser instead of falling back to `serde_json`.
pub fn flat_live_updates_from_market_data_updates(
    updates: Vec<MarketDataUpdate>,
) -> Vec<LiveMarketDataUpdate> {
    flat_live_updates_for_timestamp(updates, None)
}

/// Like [`flat_live_updates_from_market_data_updates`], but when
/// `envelope_timestamp_ns` is `Some(ts)`, only flattens updates whose
/// `header.timestamp_ns == ts`. Updates carrying a distinct timestamp are kept
/// as lossless [`LiveMarketDataUpdate::Update`] so replay reproduces their
/// original timestamp and never mixes timestamps inside a single row.
pub fn flat_live_updates_for_timestamp(
    updates: Vec<MarketDataUpdate>,
    envelope_timestamp_ns: Option<monte_core::Timestamp>,
) -> Vec<LiveMarketDataUpdate> {
    use monte_engine::{
        GenericSourceEventType, LevelUpdate, MarketDataUpdatePayload, PublicTradeUpdate,
        SnapshotUpdate, SourceEventType,
    };
    let mut out = Vec::with_capacity(updates.len());
    for update in updates {
        let timestamp_matches =
            envelope_timestamp_ns.is_none_or(|expected| update.header.timestamp_ns == expected);
        match update.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot))
                if timestamp_matches
                    && header_is_plain(
                        &update.header,
                        SourceEventType::Generic(GenericSourceEventType::BookSnapshot),
                    )
                    && snapshot.instrument == update.header.instrument
                    && snapshot.timestamp == update.header.timestamp_ns
                    && snapshot.curves.is_none()
                    && snapshot.bids.iter().all(|l| l.orders().is_empty())
                    && snapshot.asks.iter().all(|l| l.orders().is_empty()) =>
            {
                out.push(LiveMarketDataUpdate::BookSnapshot {
                    bids: snapshot
                        .bids
                        .into_iter()
                        .map(|level| {
                            LiveBookLevel::new(level.price, level.quantity())
                                .with_order_count(level.order_count)
                        })
                        .collect(),
                    asks: snapshot
                        .asks
                        .into_iter()
                        .map(|level| {
                            LiveBookLevel::new(level.price, level.quantity())
                                .with_order_count(level.order_count)
                        })
                        .collect(),
                });
            }
            MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(book))
                if timestamp_matches
                    && header_is_plain(
                        &update.header,
                        SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
                    )
                    && book.timestamp == update.header.timestamp_ns
                    && book.blockchain_attrs.is_none()
                    && book.curve.is_none() =>
            {
                if matches!(out.last(), Some(LiveMarketDataUpdate::BookDelta { .. })) {
                    out.push(LiveMarketDataUpdate::RowBoundary);
                }
                out.push(flat_book_delta(book));
            }
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(multi))
                if timestamp_matches
                    && header_is_plain(
                        &update.header,
                        SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
                    )
                    && multi.timestamp == update.header.timestamp_ns
                    && !multi.updates.is_empty()
                    && multi
                        .updates
                        .iter()
                        .all(|book| book.blockchain_attrs.is_none() && book.curve.is_none()) =>
            {
                if matches!(out.last(), Some(LiveMarketDataUpdate::BookDelta { .. })) {
                    out.push(LiveMarketDataUpdate::RowBoundary);
                }
                out.extend(multi.updates.into_iter().map(flat_book_delta));
            }
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(trade))
                if timestamp_matches
                    && header_is_plain(
                        &update.header,
                        SourceEventType::Generic(GenericSourceEventType::PublicTrade),
                    )
                    && trade.timestamp == update.header.timestamp_ns =>
            {
                out.push(LiveMarketDataUpdate::Trade {
                    side: LiveSide::from(trade.side),
                    price: trade.price,
                    quantity: trade.size,
                    trade_id: None,
                });
            }
            MarketDataUpdatePayload::Scalar(scalar)
                if timestamp_matches
                    && header_is_plain(
                        &update.header,
                        SourceEventType::Generic(GenericSourceEventType::Scalar),
                    )
                    && scalar.instrument == update.header.instrument
                    && scalar.timestamp == update.header.timestamp_ns =>
            {
                let value = scalar.finite_value();
                out.push(LiveMarketDataUpdate::Scalar {
                    key: scalar.key,
                    value,
                });
            }
            payload => out.push(LiveMarketDataUpdate::Update(Box::new(
                MarketDataUpdate::new(update.header, payload),
            ))),
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq)]
pub struct LiveBookLevel {
    pub price: f64,
    pub quantity: f64,
    /// The venue's count of orders at the level, where it reports one.
    pub order_count: Option<u32>,
}

impl LiveBookLevel {
    pub fn new(price: f64, quantity: f64) -> Self {
        Self {
            price,
            quantity,
            order_count: None,
        }
    }

    pub fn with_order_count(mut self, order_count: Option<u32>) -> Self {
        self.order_count = order_count;
        self
    }
}

pub fn new_publisher_session_id(prefix: &str) -> String {
    format!(
        "{}-{}-{}",
        subject_token(prefix),
        std::process::id(),
        now_unix_nanos()
    )
}

/// The full instrument ID for a live envelope's `exchange` and `instrument`.
/// Recorders send either the full ID (`OKX.BTCUSDT`) or just its symbol, and a
/// symbol can itself hold a dot (`XYZ.ANTUSDCP`, under `HYPERLIQUID`). So the
/// field is a full ID only when it already starts with its venue and a dot;
/// whether it contains a dot says nothing.
pub fn envelope_instrument_id(exchange: &str, instrument: &str) -> String {
    let exchange = exchange.to_ascii_uppercase();
    let instrument = instrument.to_ascii_uppercase();
    if instrument
        .strip_prefix(exchange.as_str())
        .is_some_and(|rest| rest.starts_with('.'))
    {
        instrument
    } else {
        format!("{exchange}.{instrument}")
    }
}

pub fn market_data_subject(exchange: &str, instrument: &str, channel: &str) -> String {
    format!(
        "md.{}.{}.{}",
        subject_token(exchange),
        subject_token(instrument),
        subject_token(channel)
    )
}

/// The address a NATS client connects to, from a NATS URL or a bare
/// `host:port`, parsed by [`crate::nats_auth::parse_nats_url`]. Credentials
/// in the URL stay on it as `user:pass@host:port` or `token@host:port`, for
/// the client's `CONNECT`, so the address is as secret as the URL: print
/// either only through [`crate::nats_auth::redact_nats_url`]. No error quotes
/// the input.
pub fn nats_addr_from_url(value: &str) -> Result<String, String> {
    crate::nats_auth::parse_nats_url(value).map(|url| url.address())
}

/// A serialized envelope still open for its last field, `published_ts_ns`.
///
/// `published_ts_ns` is when the envelope went to the socket, so the
/// received-to-published span a consumer reads covers everything the
/// recorder did with the message, serialization included. The envelope is
/// serialized without it and the closing brace is held back; writing the
/// frame appends `,"published_ts_ns":<now>}`. Consumers parse fields by name,
/// so where it falls in the object does not matter.
struct EnvelopeBody(Vec<u8>);

impl EnvelopeBody {
    fn encode(
        header: &LiveEnvelopeHeader,
        fields: &LiveEnvelopeFields,
        updates: &[LiveMarketDataUpdate],
    ) -> serde_json::Result<Self> {
        Self::encode_with_books(header, fields, updates, &[])
    }

    fn encode_with_books(
        header: &LiveEnvelopeHeader,
        fields: &LiveEnvelopeFields,
        updates: &[LiveMarketDataUpdate],
        books: &[batch::BookRow],
    ) -> serde_json::Result<Self> {
        let mut bytes = Vec::with_capacity(ENVELOPE_CAPACITY);
        wire::write_envelope(&header.wire, &fields.0, updates, books, &mut bytes)?;
        let closing = bytes.pop();
        debug_assert_eq!(closing, Some(b'}'));
        Ok(Self(bytes))
    }

    /// Append the whole `PUB` frame for this envelope to `out`, stamped
    /// `published_ts_ns`.
    fn write_frame(&self, subject: &str, published_ts_ns: u64, out: &mut Vec<u8>) {
        let length = self.payload_len(published_ts_ns);
        // Writing to a `Vec` cannot fail.
        let _ = write!(out, "PUB {subject} {length}\r\n");
        self.write_payload(published_ts_ns, out);
        out.extend_from_slice(b"\r\n");
    }

    /// How many bytes [`Self::write_payload`] appends, which a frame's
    /// header gives before them.
    fn payload_len(&self, published_ts_ns: u64) -> usize {
        let digits = published_ts_ns.checked_ilog10().unwrap_or(0) as usize + 1;
        self.0.len() + PUBLISHED_KEY.len() + digits + 1
    }

    /// Append the envelope's payload, stamped `published_ts_ns`, to `out`.
    fn write_payload(&self, published_ts_ns: u64, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0);
        out.extend_from_slice(PUBLISHED_KEY);
        // Writing to a `Vec` cannot fail.
        let _ = write!(out, "{published_ts_ns}}}");
    }

    /// The envelope's payload, stamped `published_ts_ns`.
    fn stamped(&self, published_ts_ns: u64) -> Vec<u8> {
        let mut payload = Vec::with_capacity(self.payload_len(published_ts_ns));
        self.write_payload(published_ts_ns, &mut payload);
        payload
    }
}

/// An envelope's payload exactly as a recorder publishes it.
pub fn encode_envelope_payload(
    meta: &LiveEnvelopeMeta,
    updates: &[LiveMarketDataUpdate],
    published_ts_ns: u64,
) -> serde_json::Result<Vec<u8>> {
    let body = EnvelopeBody::encode(
        &LiveEnvelopeHeader::new(meta),
        &LiveEnvelopeFields::from(meta),
        updates,
    )?;
    Ok(body.stamped(published_ts_ns))
}

/// Serialize canonical `schema_version: 1` wire updates into a compact JSON
/// array using the same wire encoder as live NATS publishing.
pub fn encode_live_updates(updates: &[LiveMarketDataUpdate]) -> serde_json::Result<String> {
    let mut bytes = Vec::with_capacity(ENVELOPE_CAPACITY);
    wire::write_updates(&mut bytes, updates)?;
    Ok(String::from_utf8(bytes).expect("canonical wire updates are valid UTF-8"))
}

/// Room for a typical envelope, so encoding one rarely grows its buffer.
const ENVELOPE_CAPACITY: usize = 1024;

const PUBLISHED_KEY: &[u8] = b",\"published_ts_ns\":";

/// An envelope's bytes exactly as `publish_envelope` sends them.
#[cfg(test)]
pub(crate) fn encode_envelope(
    meta: LiveEnvelopeMeta,
    updates: Vec<LiveMarketDataUpdate>,
) -> Vec<u8> {
    EnvelopeBody::encode(
        &LiveEnvelopeHeader::new(&meta),
        &LiveEnvelopeFields::from(&meta),
        &updates,
    )
    .unwrap()
    .stamped(now_unix_nanos())
}

/// An envelope's bytes as [`BestEffortNatsPublisher::publish`] serializes
/// them, before the frame stamps `published_ts_ns`.
#[cfg(test)]
pub(crate) fn encode_body(
    header: &LiveEnvelopeHeader,
    fields: LiveEnvelopeFields,
    updates: &[LiveMarketDataUpdate],
) -> Vec<u8> {
    EnvelopeBody::encode(header, &fields, updates).unwrap().0
}

#[cfg(test)]
fn market_data_envelope(meta: LiveEnvelopeMeta, updates: Vec<LiveMarketDataUpdate>) -> JsonValue {
    serde_json::from_slice(&encode_envelope(meta, updates)).unwrap()
}

fn subject_token(value: &str) -> String {
    let token = value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('_')
        .to_string();
    if token.is_empty() {
        "unknown".to_string()
    } else {
        token
    }
}

impl LiveSide {
    fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

fn ns_i64_to_u64(value: i64) -> u64 {
    value.max(0) as u64
}

fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

fn env_var_any(names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| env::var(name).ok())
        .filter(|value| !value.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_consume::parse_market_data_envelope;
    use monte_core::InstrumentId;
    use monte_engine::BookSnapshot;
    use monte_engine::{Kuru2TradeOrderUpdate, KuruTradeOrderUpdate, MarketDataUpdate};
    use monte_feed::{
        BlockchainAttrs, BookCurves, BookOrder, BookUpdate, CurveRange, FeedBookLevel, LevelCurve,
        MultiLevelBookUpdate, OrderBookUpdate, ScalarUpdate, TradeUpdate,
    };

    #[test]
    fn parses_nats_addresses() {
        assert_eq!(
            nats_addr_from_url("nats://127.0.0.1:4222").unwrap(),
            "127.0.0.1:4222"
        );
        assert_eq!(
            nats_addr_from_url("127.0.0.1:4222").unwrap(),
            "127.0.0.1:4222"
        );
        assert!(nats_addr_from_url("").is_err());
        assert!(nats_addr_from_url("tls://127.0.0.1:4222").is_err());
        // Credentials stay on the address for the client's CONNECT.
        assert_eq!(
            nats_addr_from_url("nats://bot:pw@127.0.0.1:4222").unwrap(),
            "bot:pw@127.0.0.1:4222"
        );
        assert_eq!(
            nats_addr_from_url("nats://t0ken@127.0.0.1:4222/").unwrap(),
            "t0ken@127.0.0.1:4222"
        );
        assert_eq!(
            nats_addr_from_url("nats://bot:p%2Fw@127.0.0.1:4222/path").unwrap(),
            "bot:p%2Fw@127.0.0.1:4222"
        );
        assert!(nats_addr_from_url("nats://bot:pw@").is_err());
        assert!(nats_addr_from_url("nats://bot:p/w@127.0.0.1:4222").is_err());
        assert!(nats_addr_from_url("ws://127.0.0.1:4222").is_err());
    }

    #[test]
    fn builds_sanitized_subjects() {
        assert_eq!(
            market_data_subject("OKX", "MON-USDT-SWAP", "default"),
            "md.okx.mon_usdt_swap.default"
        );
    }

    #[test]
    fn serializes_viewer_compatible_envelope() {
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("coinbase", "MONUSD", 7, "session-1", 11, 12)
                .with_market_type("spot")
                .with_source_sequence(Some(99)),
            vec![
                LiveMarketDataUpdate::BookDelta {
                    side: LiveSide::Buy,
                    price: 1.23,
                    qty_before: None,
                    qty_after: 4.56,
                    level: Some(0),
                },
                LiveMarketDataUpdate::Trade {
                    side: LiveSide::Sell,
                    price: 1.24,
                    quantity: 3.0,
                    trade_id: Some("abc".to_string()),
                },
            ],
        );
        assert_eq!(envelope["schema_version"], json!(1));
        assert_eq!(envelope["feed_id"], json!("COINBASE.MONUSD.default"));
        assert_eq!(envelope["updates"][0]["type"], json!("BookDelta"));
        assert_eq!(envelope["updates"][0]["qty_after"], json!(4.56));
        assert_eq!(envelope["updates"][1]["quantity"], json!(3.0));
    }

    /// `published_ts_ns` is stamped as the frame is written, after the rest
    /// of the envelope is serialized, and the `PUB` length counts it.
    #[test]
    fn the_frame_carries_the_publish_stamp_it_was_written_with() {
        let meta = LiveEnvelopeMeta::new("okx", "BTCUSDT", 3, "session-1", 11, 12);
        let body = EnvelopeBody::encode(
            &LiveEnvelopeHeader::new(&meta),
            &LiveEnvelopeFields::from(&meta),
            &[LiveMarketDataUpdate::Status {
                message: "hi".to_string(),
            }],
        )
        .unwrap();
        for stamp in [0, 7, 1_795_000_000_123_456_789] {
            let mut frame = Vec::new();
            body.write_frame("md.okx.btcusdt.default", stamp, &mut frame);
            let text = String::from_utf8(frame).unwrap();
            let (header, rest) = text.split_once("\r\n").unwrap();
            let length: usize = header.rsplit(' ').next().unwrap().parse().unwrap();
            assert_eq!(header, format!("PUB md.okx.btcusdt.default {length}"));
            assert_eq!(&rest[length..], "\r\n");
            let envelope: JsonValue = serde_json::from_str(&rest[..length]).unwrap();
            assert_eq!(envelope["published_ts_ns"], json!(stamp));
            assert_eq!(envelope["received_ts_ns"], json!(12));
            assert_eq!(envelope["updates"][0]["message"], json!("hi"));
            let parsed = parse_market_data_envelope(&rest.as_bytes()[..length])
                .unwrap()
                .unwrap();
            assert_eq!(parsed.meta.published_ts_ns, Some(stamp));
        }
    }

    /// A recorder with nothing to normalize still publishes, so the
    /// publisher sequence a consumer checks for lost messages has no holes in
    /// it. The envelope carries its meta and no packet.
    #[test]
    fn an_envelope_with_no_updates_carries_its_sequence_and_no_packet() {
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("hellotrade", "BTCUSDCP", 41, "session-1", 11, 12),
            Vec::new(),
        );

        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(parsed.meta.publisher_sequence, Some(41));
        assert!(parsed.packet.is_none());
    }

    /// A level venue's order count crosses the level snapshot format, and a
    /// level without one comes back without one.
    #[test]
    fn level_order_counts_survive_a_publish_and_consume_round_trip() {
        let envelope = market_data_envelope(
            LiveEnvelopeMeta::new("HYPERLIQUID", "BTCUSDCP", 1, "session-1", 11, 12),
            vec![LiveMarketDataUpdate::BookSnapshot {
                bids: vec![LiveBookLevel::new(100.0, 2.0).with_order_count(Some(3))],
                asks: vec![LiveBookLevel::new(101.0, 4.0)],
            }],
        );

        let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        let packet = parsed.packet.unwrap();
        let snapshot = packet.updates()[0].as_book_snapshot().unwrap();
        assert_eq!(snapshot.bids[0].order_count, Some(3));
        assert_eq!(snapshot.asks[0].order_count, None);
    }

    const T: u64 = 1_792_783_860_000_000_000;

    /// An order update with every optional field set, so a dropped one shows.
    fn order(side: Side, price: f64, key: &str, left: f64) -> OrderBookUpdate {
        let mut book_update = BookUpdate::new(T, side, price, 7.5, 7.5 - (4.0 - left));
        book_update.blockchain_attrs = Some(BlockchainAttrs {
            block_number: 115_981_310,
            transaction_index: Some(4),
            log_index: 17,
            transaction_hash: Some(format!("0x{:064x}", 0xabc)),
        });
        let mut update = OrderBookUpdate::new(book_update, key, left)
            .with_previous_order_location(side, price + 0.5);
        update.queue_sequence = Some(10_827);
        update
    }

    fn trade(side: Side, price: f64, size: f64) -> TradeUpdate {
        TradeUpdate::new(T, side, price, size)
    }

    /// Kuru and KURU2 trade updates for the round trip below.
    fn typed_cases() -> Vec<(&'static str, &'static str, MarketDataUpdate)> {
        use monte_engine::{KuruAddOrderUpdate, KuruCancelOrderUpdate, KuruSourceEventType};
        vec![
            (
                "kuru",
                "MONUSDC",
                MarketDataUpdate::kuru_add_order(
                    "KURU1.MONUSDC",
                    KuruSourceEventType::FlipOrderCreated,
                    KuruAddOrderUpdate {
                        order_book_update: order(Side::Buy, 0.0215, "123", 4.0),
                        order_id: 123,
                        owner: "0x1111111111111111111111111111111111111111".into(),
                        side: Side::Buy,
                        price_raw: 21_500,
                        price: 0.0215,
                        size_raw: "4000".into(),
                        size: 4.0,
                        flipped_id: 124,
                        flipped_price_raw: 21_600,
                        flipped_price: 0.0216,
                    },
                ),
            ),
            (
                "kuru",
                "MONUSDC",
                MarketDataUpdate::kuru_cancel_order(
                    "KURU1.MONUSDC",
                    KuruCancelOrderUpdate {
                        order_book_update: order(Side::Sell, 0.0216, "125", 0.0),
                        order_id: 125,
                        owner: "0x1111111111111111111111111111111111111111".into(),
                        side: Side::Sell,
                        price_raw: 21_600,
                        price: 0.0216,
                        size_raw: "4000".into(),
                        size: 4.0,
                    },
                ),
            ),
            (
                "kuru",
                "MONUSDC",
                MarketDataUpdate::kuru_trade_order(
                    "KURU1.MONUSDC",
                    KuruTradeOrderUpdate {
                        order_book_update: order(Side::Sell, 0.0216, "126", 1.5),
                        trade_update: trade(Side::Buy, 0.0216, 2.5),
                        order_id: 126,
                        maker: "0x1111111111111111111111111111111111111111".into(),
                        taker: "0x2222222222222222222222222222222222222222".into(),
                        maker_side: Side::Sell,
                        taker_side: Side::Buy,
                        price_raw: "21600".into(),
                        price: 0.0216,
                        filled_size_raw: "2500".into(),
                        filled_size: 2.5,
                        remaining_size_raw: "1500".into(),
                        remaining_size: 1.5,
                        notional: 0.054,
                    },
                ),
            ),
            (
                "kuru2",
                "MONUSDC",
                MarketDataUpdate::kuru2_trade_order(
                    "KURU2.MONUSDC",
                    Kuru2TradeOrderUpdate {
                        order_book_update: order(Side::Buy, 0.0215, "77", 1.5),
                        trade_update: trade(Side::Sell, 0.0215, 2.5),
                        trade_id: 9_001,
                        order_id: 77,
                        maker_account_id: 3,
                        taker_account_id: 4,
                        maker_side: Side::Buy,
                        taker_side: Side::Sell,
                        price_raw: 21_500,
                        price: 0.0215,
                        filled_size_raw: 2_500,
                        filled_size: 2.5,
                        remaining_size_raw: 1_500,
                        remaining_size: 1.5,
                        notional: 0.05375,
                        maker_fee_pps: 12,
                        maker_fee_quote: 0.0001,
                    },
                ),
            ),
        ]
    }

    /// Every update a recorder publishes must come out of a publish and
    /// consume round trip exactly as it went in, header and all, so a live
    /// strategy sees what replay does. Raw on-chain amounts past `u64` are the
    /// part a JSON number would round.
    #[test]
    fn every_update_round_trips_through_the_live_envelope() {
        use monte_engine::{
            AftermathPerpsMakerOrderRemovedUpdate, AftermathPerpsSourceEventType,
            AftermathPerpsTradeOrderUpdate, AftermathPerpsUnheldOrderFillUpdate,
            CrystalSourceEventType, CrystalTradeOrderUpdate, Kuru2SourceEventType,
        };
        let mut cases = typed_cases();
        cases.push((
            "gum",
            "BTCUSDCP",
            MarketDataUpdate::public_trade_update(
                "GUM.BTCUSDCP",
                monte_feed::PublicTradeUpdate::Gum(monte_feed::GumTradeUpdate {
                    trade_update: trade(Side::Buy, 47001.0, 0.01),
                    trade_id: "tx".into(),
                    buyer: "buyer".into(),
                    seller: "seller".into(),
                }),
            ),
        ));
        cases.push((
            "bulk",
            "BTCUSDCP",
            MarketDataUpdate::public_trade_update(
                "BULK.BTCUSDCP",
                monte_feed::PublicTradeUpdate::Bulk(monte_feed::BulkTradeUpdate {
                    trade_update: trade(Side::Buy, 85000.0, 0.05),
                    maker: "makerKey".into(),
                    taker: "takerKey".into(),
                    maker_fee: 0.01,
                    taker_fee: -0.05,
                    reason_code: 0,
                }),
            ),
        ));
        cases.push((
            "lighter",
            "MONUSDCP",
            MarketDataUpdate::public_trade_update(
                "LIGHTER.MONUSDCP",
                monte_feed::PublicTradeUpdate::Lighter(monte_feed::LighterTradeUpdate {
                    trade_type: Some("liquidation".into()),
                    trade_id: Some(36_478_424_203),
                    trade_update: trade(Side::Buy, 0.0215, 4.0),
                    tx_hash: Some([0xab; 40]),
                    is_maker_ask: Some(true),
                    ask_account_id: Some(10),
                    bid_account_id: Some(11),
                    ask_order_id: Some(100),
                    bid_order_id: Some(101),
                }),
            ),
        ));
        // A Burn can resize consumed liquidity while fees hide the whole book.
        let mut hidden = MultiLevelBookUpdate::new(T, Vec::new());
        hidden.pendle_redraw = Some(monte_feed::PendleRedraw::Liquidity { scale: 0.5 });
        cases.push((
            "pendle",
            "143.PT_SUSDE_28JAN2027_9BF15C",
            MarketDataUpdate::multi_level_book_update(
                "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
                hidden,
            ),
        ));
        cases.extend([
            (
                "xnas",
                "DBMBO.SPY",
                MarketDataUpdate::order_added(
                    "XNAS.DBMBO.SPY",
                    order(Side::Buy, 500.0, "101", 50.0),
                ),
            ),
            (
                "xnas",
                "DBMBO.SPY",
                MarketDataUpdate::order_changed(
                    "XNAS.DBMBO.SPY",
                    order(Side::Buy, 500.01, "101", 25.0)
                        .with_previous_order_location(Side::Buy, 500.0),
                ),
            ),
            (
                "xnas",
                "DBMBO.SPY",
                MarketDataUpdate::order_canceled(
                    "XNAS.DBMBO.SPY",
                    order(Side::Buy, 500.01, "101", 0.0),
                ),
            ),
            (
                "kuru2",
                "MONUSDC",
                MarketDataUpdate::kuru2_order_update(
                    "KURU2.MONUSDC",
                    Kuru2SourceEventType::OrderPlaced,
                    order(Side::Buy, 0.0215, "78", 4.0),
                ),
            ),
            (
                "kuru2",
                "MONUSDC",
                MarketDataUpdate::kuru2_order_update(
                    "KURU2.MONUSDC",
                    Kuru2SourceEventType::OrderRemoved,
                    order(Side::Buy, 0.0215, "78", 0.0),
                ),
            ),
            (
                "kuru2",
                "MONUSDC",
                MarketDataUpdate::kuru2_order_update(
                    "KURU2.MONUSDC",
                    Kuru2SourceEventType::PassiveBandUpdated,
                    order(Side::Sell, 0.0216, "passive-ask-21500", 2.5),
                ),
            ),
            (
                "crystal",
                "MONUSDC",
                MarketDataUpdate::crystal_order_update(
                    "CRYSTAL.MONUSDC",
                    CrystalSourceEventType::OrderPlaced,
                    order(Side::Buy, 0.0215, "21500:7", 4.0),
                ),
            ),
            (
                "crystal",
                "MONUSDC",
                MarketDataUpdate::crystal_order_update(
                    "CRYSTAL.MONUSDC",
                    CrystalSourceEventType::OrderDecreased,
                    order(Side::Buy, 0.0215, "21500:7", 3.0),
                ),
            ),
            (
                "crystal",
                "MONUSDC",
                MarketDataUpdate::crystal_order_update(
                    "CRYSTAL.MONUSDC",
                    CrystalSourceEventType::OrderCanceled,
                    order(Side::Buy, 0.0215, "21500:7", 0.0),
                ),
            ),
            (
                "afperps",
                "BTCUSDCP",
                MarketDataUpdate::aftermath_perps_order_update(
                    "AFPERPS.BTCUSDCP",
                    AftermathPerpsSourceEventType::OrderPosted,
                    order(Side::Buy, 60_000.0, "18446744073709551617", 0.5),
                ),
            ),
            (
                "afperps",
                "BTCUSDCP",
                MarketDataUpdate::aftermath_perps_maker_order_filled(
                    "AFPERPS.BTCUSDCP",
                    AftermathPerpsTradeOrderUpdate {
                        order_book_update: order(Side::Sell, 60_001.0, "18446744073709551618", 0.2),
                        trade_update: trade(Side::Buy, 60_001.0, 0.3),
                        fill_index: 1,
                        order_id: (1u128 << 64) + 7,
                        maker_account_id: 11,
                        taker_account_id: 22,
                        maker_side: Side::Sell,
                        taker_side: Side::Buy,
                        price_raw: 60_001_000_000_000,
                        price: 60_001.0,
                        filled_size_raw: 300_000_000,
                        filled_size: 0.3,
                        remaining_size_raw: 200_000_000,
                        remaining_size: 0.2,
                        notional: 18_000.3,
                        maker_fee_quote: -0.9,
                    },
                ),
            ),
            (
                "afperps",
                "BTCUSDCP",
                MarketDataUpdate::aftermath_perps_maker_order_removed(
                    "AFPERPS.BTCUSDCP",
                    AftermathPerpsMakerOrderRemovedUpdate {
                        order_book_update: order(Side::Buy, 60_000.0, "18446744073709551619", 0.0),
                        fill_index: 2,
                        order_id: (1u128 << 127) + 9,
                        maker_account_id: 11,
                        maker_side: Side::Buy,
                        price_raw: 60_000_000_000_000,
                        price: 60_000.0,
                        removed_size_raw: 500_000_000,
                        removed_size: 0.5,
                        remaining_size_raw: 0,
                        remaining_size: 0.0,
                    },
                ),
            ),
            (
                "afperps",
                "BTCUSDCP",
                MarketDataUpdate::aftermath_perps_unheld_order_filled(
                    "AFPERPS.BTCUSDCP",
                    AftermathPerpsUnheldOrderFillUpdate {
                        trade_update: trade(Side::Buy, 60_001.0, 0.3),
                        blockchain_attrs: BlockchainAttrs::new(100, 1, 2),
                        fill_index: 3,
                        order_id: (1u128 << 64) + 11,
                        maker_account_id: 11,
                        taker_account_id: 22,
                        taker_side: Side::Buy,
                        price_raw: 60_001_000_000_000,
                        price: 60_001.0,
                        filled_size_raw: 300_000_000,
                        filled_size: 0.3,
                        notional: 18_000.3,
                        maker_fee_quote: -0.9,
                    },
                ),
            ),
            (
                "crystal",
                "MONUSDC",
                MarketDataUpdate::crystal_maker_order_filled(
                    "CRYSTAL.MONUSDC",
                    CrystalTradeOrderUpdate {
                        order_book_update: order(Side::Sell, 0.0216, "21600:8", 1.5),
                        trade_update: trade(Side::Buy, 0.0216, 2.5),
                        order_id: 8,
                        maker: "0x3333333333333333333333333333333333333333".into(),
                        maker_side: Side::Sell,
                        taker_side: Side::Buy,
                        price_raw: 21_600_000_000_000_000_000_000,
                        price: 0.0216,
                        filled_size_raw: 2_500_000_000_000_000_000_001,
                        filled_size: 2.5,
                        remaining_size_raw: 1_500_000_000_000_000_000_001,
                        remaining_size: 1.5,
                        notional: 0.054,
                        received_size_raw: Some(54_000_000_000_000_000_001),
                        fee_quote: Some(-0.00001),
                    },
                ),
            ),
            (
                "kuru2",
                "MONUSDC",
                MarketDataUpdate::kuru2_order_book_snapshot(BookSnapshot::new(
                    T,
                    InstrumentId::from("KURU2.MONUSDC"),
                    vec![FeedBookLevel::new(
                        0.0215,
                        vec![BookOrder::new("11", 2.0), BookOrder::new("12", 3.0)],
                    )],
                    vec![FeedBookLevel::new(0.0216, vec![BookOrder::new("13", 4.0)])],
                )),
            ),
            (
                "kuru2",
                "MONUSDC",
                MarketDataUpdate::kuru2_trade_order(
                    "KURU2.MONUSDC",
                    Kuru2TradeOrderUpdate {
                        order_book_update: order(Side::Sell, 0.020615, "1213374", 1.0),
                        trade_update: trade(Side::Buy, 0.020615, 1.0),
                        trade_id: 412,
                        order_id: 1_213_374,
                        maker_account_id: 31,
                        taker_account_id: 7,
                        maker_side: Side::Sell,
                        taker_side: Side::Buy,
                        price_raw: 2_061_500,
                        price: 0.020615,
                        // Past 2^53, so a JSON number would round it.
                        filled_size_raw: 9_007_199_254_740_993,
                        filled_size: 1.0,
                        remaining_size_raw: 10_000_000_000,
                        remaining_size: 1.0,
                        notional: 0.020615,
                        maker_fee_pps: 1_000,
                        maker_fee_quote: 0.000002,
                    },
                ),
            ),
            (
                "hellotrade",
                "BTCUSDCP",
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    T,
                    InstrumentId::from("HELLOTRADE.BTCUSDCP"),
                    vec![FeedBookLevel::aggregate(81250.0, 5.0).with_order_count(Some(3))],
                    vec![FeedBookLevel::aggregate(81251.0, 4.0)],
                )),
            ),
            (
                "hellotrade",
                "BTCUSDCP",
                MarketDataUpdate::trade_update(
                    "HELLOTRADE.BTCUSDCP",
                    trade(Side::Buy, 81251.0, 0.5),
                ),
            ),
            // A pool's levels carry the curve range each covers, in its book
            // snapshot and in each level change.
            (
                "univ4",
                "143.MONUSDC_500",
                MarketDataUpdate::recorder_book_snapshot(
                    BookSnapshot::new(
                        T,
                        InstrumentId::from("UNIV4.143.MONUSDC_500"),
                        vec![FeedBookLevel::aggregate(0.009245, 1592.3)],
                        vec![FeedBookLevel::aggregate(0.009263, 4364.5)],
                    )
                    .with_curves(BookCurves {
                        bids: vec![LevelCurve {
                            price: 0.009245,
                            curve: CurveRange::new(0.0092537, 0.0092500),
                        }],
                        asks: vec![LevelCurve {
                            price: 0.009263,
                            curve: CurveRange::new(0.0092537, 0.0092583),
                        }],
                    }),
                ),
            ),
            (
                "univ4",
                "143.MONUSDC_500",
                MarketDataUpdate::multi_level_book_update(
                    "UNIV4.143.MONUSDC_500",
                    MultiLevelBookUpdate::new(
                        T,
                        vec![
                            BookUpdate::new(T, Side::Buy, 0.009245, 1592.3, 2969.9)
                                .with_curve(Some(CurveRange::new(0.0092537, 0.0092500)))
                                .with_blockchain_attrs(BlockchainAttrs {
                                    block_number: 126_392_123,
                                    transaction_index: Some(4),
                                    log_index: 17,
                                    transaction_hash: Some(format!("0x{:064x}", 9)),
                                }),
                            BookUpdate::new(T, Side::Sell, 0.009263, 4364.5, 0.0),
                        ],
                    ),
                ),
            ),
            (
                "pendle",
                "143.PT_SUSDE_28JAN2027_9BF15C",
                MarketDataUpdate::recorder_book_snapshot(BookSnapshot::new(
                    T,
                    InstrumentId::from("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"),
                    vec![FeedBookLevel::aggregate(0.994139, 50_000.0)],
                    vec![FeedBookLevel::aggregate(0.994485, 50_000.0)],
                )),
            ),
            (
                "pendlelob",
                "143.PT_SUSDE_28JAN2027_9BF15C",
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    T,
                    InstrumentId::from("PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C"),
                    vec![FeedBookLevel::aggregate(0.994158, 1_713_086.0)],
                    vec![FeedBookLevel::aggregate(0.994577, 1_456_517.0)],
                )),
            ),
            (
                "pendle",
                "143.YT_SUSDE_28JAN2027_9BF15C",
                MarketDataUpdate::trade_update(
                    "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
                    TradeUpdate::new(T, Side::Sell, 0.005515, 20_000.0),
                ),
            ),
            (
                "pendle",
                "143.YT_SUSDE_28JAN2027_9BF15C",
                MarketDataUpdate::multi_level_book_update(
                    "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
                    MultiLevelBookUpdate::new(
                        T,
                        vec![
                            BookUpdate::new(T, Side::Buy, 0.005515, 0.0, 45_000.0)
                                .with_blockchain_attrs(BlockchainAttrs {
                                    block_number: 131_042_226,
                                    transaction_index: Some(2),
                                    log_index: 97,
                                    transaction_hash: Some(format!("0x{:064x}", 12)),
                                }),
                        ],
                    ),
                ),
            ),
            ("hyperliquid", "BTC", {
                let mut update = MarketDataUpdate::trade_update(
                    "HYPERLIQUID.BTCUSDCP",
                    TradeUpdate::new(T, Side::Buy, 97_000.0, 0.25),
                );
                update.header.venue_timestamp_ns = Some(T - 5);
                update
            }),
            (
                "ext_model",
                "MONUSDC",
                MarketDataUpdate::scalar_update(ScalarUpdate::new(
                    T,
                    "EXT_MODEL.MONUSDC",
                    "fair_value",
                    Some(0.025125),
                )),
            ),
            (
                "ext_model",
                "MONUSDC",
                MarketDataUpdate::scalar_update(ScalarUpdate::new(
                    T,
                    "EXT_MODEL.MONUSDC",
                    "fair_value",
                    None,
                )),
            ),
        ]);
        let mut failures = Vec::new();
        for (exchange, symbol, update) in cases {
            let envelope = market_data_envelope(
                LiveEnvelopeMeta::new(exchange, symbol, 1, "session-1", T as i64, T as i64),
                live_updates_from_market_data_updates(vec![update.clone()]),
            );
            let decoded = parse_market_data_envelope(envelope.to_string().as_bytes())
                .unwrap()
                .unwrap()
                .packet
                .map(|packet| packet.into_updates())
                .unwrap_or_default();
            if decoded != [update.clone()] {
                failures.push(format!("sent     {update:?}\n  received {decoded:?}"));
            }
            // An absent optional field is left out, not sent as null: nulls
            // were a fifth of an on-chain venue's bytes.
            let updates = envelope["updates"].to_string();
            if updates.contains("null") {
                failures.push(format!("sent a null field in {updates}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// An on-chain update goes live on the time its recorder received the
    /// block, the time replay restamps its archived row with, not the block
    /// time it was built with. Other venues' updates arrive as sent.
    #[test]
    fn an_onchain_update_goes_live_on_its_receive_time() {
        use monte_engine::CrystalTradeOrderUpdate;
        const RECEIVED: u64 = T + 1_400_000_000;
        let deliver = |exchange: &str, symbol: &str, update: MarketDataUpdate| {
            let envelope = market_data_envelope(
                LiveEnvelopeMeta::new(exchange, symbol, 1, "session-1", T as i64, RECEIVED as i64),
                live_updates_from_market_data_updates(vec![update]),
            );
            parse_market_data_envelope(envelope.to_string().as_bytes())
                .unwrap()
                .unwrap()
                .packet
                .unwrap()
                .into_updates()
        };
        let fill = MarketDataUpdate::crystal_maker_order_filled(
            "CRYSTAL.MONUSDC",
            CrystalTradeOrderUpdate {
                order_book_update: order(Side::Sell, 0.0216, "21600:8", 1.5),
                trade_update: trade(Side::Buy, 0.0216, 2.5),
                order_id: 8,
                maker: "0x3333333333333333333333333333333333333333".into(),
                maker_side: Side::Sell,
                taker_side: Side::Buy,
                price_raw: 21_600_000_000_000_000_000_000,
                price: 0.0216,
                filled_size_raw: 2_500_000_000_000_000_000_001,
                filled_size: 2.5,
                remaining_size_raw: 1_500_000_000_000_000_000_001,
                remaining_size: 1.5,
                notional: 0.054,
                received_size_raw: Some(54_000_000_000_000_000_001),
                fee_quote: Some(-0.00001),
            },
        );
        let mut expected = fill.clone();
        expected.set_timestamp(RECEIVED);

        let delivered = deliver("crystal", "MONUSDC", fill);

        assert_eq!(delivered, [expected]);
        assert_eq!(delivered[0].timestamp(), RECEIVED);
        assert_eq!(delivered[0].as_trade_update().unwrap().timestamp, RECEIVED);

        let cex = MarketDataUpdate::trade_update("HELLOTRADE.BTCUSDCP", trade(Side::Buy, 1.0, 0.5));
        assert_eq!(deliver("hellotrade", "BTCUSDCP", cex.clone()), [cex]);
    }

    #[test]
    fn flat_live_updates_only_flattens_lossless_headers() {
        let instrument = InstrumentId::from("HELLOTRADE.BTCUSDCP");
        let plain_book = MarketDataUpdate::book_snapshot(BookSnapshot::new(
            100,
            instrument.clone(),
            vec![FeedBookLevel::aggregate(100.0, 1.0)],
            vec![FeedBookLevel::aggregate(101.0, 2.0)],
        ));
        let plain_trade = MarketDataUpdate::trade_update(
            instrument.clone(),
            TradeUpdate::new(100, Side::Buy, 100.5, 0.5),
        );
        let plain_level = MarketDataUpdate::book_update(
            instrument.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 1.5),
        );
        let plain_multi = MarketDataUpdate::multi_level_book_update(
            instrument.clone(),
            MultiLevelBookUpdate::new(
                100,
                vec![
                    BookUpdate::new(100, Side::Buy, 99.5, 2.0, 3.0).with_level(1),
                    BookUpdate::new(100, Side::Sell, 101.5, 0.0, 4.0),
                ],
            ),
        );
        let plain_scalar_finite = MarketDataUpdate::scalar_update(ScalarUpdate::new(
            100,
            instrument.clone(),
            "alpha",
            Some(-0.25),
        ));
        let plain_scalar_none = MarketDataUpdate::scalar_update(ScalarUpdate::new(
            100,
            instrument.clone(),
            "beta",
            None,
        ));
        let flattened = flat_live_updates_from_market_data_updates(vec![
            plain_book,
            plain_trade,
            plain_level,
            plain_multi,
            plain_scalar_finite,
            plain_scalar_none,
        ]);
        assert!(
            matches!(
                flattened.as_slice(),
                [
                    LiveMarketDataUpdate::BookSnapshot { .. },
                    LiveMarketDataUpdate::Trade { .. },
                    LiveMarketDataUpdate::BookDelta {
                        side: LiveSide::Buy,
                        price,
                        qty_before: None,
                        qty_after,
                        level: None,
                    },
                    LiveMarketDataUpdate::RowBoundary,
                    LiveMarketDataUpdate::BookDelta {
                        side: LiveSide::Buy,
                        qty_before: Some(2.0),
                        level: Some(1),
                        ..
                    },
                    LiveMarketDataUpdate::BookDelta {
                        side: LiveSide::Sell,
                        qty_before: None,
                        level: None,
                        ..
                    },
                    LiveMarketDataUpdate::Scalar { key: k1, value: Some(v1) },
                    LiveMarketDataUpdate::Scalar { key: k2, value: None },
                ] if *price == 100.0 && *qty_after == 1.5 && k1 == "alpha" && *v1 == -0.25 && k2 == "beta"
            ),
            "unexpected flattened updates: {flattened:?}"
        );

        let mut venue_timed_book = MarketDataUpdate::book_snapshot(BookSnapshot::new(
            100,
            instrument.clone(),
            vec![FeedBookLevel::aggregate(100.0, 1.0)],
            Vec::<FeedBookLevel>::new(),
        ));
        venue_timed_book.header.venue_timestamp_ns = Some(99);
        let mut venue_timed_trade = MarketDataUpdate::trade_update(
            instrument.clone(),
            TradeUpdate::new(100, Side::Sell, 99.5, 1.0),
        );
        venue_timed_trade.header.venue_timestamp_ns = Some(99);
        let mut custom_event_trade = MarketDataUpdate::trade_update(
            instrument.clone(),
            TradeUpdate::new(100, Side::Buy, 100.0, 1.0),
        );
        custom_event_trade.header.source_event_type = monte_engine::SourceEventType::Generic(
            monte_engine::GenericSourceEventType::LevelUpdate,
        );
        let curved_level = MarketDataUpdate::book_update(
            instrument.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 1.0)
                .with_curve(Some(CurveRange::new(100.0, 99.0))),
        );
        let onchain_level = MarketDataUpdate::book_update(
            instrument.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 1.0).with_blockchain_attrs(
                BlockchainAttrs {
                    block_number: 1,
                    transaction_index: Some(0),
                    log_index: 0,
                    transaction_hash: None,
                },
            ),
        );
        let curved_snapshot = MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                100,
                instrument.clone(),
                vec![FeedBookLevel::aggregate(100.0, 1.0)],
                Vec::<FeedBookLevel>::new(),
            )
            .with_curves(BookCurves {
                bids: vec![LevelCurve {
                    price: 100.0,
                    curve: CurveRange::new(100.0, 99.0),
                }],
                asks: Vec::new(),
            }),
        );
        let mut venue_timed_scalar =
            MarketDataUpdate::scalar_update(ScalarUpdate::new(100, instrument, "s", Some(1.0)));
        venue_timed_scalar.header.venue_timestamp_ns = Some(99);

        let kept = flat_live_updates_from_market_data_updates(vec![
            venue_timed_book,
            venue_timed_trade,
            custom_event_trade,
            curved_level,
            onchain_level,
            curved_snapshot,
            venue_timed_scalar,
        ]);
        assert!(
            kept.iter()
                .all(|u| matches!(u, LiveMarketDataUpdate::Update(_)))
        );
    }
}

#[cfg(test)]
#[path = "live_priority_tests.rs"]
mod priority_tests;

mod batch;
mod direct;
pub(crate) use direct::{PROTOCOL_VERSION as DIRECT_PROTOCOL_VERSION, SocketFile};
mod nats;
mod wire;

pub(crate) use batch::{BookSource, LiveBatcher};

#[cfg(test)]
mod encode_bench;
