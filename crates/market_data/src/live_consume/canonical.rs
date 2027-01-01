//! An envelope read by hand when its updates are exactly what the exchange
//! recorders write.
//!
//! Serde reads each field of each update through a generic visitor: it
//! matches every key as a string, dispatches every value by type, and grows
//! every list as it goes. For the image of its whole book the Binance
//! recorder publishes every minute, a venue snapshot of tens of thousands of
//! levels, that was most of the live loop's time on the envelope, and every
//! envelope behind it waited. The exchange recorders always
//! write the same bytes for the same update, keys in the same order, so this
//! reads those bytes directly:
//!
//! - `{"price":P,"qty_after":Q,"side":S,"type":"BookDelta"}`
//! - `{"price":P,"quantity":Q,"side":S,"trade_id":T,"type":"Trade"}`, with
//!   or without `trade_id` and `trade_ts_ns`
//! - `{"asks":[L,...],"bids":[L,...],"type":"BookSnapshot"}`, each level
//!   `{"price":P,"quantity":Q}`, with or without a leading `"order_count":N`
//! - `{"key":K,"type":"Scalar"}` or `{"key":K,"type":"Scalar","value":V}`,
//!   where `K` is a printable ASCII string with no escapes and `V` is a signed
//!   finite JSON number (see [`Reader::signed_number`]) or `null`
//! - `{"message":M,"type":"Status"}`
//! - `{"type":"RowBoundary"}`
//! - `{"type":"MarketDataUpdate","update":U}`, a whole `MarketDataUpdate`. A
//!   plain public trade with a venue time, which a flat `Trade` cannot carry,
//!   is read by hand (see [`Reader::venue_time_trade`]). Serde reads any other
//!   `U`, alone, so the updates beside it are still read by hand.
//!
//! where `S` is `"buy"` or `"sell"`, `T` is a printable ASCII string with no
//! escapes or a number, `M` is a printable ASCII string with no escapes, `N`
//! fits a `u32`, and `P` and `Q` are non-negative
//! JSON numbers serde reads in one exact step (see [`Reader::number`]).
//! Anything else, down to a space between tokens, and the caller parses the
//! envelope with serde instead. PENDLELOB snapshots use round-trip parsing
//! for level prices and quantities to match archived floats exactly.
//! The top-level header is parsed in the same pass, falling back to
//! serde on any duplicate known key, escaped string, whitespace, or malformed
//! value.
use super::wire::{FlatLevel, FlatUpdate, WireEnvelope, WireUpdate};
use monte_core::Side;
use monte_feed::{MarketDataUpdate, TradeUpdate};
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

fn mark_seen(seen: &mut u16, bit: u16) -> Option<()> {
    if (*seen & bit) != 0 {
        return None;
    }
    *seen |= bit;
    Some(())
}

/// The envelope, if its header and updates are in the canonical shapes; `None`
/// sends it to serde.
pub(super) fn parse_envelope(payload: &[u8]) -> Option<WireEnvelope<Vec<WireUpdate>>> {
    let mut reader = Reader {
        bytes: payload,
        at: 0,
    };
    reader.envelope::<false>()
}

pub(super) fn preview(payload: &[u8]) -> Option<WireEnvelope<Vec<WireUpdate>>> {
    Reader {
        bytes: payload,
        at: 0,
    }
    .envelope::<true>()
}

/// A standalone canonical `updates` JSON array, or `None` to fall back to serde.
pub(super) fn parse_updates(payload: &[u8], exact_levels: bool) -> Option<Vec<WireUpdate>> {
    let mut reader = Reader {
        bytes: payload,
        at: 0,
    };
    let updates = reader.updates(exact_levels)?;
    (reader.at == payload.len()).then_some(updates)
}

#[cfg(test)]
pub(super) fn parse_number(input: &[u8]) -> Option<f64> {
    let mut reader = Reader {
        bytes: input,
        at: 0,
    };
    let value = reader.number()?;
    (reader.at == input.len()).then_some(value)
}

#[cfg(test)]
pub(super) fn parse_signed_number(input: &[u8]) -> Option<f64> {
    let mut reader = Reader {
        bytes: input,
        at: 0,
    };
    let value = reader.signed_number()?;
    (reader.at == input.len()).then_some(value)
}

/// Says so on stderr when serde parsed an envelope whose updates are all flat
/// recorder shapes, which [`parse_envelope`] should have taken. A recorder
/// that changes what it writes, even by one optional field, otherwise puts
/// its venue's every envelope back on serde's several times slower parse
/// with nothing to show for it. The envelope still parses as before: failing
/// it would drop a sequence number and hold the feed invalid. Reported once
/// per feed, then at most once per [`FALLBACK_REPORT_INTERVAL`] with how many
/// went unreported.
pub(super) fn report_unexpected_fallback(envelope: &WireEnvelope<Vec<WireUpdate>>, payload: &[u8]) {
    if !is_unexpected_fallback(envelope) {
        return;
    }
    let feed = match (&envelope.feed_id, &envelope.exchange, &envelope.instrument) {
        (Some(feed_id), _, _) => feed_id.clone(),
        (None, Some(exchange), Some(instrument)) => format!("{exchange}.{instrument}"),
        _ => "unknown feed".to_owned(),
    };
    let Some(unreported) = FALLBACK_REPORTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .due(&feed, Instant::now())
    else {
        return;
    };
    let at = rejected_at(payload);
    let context = &payload[at.saturating_sub(80)..(at + 80).min(payload.len())];
    eprintln!(
        "{feed}: live envelope left the hand-read fast path at byte {at} of {}, so serde \
         parsed it, several times slower ({unreported} more since the last report): ...{}...",
        payload.len(),
        String::from_utf8_lossy(context)
    );
}

pub(super) const FALLBACK_REPORT_INTERVAL: Duration = Duration::from_secs(60);

static FALLBACK_REPORTS: Mutex<FallbackReports> = Mutex::new(FallbackReports {
    last: BTreeMap::new(),
});

/// Whether serde's parse holds only shapes the hand reader takes.
pub(super) fn is_unexpected_fallback(envelope: &WireEnvelope<Vec<WireUpdate>>) -> bool {
    envelope.updates.as_deref().is_some_and(|updates| {
        !updates.is_empty()
            && updates
                .iter()
                .all(|update| matches!(update, WireUpdate::Flat(_)))
    })
}

/// Where the hand reader gave up on `payload`.
fn rejected_at(payload: &[u8]) -> usize {
    let mut reader = Reader {
        bytes: payload,
        at: 0,
    };
    let _ = reader.envelope::<false>();
    reader.at
}

/// When each feed last reported a fallback, and how many it has had since.
pub(super) struct FallbackReports {
    pub(super) last: BTreeMap<String, (Instant, u64)>,
}

impl FallbackReports {
    /// Counts a fallback on `feed` and, if one is due to be reported, how
    /// many went unreported before it.
    pub(super) fn due(&mut self, feed: &str, now: Instant) -> Option<u64> {
        match self.last.get_mut(feed) {
            Some((last, unreported)) if now.duration_since(*last) < FALLBACK_REPORT_INTERVAL => {
                *unreported += 1;
                None
            }
            Some((last, unreported)) => {
                *last = now;
                Some(std::mem::take(unreported))
            }
            None => {
                self.last.insert(feed.to_owned(), (now, 0));
                Some(0)
            }
        }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

/// Exactly representable powers of ten for the fast path.
const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

impl<'a> Reader<'a> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    /// Consumes `literal` if it comes next.
    fn eat(&mut self, literal: &[u8]) -> Option<()> {
        let end = self.at.checked_add(literal.len())?;
        (self.bytes.get(self.at..end)? == literal).then(|| self.at = end)
    }

    /// Parse the entire canonical top-level envelope object in one pass without
    /// copying header bytes or invoking `serde_json` on anything but a whole
    /// update ([`Self::whole_update`]). Any duplicate known key,
    /// escaped string, non-u64 timestamp, or whitespace returns `None` so the
    /// caller falls back to `serde_json`.
    fn envelope<const PREVIEW: bool>(&mut self) -> Option<WireEnvelope<Vec<WireUpdate>>> {
        self.eat(b"{")?;
        if self.eat(b"}").is_some() {
            return None;
        }
        let mut seen: u16 = 0;
        let mut packet_type = None;
        let mut exchange = None;
        let mut instrument = None;
        let mut channel = None;
        let mut market_type = None;
        let mut feed_id = None;
        let mut publisher_sequence = None;
        let mut publisher_session_id = None;
        let mut event_ts_ns = None;
        let mut received_ts_ns = None;
        let mut normalized_ts_ns = None;
        let mut published_ts_ns = None;
        let mut source = None;
        let mut updates = None;
        loop {
            let key = self.string()?;
            self.eat(b":")?;
            match key {
                b"updates" => {
                    mark_seen(&mut seen, 1 << 0)?;
                    // The recorder writes exchange before updates.
                    let exact_levels = exchange.as_deref() == Some("PENDLELOB");
                    updates = Some(if PREVIEW {
                        self.recorder_preview()?
                    } else {
                        self.updates(exact_levels)?
                    });
                }
                b"packet_type" => {
                    mark_seen(&mut seen, 1 << 1)?;
                    packet_type = self.opt_ascii_string()?;
                }
                b"exchange" => {
                    mark_seen(&mut seen, 1 << 2)?;
                    exchange = self.opt_ascii_string()?;
                }
                b"instrument" => {
                    mark_seen(&mut seen, 1 << 3)?;
                    instrument = self.opt_ascii_string()?;
                }
                b"channel" => {
                    mark_seen(&mut seen, 1 << 4)?;
                    channel = self.opt_ascii_string()?;
                }
                b"market_type" => {
                    mark_seen(&mut seen, 1 << 13)?;
                    market_type = self.opt_ascii_string()?;
                }
                b"feed_id" => {
                    mark_seen(&mut seen, 1 << 5)?;
                    feed_id = self.opt_ascii_string()?;
                }
                b"publisher_session_id" => {
                    mark_seen(&mut seen, 1 << 6)?;
                    publisher_session_id = self.opt_ascii_string()?;
                }
                b"publisher_sequence" => {
                    mark_seen(&mut seen, 1 << 7)?;
                    publisher_sequence = self.loose_u64()?;
                }
                b"event_ts_ns" => {
                    mark_seen(&mut seen, 1 << 8)?;
                    event_ts_ns = self.loose_u64()?;
                }
                b"received_ts_ns" => {
                    mark_seen(&mut seen, 1 << 9)?;
                    received_ts_ns = self.loose_u64()?;
                }
                b"normalized_ts_ns" => {
                    mark_seen(&mut seen, 1 << 10)?;
                    normalized_ts_ns = self.loose_u64()?;
                }
                b"published_ts_ns" => {
                    mark_seen(&mut seen, 1 << 11)?;
                    published_ts_ns = self.loose_u64()?;
                }
                b"source" => {
                    mark_seen(&mut seen, 1 << 12)?;
                    source = self.opt_source(exchange.as_deref())?;
                }
                _ => self.skip_value(0)?,
            }
            if self.eat(b",").is_none() {
                self.eat(b"}")?;
                break;
            }
        }
        (self.at == self.bytes.len()).then_some(())?;
        updates.as_ref()?;
        Some(WireEnvelope {
            packet_type,
            exchange,
            instrument,
            channel,
            market_type,
            feed_id,
            publisher_sequence,
            publisher_session_id,
            event_ts_ns,
            received_ts_ns,
            normalized_ts_ns,
            published_ts_ns,
            source,
            updates,
        })
    }

    fn opt_source(&mut self, exchange: Option<&str>) -> Option<Option<super::wire::WireSource>> {
        if self.eat(b"null").is_some() {
            return Some(None);
        }
        self.eat(b"{")?;
        if self.eat(b"}").is_some() {
            return Some(Some(super::wire::WireSource {
                book_rows: vec![],
                source_sequence: None,
            }));
        }
        let mut book_rows = Vec::new();
        let mut seen_seq = false;
        let mut source_sequence = None;
        loop {
            let key = self.string()?;
            self.eat(b":")?;
            match key {
                b"book_rows" if exchange.is_none_or(|s| s.eq_ignore_ascii_case("BITGET")) => {
                    let start = self.at;
                    self.skip_value(0)?;
                    let raw = &self.bytes[start..self.at];
                    book_rows = serde_json::from_slice(raw).ok()?;
                }
                b"source_sequence" => {
                    if seen_seq {
                        return None;
                    }
                    seen_seq = true;
                    if self.eat(b"null").is_some() {
                        source_sequence = None;
                    } else if self.peek() == Some(b'-') {
                        // Fall back to serde for negative integers (rare).
                        return None;
                    } else {
                        source_sequence = self.loose_u64()?;
                    }
                }
                _ => self.skip_value(0)?,
            }
            if self.eat(b",").is_none() {
                self.eat(b"}")?;
                break;
            }
        }
        Some(Some(super::wire::WireSource {
            source_sequence,
            book_rows,
        }))
    }

    fn opt_ascii_string(&mut self) -> Option<Option<String>> {
        if self.eat(b"null").is_some() {
            return Some(None);
        }
        let bytes = self.string()?;
        // `self.string()` guarantees printable ASCII (0x20..=0x7e), valid UTF-8.
        let s = std::str::from_utf8(bytes).ok()?;
        Some(Some(s.to_owned()))
    }

    fn loose_u64(&mut self) -> Option<Option<u64>> {
        if self.peek() == Some(b'"') {
            let bytes = self.string()?;
            let s = std::str::from_utf8(bytes).ok()?;
            return Some(Some(s.parse::<u64>().ok()?));
        }
        Some(Some(self.u64()?))
    }

    fn u64(&mut self) -> Option<u64> {
        let first = *self.bytes.get(self.at)?;
        if first == b'0' {
            self.at += 1;
            if self
                .peek()
                .is_some_and(|b| b.is_ascii_digit() || b == b'.' || b == b'e' || b == b'E')
            {
                return None;
            }
            return Some(0);
        }
        if !first.is_ascii_digit() {
            return None;
        }
        let mut value: u64 = 0;
        while let Some(b) = self.peek() {
            if !b.is_ascii_digit() {
                break;
            }
            value = value.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
            self.at += 1;
        }
        if self
            .peek()
            .is_some_and(|b| b == b'.' || b == b'e' || b == b'E')
        {
            return None;
        }
        Some(value)
    }

    /// A string's contents, which must be printable ASCII with no escapes:
    /// nothing serde could read differently or reject.
    fn string(&mut self) -> Option<&'a [u8]> {
        self.eat(b"\"")?;
        let start = self.at;
        let length = self.bytes[start..]
            .iter()
            .position(|&byte| !(b' '..=b'~').contains(&byte) || byte == b'"' || byte == b'\\')?;
        let end = start + length;
        (self.bytes[end] == b'"').then_some(())?;
        self.at = end + 1;
        Some(&self.bytes[start..end])
    }

    /// Steps over an unknown header string, accepting printable ASCII and
    /// standard single-character JSON escapes (`\"`, `\\`, `\/`, `\b`, `\f`,
    /// `\n`, `\r`, `\t`). Anything else (control characters, non-ASCII, `\u`
    /// escapes, or invalid escapes) returns `None` so serde validates or
    /// rejects it.
    fn skip_string(&mut self) -> Option<()> {
        self.eat(b"\"")?;
        loop {
            match *self.bytes.get(self.at)? {
                b'"' => {
                    self.at += 1;
                    return Some(());
                }
                b'\\' => {
                    let esc = *self.bytes.get(self.at + 1)?;
                    if !matches!(esc, b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') {
                        return None;
                    }
                    self.at += 2;
                }
                b' '..=b'~' => self.at += 1,
                _ => return None,
            }
        }
    }

    /// Steps over an unknown header value, validating that it is well-formed
    /// compact JSON (valid strings, literals, numbers, objects, and arrays
    /// with no whitespace). Anything else returns `None` so serde validates or
    /// rejects it.
    fn skip_value(&mut self, depth: usize) -> Option<()> {
        if depth > 64 {
            return None;
        }
        match self.peek()? {
            b'"' => self.skip_string(),
            b'{' | b'[' => {
                let close = if self.peek()? == b'{' { b'}' } else { b']' };
                self.at += 1;
                if self.eat(&[close]).is_some() {
                    return Some(());
                }
                loop {
                    if close == b'}' {
                        self.skip_string()?;
                        self.eat(b":")?;
                    }
                    self.skip_value(depth + 1)?;
                    if self.eat(b",").is_none() {
                        return self.eat(&[close]);
                    }
                }
            }
            b't' => self.eat(b"true"),
            b'f' => self.eat(b"false"),
            b'n' => self.eat(b"null"),
            b'-' | b'0'..=b'9' => self.skip_json_number(),
            _ => None,
        }
    }

    /// Steps over a syntactically valid RFC 8259 JSON number.
    fn skip_json_number(&mut self) -> Option<()> {
        let _ = self.eat(b"-");
        match self.peek()? {
            b'0' => {
                self.at += 1;
            }
            b'1'..=b'9' => {
                self.at += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.at += 1;
                }
            }
            _ => return None,
        }
        if self.eat(b".").is_some() {
            let start = self.at;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.at += 1;
            }
            if self.at == start {
                return None;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.at += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.at += 1;
            }
            let start = self.at;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.at += 1;
            }
            if self.at == start {
                return None;
            }
        }
        Some(())
    }

    // Only the single tagged image written by minute_image_live. Validate
    // every level, preserving non-emptiness for the recovery state machine.
    fn recorder_preview(&mut self) -> Option<Vec<WireUpdate>> {
        use monte_feed::{BookSnapshot, MarketUpdateHeader};
        self.eat(br#"[{"type":"MarketDataUpdate","update":{"header":"#)?;
        let start = self.at;
        self.skip_value(0)?;
        let header: MarketUpdateHeader =
            serde_json::from_slice(&self.bytes[start..self.at]).ok()?;
        self.eat(br#","payload":{"Snapshot":{"BookSnapshot":{"timestamp":"#)?;
        let timestamp = self.u64()?;
        self.eat(br#","instrument":"#)?;
        if self.string()? != header.instrument.as_str().as_bytes()
            || timestamp != header.timestamp_ns
        {
            return None;
        }
        self.eat(br#","bids":"#)?;
        let bid = self.preview_side()?;
        self.eat(br#","asks":"#)?;
        let ask = self.preview_side()?;
        self.eat(b"}}}}}]")?;
        let image = BookSnapshot::new(timestamp, header.instrument.clone(), [bid], [ask]);
        let update = MarketDataUpdate::recorder_book_snapshot(image);
        (header == update.header).then(|| vec![WireUpdate::Update(Box::new(update))])
    }

    fn preview_side(&mut self) -> Option<monte_feed::FeedBookLevel> {
        self.eat(b"[")?;
        let mut first = None;
        loop {
            self.eat(br#"{"price":"#)?;
            let price = self.number()?;
            self.eat(br#","orders":[{"quantity":"#)?;
            let quantity = self.number()?;
            self.eat(b"}]}")?;
            first.get_or_insert_with(|| monte_feed::FeedBookLevel::aggregate(price, quantity));
            if self.eat(b",").is_none() {
                self.eat(b"]")?;
                return first;
            }
        }
    }

    fn updates(&mut self, exact_levels: bool) -> Option<Vec<WireUpdate>> {
        self.eat(b"[")?;
        let mut updates = Vec::new();
        if self.eat(b"]").is_some() {
            return Some(updates);
        }
        loop {
            updates.push(match self.eat(br#"{"type":"MarketDataUpdate","update":"#) {
                Some(()) => WireUpdate::Update(Box::new(self.whole_update()?)),
                None => WireUpdate::Flat(self.update(exact_levels)?),
            });
            if self.eat(b",").is_none() {
                self.eat(b"]")?;
                return Some(updates);
            }
        }
    }

    /// The rest of a `MarketDataUpdate` entry, from its `update` value on.
    fn whole_update(&mut self) -> Option<MarketDataUpdate> {
        let start = self.at;
        if let Some(trade) = self.venue_time_trade() {
            return Some(trade);
        }
        self.at = start;
        let mut values = serde_json::Deserializer::from_slice(&self.bytes[start..]).into_iter();
        let update = values.next()?.ok()?;
        self.at += values.byte_offset();
        self.eat(b"}")?;
        Some(update)
    }

    /// A plain public trade with a venue time, as level-venue recorders write
    /// it: no other optional header field, and no venue trade type.
    fn venue_time_trade(&mut self) -> Option<MarketDataUpdate> {
        self.eat(br#"{"header":{"timestamp_ns":"#)?;
        let timestamp_ns = self.u64()?;
        self.eat(br#","instrument":"#)?;
        let instrument = std::str::from_utf8(self.string()?).ok()?;
        self.eat(br#","source_exchange":"#)?;
        let start = self.at;
        self.string()?;
        let source_exchange = serde_json::from_slice(&self.bytes[start..self.at]).ok()?;
        self.eat(br#","source_event_type":{"Generic":"PublicTrade"},"venue_timestamp_ns":"#)?;
        let venue_timestamp_ns = self.u64()?;
        self.eat(br#"},"payload":{"PublicTrade":{"TradeUpdate":{"timestamp":"#)?;
        let timestamp = self.u64()?;
        let side = self.side()?;
        self.eat(b",\"price\":")?;
        let price = self.number()?;
        self.eat(b",\"size\":")?;
        let size = self.number()?;
        self.eat(b"}}}}}")?;
        let trade = TradeUpdate::new(timestamp, side, price, size);
        let mut update = MarketDataUpdate::trade_update(instrument, trade);
        update.header.timestamp_ns = timestamp_ns;
        update.header.source_exchange = source_exchange;
        update.header.venue_timestamp_ns = Some(venue_timestamp_ns);
        Some(update)
    }

    fn update(&mut self, exact_levels: bool) -> Option<FlatUpdate> {
        if self.eat(b"{\"asks\":").is_some() {
            let asks = self.levels(exact_levels)?;
            self.eat(b",\"bids\":")?;
            let bids = self.levels(exact_levels)?;
            self.eat(b",\"type\":\"BookSnapshot\"}")?;
            return Some(FlatUpdate::BookSnapshot { bids, asks });
        }
        if self.eat(b"{\"type\":\"RowBoundary\"}").is_some() {
            return Some(FlatUpdate::RowBoundary);
        }
        if self.eat(b"{\"key\":").is_some() {
            let key_bytes = self.string()?;
            // `self.string()` guarantees printable ASCII (0x20..=0x7e), valid UTF-8.
            let key = std::str::from_utf8(key_bytes).ok()?.to_owned();
            self.eat(b",\"type\":\"Scalar\"")?;
            let value = if self.eat(b",\"value\":").is_some() {
                if self.eat(b"null").is_some() {
                    None
                } else {
                    Some(self.signed_number()?)
                }
            } else {
                None
            };
            self.eat(b"}")?;
            return Some(FlatUpdate::Scalar { key, value });
        }
        if self.eat(b"{\"message\":").is_some() {
            self.string()?;
            self.eat(b",\"type\":\"Status\"}")?;
            return Some(FlatUpdate::Status);
        }
        self.eat(b"{\"price\":")?;
        let price = self.number()?;
        if self.eat(b",\"qty_after\":").is_some() {
            let qty_after = self.number()?;
            let side = self.side()?;
            self.eat(b",\"type\":\"BookDelta\"}")?;
            return Some(FlatUpdate::BookDelta {
                side,
                price,
                qty_before: None,
                qty_after,
                level: None,
            });
        }
        self.eat(b",\"quantity\":")?;
        let quantity = self.number()?;
        let side = self.side()?;
        let mut trade_id = None;
        if self.eat(b",\"trade_id\":").is_some() {
            match self.peek()? {
                b'"' => {
                    let bytes = self.string()?;
                    trade_id = std::str::from_utf8(bytes).ok();
                }
                b'0'..=b'9' => {
                    self.number()?;
                }
                _ => return None,
            }
        }
        let trade_ts_ns = if self.eat(b",\"trade_ts_ns\":").is_some() {
            Some(i64::try_from(self.u64()?).ok()?)
        } else {
            None
        };
        self.eat(b",\"type\":\"Trade\"}")?;
        Some(FlatUpdate::Trade {
            side,
            price,
            quantity,
            parsed_trade_id: trade_id
                .filter(|id| trade_ts_ns.is_some() || id.starts_with("core:"))
                .map(crate::trade_order::TradeText::from_str_inline),
            trade_ts_ns,
        })
    }

    fn side(&mut self) -> Option<Side> {
        if self.eat(b",\"side\":\"buy\"").is_some() {
            Some(Side::Buy)
        } else if self.eat(b",\"side\":\"sell\"").is_some() {
            Some(Side::Sell)
        } else {
            None
        }
    }

    // Pendle ratios and complements can need all 17 significant digits.
    // Rounding the significand and then dividing can move the archived
    // price by one ULP. Parse the original token once for these snapshots.
    fn level_number(&mut self, exact_levels: bool) -> Option<f64> {
        if !exact_levels {
            return self.number();
        }
        let start = self.at;
        self.skip_json_number()?;
        let value = std::str::from_utf8(&self.bytes[start..self.at])
            .ok()?
            .parse::<f64>()
            .ok()?;
        (value.is_finite() && value >= 0.0).then_some(value)
    }

    fn levels(&mut self, exact_levels: bool) -> Option<Vec<FlatLevel>> {
        self.eat(b"[")?;
        if self.eat(b"]").is_some() {
            return Some(Vec::new());
        }
        // A level is at least `{"price":0,"quantity":0}` and a comma; sizing
        // from that would over-allocate a big book several times, so start
        // from a typical level's length.
        let remaining = self.bytes.len() - self.at;
        let mut levels = Vec::with_capacity((remaining / 2 / 36).clamp(16, 1 << 16));
        loop {
            let order_count = match self.eat(b"{\"order_count\":") {
                Some(()) => {
                    let count = self.order_count()?;
                    self.eat(b",\"price\":")?;
                    Some(count)
                }
                None => {
                    self.eat(b"{\"price\":")?;
                    None
                }
            };
            let price = self.level_number(exact_levels)?;
            self.eat(b",\"quantity\":")?;
            let quantity = self.level_number(exact_levels)?;
            self.eat(b"}")?;
            levels.push(FlatLevel {
                price,
                quantity,
                order_count,
            });
            if self.eat(b",").is_none() {
                self.eat(b"]")?;
                return Some(levels);
            }
        }
    }

    /// A level's order count: a plain integer that fits the `u32` a level
    /// holds. Serde rejects a larger one, and so the envelope, too.
    fn order_count(&mut self) -> Option<u64> {
        let start = self.at;
        let mut count: u64 = 0;
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            count = count.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
            self.at += 1;
        }
        let digits = self.at - start;
        if digits == 0 || (digits > 1 && self.bytes[start] == b'0') {
            return None;
        }
        if matches!(self.peek(), Some(b'.' | b'e' | b'E')) {
            return None;
        }
        u32::try_from(count).ok().map(u64::from)
    }

    /// Read a non-negative JSON number. When the significand fits exactly
    /// in an f64 and the power of ten is at most 22 in magnitude, both
    /// operands are exact and scaling rounds only once.
    fn number(&mut self) -> Option<f64> {
        let start = self.at;
        let first = self.peek()?;
        let (significand, integer_digits) = self.digits(0)?;
        if integer_digits == 0 || (first == b'0' && integer_digits > 1) {
            return None;
        }
        let (significand, fraction_digits) = match self.eat(b".") {
            Some(()) => match self.digits(significand)? {
                (_, 0) => return None,
                read => read,
            },
            None => (significand, 0),
        };
        let exponent = match self.peek() {
            Some(b'e' | b'E') => {
                self.at += 1;
                let negative = match self.peek()? {
                    b'-' => {
                        self.at += 1;
                        true
                    }
                    b'+' => {
                        self.at += 1;
                        false
                    }
                    _ => false,
                };
                let (exponent, exponent_digits) = self.digits(0)?;
                if exponent_digits == 0 || exponent > 1_000 {
                    return None;
                }
                let exponent = exponent as i64;
                if negative { -exponent } else { exponent }
            }
            _ if fraction_digits == 0 => return Some(significand as f64),
            _ => 0,
        };
        let power = exponent - fraction_digits as i64;
        let scale = *POW10.get(power.unsigned_abs() as usize)?;
        // Above 2^53, casting before scaling can round twice. Decode just
        // this number with serde so the rest of the envelope stays on the fast path.
        if significand > (1 << 53) {
            return serde_json::from_slice(&self.bytes[start..self.at]).ok();
        }
        Some(match power >= 0 {
            true => significand as f64 * scale,
            false => significand as f64 / scale,
        })
    }

    /// A signed finite JSON number read in one exact step, matching serde's
    /// bits (IEEE 754 negation flips only the sign bit). Anything outside
    /// [`Self::number`]'s exact-step range returns `None` to fall back to serde.
    fn signed_number(&mut self) -> Option<f64> {
        let negative = self.eat(b"-").is_some();
        let value = self.number()?;
        let value = if negative { -value } else { value };
        value.is_finite().then_some(value)
    }

    /// Reads digits onto `value`, returning it and how many were read, or
    /// `None` if it overflows a `u64`.
    fn digits(&mut self, mut value: u64) -> Option<(u64, usize)> {
        let start = self.at;
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            value = value.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
            self.at += 1;
        }
        Some((value, self.at - start))
    }
}
