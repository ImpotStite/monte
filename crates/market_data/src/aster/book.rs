//! Aster USD-M perpetual local order book synchronization and event normalization.
//!
//! A REST snapshot may be ahead of the WebSocket stream or arrive after its
//! bridging diff. Keep it private until a depth receipt proves the `U`/`u`/`pu`
//! chain through `lastUpdateId`.

use crate::binance::book_sync::{BookSync, DepthDiff, DepthSequencing, DiffOutcome};
use crate::events::{BookLoss, LostReason};
use crate::level_events::{Level, LevelChange, LevelPayload, TradeExtra};
use crate::local_book::LocalBook;
use crate::recorder_common::{
    WsStr, optional_long_value, optional_string_value, parse_non_negative_decimal_f64,
    parse_positive_decimal_f64, timestamp_ms_to_ns,
};
use anyhow::{Result, anyhow, ensure};
use apache_avro::types::Value;
use monte_core::Side;
use serde::Deserialize;

const VENUE: &str = "Aster";
pub(super) const LIMIT: usize = 1000;
pub(super) const LIMIT_STR: &str = "1000";

#[derive(Deserialize)]
pub struct Snapshot {
    #[serde(rename = "lastUpdateId")]
    id: i64,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

#[derive(Deserialize)]
#[serde(tag = "e")]
pub enum Event<'a> {
    #[serde(rename = "depthUpdate")]
    Depth {
        #[serde(borrow)]
        s: WsStr<'a>,
        #[serde(rename = "E")]
        event: i64,
        #[serde(rename = "T")]
        time: i64,
        #[serde(rename = "U")]
        first: i64,
        u: i64,
        pu: i64,
        #[serde(borrow)]
        b: Vec<[WsStr<'a>; 2]>,
        #[serde(borrow)]
        a: Vec<[WsStr<'a>; 2]>,
    },
    #[serde(rename = "trade")]
    Trade {
        #[serde(borrow)]
        s: WsStr<'a>,
        #[serde(rename = "E")]
        event: i64,
        #[serde(rename = "T")]
        time: i64,
        t: i64,
        #[serde(borrow)]
        p: WsStr<'a>,
        #[serde(borrow)]
        q: WsStr<'a>,
        #[serde(rename = "X", borrow)]
        trade_type: Option<WsStr<'a>>,
        m: bool,
    },
}

impl<'a> Event<'a> {
    pub fn symbol(&self) -> &str {
        match self {
            Self::Depth { s, .. } | Self::Trade { s, .. } => s,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn depth(
        symbol: &'a str,
        event_ms: i64,
        time_ms: i64,
        first_update_id: i64,
        final_update_id: i64,
        prev_final_update_id: i64,
        bids: Vec<[&'a str; 2]>,
        asks: Vec<[&'a str; 2]>,
    ) -> Self {
        Self::Depth {
            s: WsStr(std::borrow::Cow::Borrowed(symbol)),
            event: event_ms,
            time: time_ms,
            first: first_update_id,
            u: final_update_id,
            pu: prev_final_update_id,
            b: bids
                .into_iter()
                .map(|[p, q]| {
                    [
                        WsStr(std::borrow::Cow::Borrowed(p)),
                        WsStr(std::borrow::Cow::Borrowed(q)),
                    ]
                })
                .collect(),
            a: asks
                .into_iter()
                .map(|[p, q]| {
                    [
                        WsStr(std::borrow::Cow::Borrowed(p)),
                        WsStr(std::borrow::Cow::Borrowed(q)),
                    ]
                })
                .collect(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn trade(
        symbol: &'a str,
        event_ms: i64,
        time_ms: i64,
        trade_id: i64,
        price: &'a str,
        quantity: &'a str,
        trade_type: Option<&'a str>,
        is_buyer_maker: bool,
    ) -> Self {
        Self::Trade {
            s: WsStr(std::borrow::Cow::Borrowed(symbol)),
            event: event_ms,
            time: time_ms,
            t: trade_id,
            p: WsStr(std::borrow::Cow::Borrowed(price)),
            q: WsStr(std::borrow::Cow::Borrowed(quantity)),
            trade_type: trade_type.map(|v| WsStr(std::borrow::Cow::Borrowed(v))),
            m: is_buyer_maker,
        }
    }
}

pub struct TradeType(Option<String>);

impl TradeExtra for TradeType {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![("tradeType".into(), optional_string_value(self.0))]
    }
}

/// Why a previously seeded [`Book`] became unseeded during [`Book::apply`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidationReason {
    /// A depth diff broke the `pu == previous u` update chain.
    SequenceGap,
    /// The book became empty on one side or crossed/locked (`best_bid >= best_ask`).
    BookInvariant,
}

pub struct Row {
    pub(super) payload: LevelPayload<TradeType>,
    pub(super) sequence: Option<i64>,
    pub(super) time: Option<i64>,
    event: Option<i64>,
    first: Option<i64>,
    previous: Option<i64>,
}

impl Row {
    pub fn avro(self, symbol: &str, received_ns: i64, sequence_number: i64) -> Value {
        Value::Record(vec![
            ("eventType".into(), self.payload.event_type()),
            ("sequenceNumber".into(), Value::Long(sequence_number)),
            ("sourceSequence".into(), optional_long_value(self.sequence)),
            ("firstUpdateId".into(), optional_long_value(self.first)),
            (
                "previousFinalUpdateId".into(),
                optional_long_value(self.previous),
            ),
            ("eventTimestampNs".into(), optional_long_value(self.event)),
            (
                "timestampNs".into(),
                Value::Long(self.time.unwrap_or(received_ns)),
            ),
            ("receivedTimestampNs".into(), Value::Long(received_ns)),
            ("venueSymbol".into(), Value::String(symbol.into())),
            ("payload".into(), self.payload.to_avro()),
        ])
    }

    pub fn is_snapshot(&self) -> bool {
        matches!(self.payload, LevelPayload::Snapshot { .. })
    }

    pub fn is_empty_snapshot(&self) -> bool {
        matches!(
            &self.payload,
            LevelPayload::Snapshot { bids, asks } if bids.is_empty() && asks.is_empty()
        )
    }

    pub fn is_l2_update(&self) -> bool {
        matches!(self.payload, LevelPayload::L2Update { .. })
    }

    pub fn is_trade(&self) -> bool {
        matches!(self.payload, LevelPayload::Trade { .. })
    }
}

pub struct Book {
    sync: BookSync<Vec<LevelChange>>,
    levels: LocalBook,
    // Beyond either edge a 1000-level snapshot cannot prove completeness.
    lowest_bid: Option<f64>,
    highest_ask: Option<f64>,
    last_trade: Option<i64>,
    pub(super) seeded: bool,
    last_invalidation_reason: Option<InvalidationReason>,
}

impl Default for Book {
    fn default() -> Self {
        Self {
            sync: BookSync::new(DepthSequencing::Usdm),
            levels: LocalBook::default(),
            lowest_bid: None,
            highest_ask: None,
            last_trade: None,
            seeded: false,
            last_invalidation_reason: None,
        }
    }
}

fn levels(raw: Vec<[String; 2]>, bid: bool) -> Result<Vec<Level>> {
    ensure!(
        !raw.is_empty() && raw.len() <= LIMIT,
        "invalid Aster snapshot depth"
    );
    let mut levels = Vec::with_capacity(raw.len());
    let mut prev = if bid { f64::INFINITY } else { 0.0 };
    for [p, q] in raw {
        let price = parse_positive_decimal_f64(VENUE, &p, "price")?;
        let size = parse_positive_decimal_f64(VENUE, &q, "size")?;
        ensure!(
            if bid { price < prev } else { price > prev },
            "unordered Aster snapshot"
        );
        prev = price;
        levels.push(Level { price, size });
    }
    Ok(levels)
}

fn parse_sorted_levels(raw: Vec<[String; 2]>, bid: bool) -> Result<Vec<Level>> {
    ensure!(!raw.is_empty(), "empty Aster snapshot side");
    let mut levels = Vec::with_capacity(raw.len());
    for [p, q] in raw {
        let price = parse_positive_decimal_f64(VENUE, &p, "price")?;
        let size = parse_positive_decimal_f64(VENUE, &q, "size")?;
        levels.push(Level { price, size });
    }
    if bid {
        levels.sort_by(|a, b| b.price.total_cmp(&a.price));
    } else {
        levels.sort_by(|a, b| a.price.total_cmp(&b.price));
    }
    for pair in levels.windows(2) {
        ensure!(
            if bid {
                pair[0].price > pair[1].price
            } else {
                pair[0].price < pair[1].price
            },
            "duplicate Aster snapshot price level"
        );
    }
    Ok(levels)
}

impl Book {
    pub fn is_seeded(&self) -> bool {
        self.seeded
    }

    pub fn last_update_id(&self) -> Option<i64> {
        self.sync.last_update_id()
    }

    /// Read-only lookahead: whether the next depth diff would break the
    /// update chain against the current seeded book.
    pub fn would_gap(&self, first_update_id: i64, final_update_id: i64, prev_id: i64) -> bool {
        self.seeded
            && self
                .sync
                .would_gap(first_update_id, final_update_id, Some(prev_id))
    }

    pub fn take_invalidation_reason(&mut self) -> Option<InvalidationReason> {
        self.last_invalidation_reason.take()
    }

    pub(super) fn needs_snapshot(&self) -> bool {
        self.sync.awaiting_snapshot()
    }

    /// Seed the book directly from a historical archive snapshot (for example
    /// CryptoHFTData) whose bids and asks may arrive in arbitrary order and
    /// whose next diff links via `pu == id` or `U <= id <= u`.
    pub fn seed_historical_snapshot(
        &mut self,
        id: i64,
        raw_bids: Vec<[String; 2]>,
        raw_asks: Vec<[String; 2]>,
        time_ns: i64,
        event_ns: Option<i64>,
    ) -> Result<Row> {
        ensure!(id > 0, "invalid Aster snapshot ID");
        let bids = parse_sorted_levels(raw_bids, true)?;
        let asks = parse_sorted_levels(raw_asks, false)?;
        ensure!(
            bids[0].price < asks[0].price,
            "crossed or locked Aster snapshot"
        );
        self.sync.seed_snapshot(id);
        // No depth limits, unlike a live REST snapshot. A historical feed may
        // hold only one real snapshot per connection, so its book fills in from
        // updates as the price moves: dropping those beyond the snapshot's
        // outer prices would lose the levels the book then needs. A level
        // outside the snapshot stays missing until it changes.
        self.lowest_bid = None;
        self.highest_ask = None;
        self.levels.reset(&bids, &asks);
        self.seeded = true;
        self.last_invalidation_reason = None;
        Ok(Row {
            payload: LevelPayload::Snapshot { bids, asks },
            sequence: Some(id),
            time: Some(time_ns),
            event: event_ns,
            first: None,
            previous: None,
        })
    }

    fn clear_local(&mut self) {
        self.levels.clear();
        self.lowest_bid = None;
        self.highest_ask = None;
        self.seeded = false;
    }

    pub(super) fn snapshot(&mut self, snapshot: Snapshot) -> Result<()> {
        ensure!(snapshot.id > 0, "invalid Aster snapshot ID");
        let bids = levels(snapshot.bids, true)?;
        let asks = levels(snapshot.asks, false)?;
        ensure!(
            bids[0].price < asks[0].price,
            "crossed or locked Aster snapshot"
        );
        let replay = match self.sync.accept_snapshot(snapshot.id) {
            Ok(replay) => replay,
            Err(reason) => {
                eprintln!("Aster rejected snapshot: {reason:?}");
                return Ok(());
            }
        };
        self.lowest_bid = (bids.len() == LIMIT).then(|| bids[LIMIT - 1].price);
        self.highest_ask = (asks.len() == LIMIT).then(|| asks[LIMIT - 1].price);
        self.levels.reset(&bids, &asks);
        for mut changes in replay {
            changes.retain(|change| self.in_snapshot_range(change));
            self.levels.apply(&changes);
            if let Err(loss) = self.check_invariants() {
                self.sync.reset();
                self.clear_local();
                return Err(anyhow!(loss.detail));
            }
        }
        Ok(())
    }

    // An isolated update beyond a truncated side cannot establish the
    // intervening depth. Keep sequencing it, but never offer it to a walk.
    fn in_snapshot_range(&self, change: &LevelChange) -> bool {
        match change.side {
            Side::Buy => self.lowest_bid.is_none_or(|edge| change.price >= edge),
            Side::Sell => self.highest_ask.is_none_or(|edge| change.price <= edge),
        }
    }

    fn check_invariants(&self) -> Result<(), BookLoss> {
        let (Some(bid), Some(ask)) = (self.levels.best_bid(), self.levels.best_ask()) else {
            return Err(BookLoss::other(
                LostReason::EmptySide,
                "empty Aster book side",
            ));
        };
        if bid >= ask {
            return Err(BookLoss::other(
                LostReason::Crossed,
                format!("crossed or locked Aster book: {bid} / {ask}"),
            ));
        }
        Ok(())
    }

    /// Clear local book state and reset sequencing. Returns an empty `Snapshot`
    /// invalidation row if the book was previously seeded.
    pub fn invalidate(&mut self) -> Option<Row> {
        let was_seeded = self.seeded;
        self.sync.reset();
        self.clear_local();
        was_seeded.then(|| self.image())
    }

    pub fn image(&self) -> Row {
        let (bids, asks) = self.levels.image();
        Row {
            payload: LevelPayload::Snapshot { bids, asks },
            sequence: self.sync.last_update_id(),
            time: None,
            event: None,
            first: None,
            previous: None,
        }
    }

    pub fn apply(&mut self, data: Event<'_>) -> Result<Option<Row>> {
        match data {
            Event::Trade {
                s,
                event,
                time,
                t,
                p,
                q,
                trade_type,
                m,
            } => {
                let s: &str = &s;
                ensure!(
                    t >= 0 && time > 0 && event > 0,
                    "invalid Aster {s} trade {t}"
                );
                if let Some(last) = self.last_trade {
                    if t == last {
                        return Ok(None);
                    }
                    if t < last {
                        eprintln!("Aster {s} ignoring stale trade {t} < {last}");
                        return Ok(None);
                    }
                    if last.checked_add(1) != Some(t) {
                        eprintln!("Aster {s} trade ID jump {last} -> {t}");
                    }
                }
                self.last_trade = Some(t);
                // Filtered after its ID is counted, or the next trade looks like a jump.
                if !crate::level_events::is_book_trade_type(trade_type.as_deref()) {
                    return Ok(None);
                }
                let price = parse_positive_decimal_f64(VENUE, &p, "trade price")?;
                let size = parse_positive_decimal_f64(VENUE, &q, "trade size")?;
                // Trade IDs are independent of depth. A print never seeds the book.
                Ok(Some(Row {
                    payload: LevelPayload::Trade {
                        side: if m { Side::Sell } else { Side::Buy },
                        price,
                        size,
                        trade_id: t.to_string(),
                        extra: TradeType(trade_type.map(|v| v.0.into_owned())),
                    },
                    time: Some(timestamp_ms_to_ns(VENUE, time)?),
                    event: Some(timestamp_ms_to_ns(VENUE, event)?),
                    sequence: Some(t),
                    first: None,
                    previous: None,
                }))
            }
            Event::Depth {
                s,
                event,
                time,
                first,
                u,
                pu,
                b,
                a,
            } => {
                let s: &str = &s;
                ensure!(
                    first > 0 && first <= u && pu >= 0 && pu < u && time > 0 && event > 0,
                    "invalid Aster {s} depth U={first} u={u} pu={pu}"
                );
                let time = Some(timestamp_ms_to_ns(VENUE, time)?);
                let event = Some(timestamp_ms_to_ns(VENUE, event)?);
                let mut changes = Vec::with_capacity(b.len() + a.len());
                for (side, levels) in [(Side::Buy, b), (Side::Sell, a)] {
                    for [p, q] in levels {
                        let raw_size = parse_non_negative_decimal_f64(VENUE, &q, "size")?;
                        let size = if raw_size == 0.0 { 0.0 } else { raw_size };
                        changes.push(LevelChange {
                            side,
                            price: parse_positive_decimal_f64(VENUE, &p, "price")?,
                            size,
                        });
                    }
                }
                // A replay of the bridge would fail the next pu check. The
                // REST id alone is not a diff and must still be bridged.
                if self.sync.last_buffered_update_id() == Some(u)
                    || (self.sync.linked() && self.sync.last_update_id() == Some(u))
                {
                    return Ok(None);
                }
                // Before the first diff, the snapshot needs one that spans it.
                let expected = self
                    .sync
                    .linked()
                    .then(|| self.sync.last_update_id())
                    .flatten();
                let outcome = self.sync.handle_diff(DepthDiff {
                    first_update_id: first,
                    final_update_id: u,
                    previous_final_update_id: Some(pu),
                    value: changes,
                });
                let payload = match outcome {
                    DiffOutcome::Buffered { .. } => return Ok(None),
                    DiffOutcome::Gap { .. } => {
                        crate::events::BookGap {
                            venue: "aster",
                            symbol: Some(s),
                            expected,
                            got: Some(pu),
                            ..Default::default()
                        }
                        .log();
                        let was_seeded = self.seeded;
                        self.clear_local();
                        if was_seeded {
                            self.last_invalidation_reason = Some(InvalidationReason::SequenceGap);
                        }
                        return Ok(was_seeded.then(|| self.image()));
                    }
                    DiffOutcome::Skip => {
                        if !self.sync.linked() || self.seeded {
                            return Ok(None);
                        }
                        self.image().payload
                    }
                    DiffOutcome::Apply(changes) => {
                        // Absolute updates include deletions outside the snapshot.
                        // Apply sequentially so duplicate prices within one diff
                        // cannot leave phantom or stale levels, and emit only
                        // real transitions.
                        let mut applied = Vec::with_capacity(changes.len());
                        for change in changes {
                            if !self.in_snapshot_range(&change) {
                                continue;
                            }
                            if self.seeded
                                && self.levels.size_at(change.side, change.price) == change.size
                            {
                                continue;
                            }
                            self.levels.apply(std::slice::from_ref(&change));
                            if self.seeded {
                                applied.push(change);
                            }
                        }
                        if let Err(loss) = self.check_invariants() {
                            loss.log("aster", None, s, None);
                            if self.seeded {
                                self.last_invalidation_reason =
                                    Some(InvalidationReason::BookInvariant);
                            }
                            return Ok(self.invalidate());
                        }
                        if !self.seeded {
                            self.image().payload
                        } else if applied.is_empty() {
                            return Ok(None);
                        } else {
                            LevelPayload::L2Update { changes: applied }
                        }
                    }
                };
                self.seeded = true;
                Ok(Some(Row {
                    payload,
                    sequence: Some(u),
                    time,
                    event,
                    first: Some(first),
                    previous: Some(pu),
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aster::{LiveBookClock, MAX_SNAPSHOT_FAILURES, SnapshotRequests};
    use crate::live_consume::parse_market_data_envelope;
    use crate::live_publish::{LiveEnvelopeMeta, encode_envelope};
    use crate::replay::HistoricalMarketDataReader;
    use apache_avro::{Schema, Writer};
    use monte_core::InstrumentId;
    use monte_feed::{LevelUpdate, MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};
    use std::borrow::Cow;

    fn ws(s: &'static str) -> WsStr<'static> {
        WsStr(Cow::Borrowed(s))
    }

    fn depth(
        first: i64,
        u: i64,
        pu: i64,
        b: Vec<[&'static str; 2]>,
        a: Vec<[&'static str; 2]>,
    ) -> Event<'static> {
        Event::Depth {
            s: ws("BTCUSDT"),
            event: 1_700_000_000_100,
            time: 1_700_000_000_050,
            first,
            u,
            pu,
            b: b.into_iter().map(|[p, q]| [ws(p), ws(q)]).collect(),
            a: a.into_iter().map(|[p, q]| [ws(p), ws(q)]).collect(),
        }
    }

    fn trade(t: i64, m: bool) -> Event<'static> {
        Event::Trade {
            s: ws("BTCUSDT"),
            event: 1_700_000_000_200,
            time: 1_700_000_000_150,
            t,
            p: ws("102.0"),
            q: ws("2.5"),
            trade_type: Some(ws("MARKET")),
            m,
        }
    }

    fn snap(id: i64, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> Snapshot {
        Snapshot {
            id,
            bids: bids
                .iter()
                .map(|(p, q)| [(*p).into(), (*q).into()])
                .collect(),
            asks: asks
                .iter()
                .map(|(p, q)| [(*p).into(), (*q).into()])
                .collect(),
        }
    }

    fn seeded_book() -> Book {
        let mut book = Book::default();
        assert!(
            book.apply(depth(8, 9, 7, vec![["100", "2"]], vec![]))
                .unwrap()
                .is_none()
        );
        assert!(book.needs_snapshot());
        book.snapshot(snap(9, &[("100", "1")], &[("102", "5")]))
            .unwrap();
        assert!(!book.needs_snapshot());
        assert!(!book.seeded);
        let row = book
            .apply(depth(10, 10, 9, vec![["100", "3"]], vec![]))
            .unwrap()
            .expect("initial snapshot row");
        assert!(book.seeded);
        assert!(matches!(row.payload, LevelPayload::Snapshot { .. }));
        book
    }

    #[test]
    fn seeds_from_bridging_snapshot_and_preserves_pre_seed_trades() {
        let mut book = Book::default();
        assert!(
            book.apply(depth(8, 9, 7, vec![["100", "2"]], vec![]))
                .unwrap()
                .is_none()
        );
        let print = book.apply(trade(1, true)).unwrap().unwrap();
        assert!(matches!(print.payload, LevelPayload::Trade { .. }));
        assert!(!book.seeded);
        assert!(book.needs_snapshot());
        assert!(book.apply(trade(1, true)).unwrap().is_none());
        book.snapshot(snap(9, &[("100", "1")], &[("102", "5")]))
            .unwrap();
        let row = book
            .apply(depth(10, 10, 9, vec![["100", "3"]], vec![]))
            .unwrap()
            .unwrap();
        match row.payload {
            LevelPayload::Snapshot { bids, asks } => {
                assert_eq!(
                    bids,
                    vec![Level {
                        price: 100.0,
                        size: 3.0
                    }]
                );
                assert_eq!(
                    asks,
                    vec![Level {
                        price: 102.0,
                        size: 5.0
                    }]
                );
            }
            _ => panic!("expected Snapshot"),
        }
    }

    #[test]
    fn snapshot_ahead_of_buffer_seeds_on_exact_last_update_id() {
        let mut book = Book::default();
        assert!(
            book.apply(depth(5, 7, 4, vec![], vec![]))
                .unwrap()
                .is_none()
        );
        book.snapshot(snap(10, &[("100", "1")], &[("102", "5")]))
            .unwrap();
        // Diff ending at exact snapshot.id links the chain and emits initial image.
        let row = book
            .apply(depth(8, 10, 7, vec![["100", "1"]], vec![]))
            .unwrap()
            .expect("initial snapshot on exact bridge");
        assert!(book.seeded);
        assert!(matches!(row.payload, LevelPayload::Snapshot { .. }));
    }

    #[test]
    fn missed_bridges_after_rest_completion_exhaust_the_retry_budget() {
        let mut book = Book::default();
        let mut requests = SnapshotRequests::default();
        book.apply(depth(9, 10, 8, vec![], vec![])).unwrap();
        for attempt in 0..MAX_SNAPSHOT_FAILURES {
            assert_eq!(requests.begin(&book, "BTCUSDT").unwrap(), Some(attempt));
            assert_eq!(requests.begin(&book, "BTCUSDT").unwrap(), None);
            let id = 11 + i64::from(attempt) * 3;
            requests.pending = false;
            book.snapshot(snap(id, &[("100", "1")], &[("102", "1")]))
                .unwrap();
            assert_eq!(requests.begin(&book, "BTCUSDT").unwrap(), None);
            book.apply(depth(id + 1, id + 2, id, vec![], vec![]))
                .unwrap();
            assert!(book.needs_snapshot());
        }
        assert!(requests.begin(&book, "BTCUSDT").is_err());
    }

    #[test]
    fn sparse_updates_outside_a_truncated_side_never_enter_the_book() {
        let mut book = Book::default();
        book.apply(depth(9, 11, 8, vec![["999", "5"]], vec![["3002", "5"]]))
            .unwrap();
        book.snapshot(Snapshot {
            id: 10,
            bids: (0..LIMIT)
                .map(|i| [(2000 - i).to_string(), "1".into()])
                .collect(),
            asks: (0..LIMIT)
                .map(|i| [(2001 + i).to_string(), "1".into()])
                .collect(),
        })
        .unwrap();
        let seed = book
            .apply(depth(12, 12, 11, vec![], vec![]))
            .unwrap()
            .unwrap();
        assert!(matches!(seed.payload, LevelPayload::Snapshot { bids, asks }
            if bids.len() == LIMIT && asks.len() == LIMIT));
        let row = book
            .apply(depth(
                13,
                13,
                12,
                vec![["999", "2"], ["1001", "3"]],
                vec![["3000", "3"], ["3002", "2"]],
            ))
            .unwrap()
            .unwrap();
        assert!(matches!(row.payload, LevelPayload::L2Update { changes }
            if changes.len() == 2 && changes[0].price == 1001. && changes[1].price == 3000.));
        assert!(
            book.apply(depth(14, 14, 13, vec![["998", "1"]], vec![]))
                .unwrap()
                .is_none()
        );
        let image = book.image();
        assert_eq!(image.sequence, Some(14));
        assert!(
            matches!(image.payload, LevelPayload::Snapshot { bids, asks }
            if bids.len() == LIMIT && asks.len() == LIMIT)
        );
    }

    #[test]
    fn gap_invalidates_seeded_book_and_allows_reseed() {
        let mut book = seeded_book();
        let inv = book
            .apply(depth(12, 13, 11, vec![["100", "4"]], vec![]))
            .unwrap()
            .expect("invalidation snapshot");
        assert!(!book.seeded);
        assert!(book.needs_snapshot());
        match inv.payload {
            LevelPayload::Snapshot { bids, asks } => {
                assert!(bids.is_empty() && asks.is_empty());
            }
            _ => panic!("expected empty Snapshot invalidation"),
        }
        let print = book.apply(trade(42, false)).unwrap().unwrap();
        assert!(matches!(print.payload, LevelPayload::Trade { .. }));
        assert!(!book.seeded);
        assert!(book.needs_snapshot());
        // Reseed cleanly.
        book.snapshot(snap(13, &[("100", "4")], &[("102", "5")]))
            .unwrap();
        let reseeded = book
            .apply(depth(14, 15, 13, vec![["100", "5"]], vec![]))
            .unwrap()
            .expect("reseeded snapshot");
        assert!(book.seeded);
        assert!(matches!(reseeded.payload, LevelPayload::Snapshot { .. }));
        assert!(book.apply(trade(42, false)).unwrap().is_none());
    }

    #[test]
    fn repeated_bridge_while_waiting_for_rest_seeds_once() {
        for mut book in [Book::default(), seeded_book()] {
            for _ in 0..2 {
                book.apply(depth(12, 13, 11, vec![["100", "4"]], vec![]))
                    .unwrap();
            }
            assert!(book.needs_snapshot());
            book.snapshot(snap(13, &[("100", "4")], &[("102", "5")]))
                .unwrap();
            let row = book
                .apply(depth(14, 15, 13, vec![["100", "5"]], vec![]))
                .unwrap()
                .unwrap();
            assert!(matches!(row.payload, LevelPayload::Snapshot { .. }));
            assert!(book.seeded);
            assert!(!book.needs_snapshot());
        }
    }

    #[test]
    fn duplicate_depth_and_unchanged_levels_are_suppressed() {
        let mut book = seeded_book();
        // Duplicate u=10 ignored.
        assert!(
            book.apply(depth(10, 10, 9, vec![["100", "3"]], vec![]))
                .unwrap()
                .is_none()
        );
        // Unchanged quantity and deletion of absent level produce no row.
        assert!(
            book.apply(depth(11, 12, 10, vec![["100", "3"], ["95", "0"]], vec![]))
                .unwrap()
                .is_none()
        );
        // Real deletion emits L2Update with size 0.
        let row = book
            .apply(depth(13, 14, 12, vec![["99", "2"], ["100", "0"]], vec![]))
            .unwrap()
            .expect("deletion update");
        match row.payload {
            LevelPayload::L2Update { changes } => {
                assert_eq!(changes.len(), 2);
                assert_eq!(
                    changes[1],
                    LevelChange {
                        side: Side::Buy,
                        price: 100.0,
                        size: 0.0
                    }
                );
            }
            _ => panic!("expected L2Update"),
        }
    }

    #[test]
    fn duplicate_price_within_single_diff_does_not_corrupt_book() {
        let mut book = seeded_book();
        // Absent level 99 set to 5 then deleted to 0 in one diff must not leave a phantom level.
        let _ = book
            .apply(depth(11, 12, 10, vec![["99", "5"], ["99", "0"]], vec![]))
            .unwrap();
        assert_eq!(book.levels.size_at(Side::Buy, 99.0), 0.0);

        // Resting level 100 (qty 3) set to 0 then restored to 3 in one diff must remain 3.
        let _ = book
            .apply(depth(13, 14, 12, vec![["100", "0"], ["100", "3"]], vec![]))
            .unwrap();
        assert_eq!(book.levels.size_at(Side::Buy, 100.0), 3.0);
    }

    #[test]
    fn crossed_book_invalidates_and_triggers_reseed() {
        let mut book = seeded_book();
        let inv = book
            .apply(depth(11, 12, 10, vec![["103", "1"]], vec![]))
            .unwrap()
            .expect("invalidation on cross");
        assert!(!book.seeded);
        assert!(matches!(
            inv.payload,
            LevelPayload::Snapshot { ref bids, ref asks } if bids.is_empty() && asks.is_empty()
        ));
    }

    #[test]
    fn depth_exhaustion_invalidates_truncated_snapshot() {
        let mut book = Book::default();
        assert!(
            book.apply(depth(8, 9, 7, vec![], vec![]))
                .unwrap()
                .is_none()
        );
        let bids: Vec<(String, String)> = (0..LIMIT)
            .map(|i| (format!("{}", 2000 - i), "1".into()))
            .collect();
        let asks: Vec<(String, String)> = (0..LIMIT)
            .map(|i| (format!("{}", 2001 + i), "1".into()))
            .collect();
        book.snapshot(Snapshot {
            id: 9,
            bids: bids.into_iter().map(|(p, q)| [p, q]).collect(),
            asks: asks.into_iter().map(|(p, q)| [p, q]).collect(),
        })
        .unwrap();
        assert!(
            book.apply(depth(10, 10, 9, vec![["2000", "2"]], vec![]))
                .unwrap()
                .is_some()
        );
        // Remove all 1000 bids and insert a bid below lowest_bid (1001).
        let mut clears: Vec<[String; 2]> = (0..LIMIT)
            .map(|i| [format!("{}", 2000 - i), "0".into()])
            .collect();
        clears.push(["900".into(), "1".into()]);
        let owned_b: Vec<[WsStr<'_>; 2]> = clears
            .iter()
            .map(|[p, q]| {
                [
                    WsStr(Cow::Borrowed(p.as_str())),
                    WsStr(Cow::Borrowed(q.as_str())),
                ]
            })
            .collect();
        let inv = book
            .apply(Event::Depth {
                s: ws("BTCUSDT"),
                event: 1_700_000_000_100,
                time: 1_700_000_000_050,
                first: 11,
                u: 12,
                pu: 10,
                b: owned_b,
                a: vec![],
            })
            .unwrap()
            .expect("invalidation on depth exhaustion");
        assert!(!book.seeded);
        assert!(matches!(
            inv.payload,
            LevelPayload::Snapshot { ref bids, ref asks } if bids.is_empty() && asks.is_empty()
        ));
    }

    #[test]
    fn trade_sides_dedup_and_non_consecutive_ids() {
        let mut book = seeded_book();
        let sell = book.apply(trade(10, true)).unwrap().expect("sell trade");
        assert!(matches!(
            sell.payload,
            LevelPayload::Trade {
                side: Side::Sell,
                ..
            }
        ));
        // Duplicate and stale trade IDs are dropped.
        assert!(book.apply(trade(10, true)).unwrap().is_none());
        assert!(book.apply(trade(9, false)).unwrap().is_none());
        // Non-consecutive ID jump (e.g., excluded ADL/insurance) is accepted.
        let buy = book.apply(trade(15, false)).unwrap().expect("buy trade");
        assert!(matches!(
            buy.payload,
            LevelPayload::Trade {
                side: Side::Buy,
                ..
            }
        ));
        // Non-book execution types (e.g. NA, ADL, INSURANCE_FUND) are filtered out.
        assert!(
            book.apply(Event::Trade {
                s: ws("BTCUSDT"),
                event: 1_700_000_000_200,
                time: 1_700_000_000_150,
                t: 16,
                p: ws("0"),
                q: ws("0"),
                trade_type: Some(ws("NA")),
                m: true,
            })
            .unwrap()
            .is_none()
        );
        // Their IDs still count, so trade 17 is not logged as a jump.
        assert_eq!(book.last_trade, Some(16));
    }

    #[test]
    fn rejects_malformed_depth_and_trade_inputs() {
        let mut book = seeded_book();
        assert!(book.apply(depth(15, 14, 10, vec![], vec![])).is_err());
        assert!(
            book.apply(depth(11, 12, 10, vec![["0", "1"]], vec![]))
                .is_err()
        );
        assert!(
            book.apply(depth(11, 12, 10, vec![["100", "-1"]], vec![]))
                .is_err()
        );
        assert!(
            book.apply(Event::Trade {
                s: ws("BTCUSDT"),
                event: 1,
                time: 1,
                t: 1,
                p: ws("100"),
                q: ws("0"),
                trade_type: Some(ws("MARKET")),
                m: true,
            })
            .is_err()
        );
    }

    #[test]
    fn avro_round_trip_matches_live_updates_and_replays_via_sequenced_source() {
        let schema = Schema::parse_str(include_str!("../../schemas/aster_market_event.avsc"))
            .expect("valid aster schema");
        let tmp =
            std::env::temp_dir().join(format!("monte-aster-roundtrip-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let dir = tmp.join("aster/events/BTCUSDT/2023/11/14");
        std::fs::create_dir_all(&dir).unwrap();

        let mut book = Book::default();
        assert!(
            book.apply(depth(8, 9, 7, vec![["100", "2"]], vec![]))
                .unwrap()
                .is_none()
        );
        book.snapshot(snap(9, &[("100", "1")], &[("102", "5")]))
            .unwrap();

        let t0 = 1_700_000_000_100_000_000_i64;
        let t1 = t0 + 100_000_000;
        let t2 = t0 + 200_000_000;
        let t3 = t0 + 300_000_000;
        let t4 = t0 + 400_000_000;

        let r0 = book
            .apply(depth(10, 10, 9, vec![["100", "3"]], vec![]))
            .unwrap()
            .unwrap();
        let r1 = book
            .apply(depth(11, 12, 10, vec![["99", "4"]], vec![]))
            .unwrap()
            .unwrap();
        let r2 = book.apply(trade(42, true)).unwrap().unwrap();
        let mut second = trade(43, true);
        if let Event::Trade { time, .. } = &mut second {
            *time += 1;
        }
        let second = book.apply(second).unwrap().unwrap();
        let r3 = book.image(); // synthetic minute image (time = None -> venue_timestamp_ns = None)
        let r4 = book
            .apply(depth(20, 21, 19, vec![], vec![]))
            .unwrap()
            .unwrap(); // gap -> empty Snapshot invalidation

        let t5 = t4 + 100_000_000;
        let r5 = book.apply(trade(44, false)).unwrap().unwrap();
        let rows = [
            (t0, r0),
            (t1, r1),
            (t2, r2),
            (t2, second),
            (t3, r3),
            (t4, r4),
            (t5, r5),
        ];
        let instrument = InstrumentId::from("ASTER.BTCUSDTP");
        let mut clock = LiveBookClock::default();
        let mut live = Vec::new();
        for group in rows.chunk_by(|a, b| a.0 == b.0) {
            let mut updates = Vec::new();
            let mut meta = None;
            for (ts, row) in group {
                let (event, received, normalized) = clock.prepare(&instrument, row, *ts).unwrap();
                updates.extend(normalized);
                meta = Some(LiveEnvelopeMeta::new(
                    "ASTER",
                    "BTCUSDTP",
                    live.len() as i64,
                    "test",
                    event,
                    received,
                ));
            }
            let bytes = encode_envelope(meta.unwrap(), updates);
            live.push(
                parse_market_data_envelope(&bytes)
                    .unwrap()
                    .unwrap()
                    .packet
                    .unwrap(),
            );
        }

        let path = dir.join(format!("{t0}_{}.avro", t5 + 1));
        {
            let file = std::fs::File::create(&path).unwrap();
            let mut writer = Writer::new(&schema, file);
            writer
                .add_user_metadata("instrument".into(), "ASTER.BTCUSDTP")
                .unwrap();
            writer
                .add_user_metadata(
                    "market_definition".into(),
                    r#"{"schema_version":1,"instrument":"ASTER.BTCUSDTP","symbol":"BTCUSDT","base":"BTC","quote":"USDT","tick_size":"0.1","qty_step":"0.001"}"#,
                )
                .unwrap();
            for (ts, row) in rows {
                let seq = (ts - t0) / 100_000_000;
                writer.append(row.avro("BTCUSDT", ts, seq)).unwrap();
            }
            writer.flush().unwrap();
        }

        let reader = HistoricalMarketDataReader::new(Some(tmp.clone())).unwrap();
        let packets = reader
            .load_packets(&instrument, t0 as u64, (t5 + 1) as u64)
            .unwrap();
        let _ = std::fs::remove_dir_all(&tmp);
        assert_eq!(packets.len(), 6);
        assert!(matches!(
            &packets[5].updates()[0].payload,
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t))
                if t.side == Side::Buy && t.size == 2.5
        ));
        assert_eq!(live.len(), packets.len());
        for (i, pkt) in packets.iter().enumerate() {
            let mut expected = pkt.updates().to_vec();
            if i == 3 {
                // The archive uses image time. The live clock must stay at
                // the last applied depth receipt, even after later trades.
                assert_eq!(expected[0].header.timestamp_ns, t3 as u64);
                assert!(!expected[0].is_recorder_book_snapshot());
                assert!(live[i].updates()[0].is_recorder_book_snapshot());
                expected[0].set_timestamp(t1 as u64);
                expected[0] = monte_feed::MarketDataUpdate::recorder_book_snapshot(
                    expected[0].as_book_snapshot().unwrap().clone(),
                );
            }
            assert_eq!(live[i].updates(), expected, "packet {i}");
        }
        assert_eq!(live[2].updates().len(), 2);
        assert_eq!(
            live[2].updates()[1].header.venue_timestamp_ns,
            Some(1_700_000_000_151_000_000)
        );
        assert!(matches!(
            packets[0].updates()[0].payload,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
        ));
        assert!(matches!(
            packets[1].updates()[0].payload,
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(_))
        ));
        match &packets[2].updates()[0].payload {
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                assert_eq!(t.side, Side::Sell);
                assert_eq!(t.price, 102.0);
                assert_eq!(t.size, 2.5);
                assert_eq!(
                    packets[2].updates()[0].header.venue_timestamp_ns,
                    Some(1_700_000_000_150_000_000)
                );
            }
            other => panic!("expected Trade, got {other:?}"),
        }
        // Synthetic minute image has no venue timestamp.
        assert_eq!(packets[3].updates()[0].header.venue_timestamp_ns, None);
        // Gap invalidation produces empty BookSnapshot with no venue timestamp.
        match &packets[4].updates()[0].payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => {
                assert!(s.bids.is_empty() && s.asks.is_empty());
                assert_eq!(packets[4].updates()[0].header.venue_timestamp_ns, None);
            }
            other => panic!("expected empty BookSnapshot, got {other:?}"),
        }
    }
}
