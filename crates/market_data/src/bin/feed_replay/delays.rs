//! How long after the venue stamped a message it reached the recorder.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use monte_core::Timestamp;
use monte_feed::MarketDataUpdate;
use std::{collections::BTreeMap, fmt::Write, path::Path};

const NS_PER_SECOND: u64 = 1_000_000_000;
const NS_PER_HOUR: u64 = 3_600 * NS_PER_SECOND;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Book,
    Trade,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Book => "book",
            Self::Trade => "trade",
        }
    }
}

/// How old a message must be to be taken for a backlog, or a recorder's own
/// image, where it may be live.
const OLD_NS: i64 = NS_PER_SECOND as i64;

/// Before every message, for a window that may start as the recorder subscribes.
const WINDOW_START: Timestamp = 0;

/// When a message was received, and when the venue stamped it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Times {
    received_ns: Timestamp,
    venue_ns: Timestamp,
}

impl Times {
    /// Negative where the venue's clock is ahead.
    fn delay_ns(self) -> i64 {
        self.received_ns as i64 - self.venue_ns as i64
    }
}

#[derive(Debug)]
pub(crate) struct Delays {
    /// The latest venue time of the book.
    latest_book: Option<Timestamp>,
    /// When the recorder lost its book, until the next image of it.
    lost_ns: Option<Timestamp>,
    /// When the last subscription's image was received. Messages stamped before
    /// it may be a backlog, whose age is not its delay.
    subscribed_ns: Timestamp,
    /// The messages counted, in the order received.
    books: Vec<Times>,
    trades: Vec<Times>,
}

impl Default for Delays {
    fn default() -> Self {
        Self {
            latest_book: None,
            lost_ns: Some(WINDOW_START),
            subscribed_ns: WINDOW_START,
            books: Vec::new(),
            trades: Vec::new(),
        }
    }
}

impl Delays {
    pub(crate) fn observe(&mut self, update: &MarketDataUpdate) {
        let received_ns = update.timestamp();
        let is_image = update.as_book_snapshot().is_some();
        if is_image && !update.is_known_book() {
            self.record_lost_book(received_ns);
            return;
        }
        let Some(venue_ns) = update.header.venue_timestamp_ns else {
            if is_image {
                self.record_subscription(received_ns);
            }
            return;
        };
        let times = Times {
            received_ns,
            venue_ns,
        };
        if update.as_trade_update().is_some() {
            self.record_trade(times);
        } else if is_image {
            self.record_image(times);
        } else {
            self.record_change(times);
        }
    }

    /// Notes the empty book a recorder writes once it loses its connection or
    /// a message.
    fn record_lost_book(&mut self, received_ns: Timestamp) {
        self.lost_ns.get_or_insert(received_ns);
    }

    /// Counts a message once, however many trades it carries.
    fn record_trade(&mut self, times: Times) {
        if times.venue_ns >= self.subscribed_ns {
            push_message(&mut self.trades, times);
        }
    }

    /// Counts a message once, however many levels it carries.
    fn record_change(&mut self, times: Times) {
        if self.lost_ns == Some(WINDOW_START) {
            // The window starts mid-subscription.
            self.lost_ns = None;
        }
        self.latest_book = self.latest_book.max(Some(times.venue_ns));
        if times.venue_ns >= self.subscribed_ns {
            push_message(&mut self.books, times);
        }
    }

    /// Counts a full book image unless it comes from subscribing: a venue may
    /// stamp that one with the book's last change, however long ago. An old one
    /// that repeats a venue time may be a recorder's own.
    fn record_image(&mut self, times: Times) {
        let repeats = self.latest_book >= Some(times.venue_ns);
        self.latest_book = self.latest_book.max(Some(times.venue_ns));
        if self.record_subscription(times.received_ns) || (repeats && times.delay_ns() >= OLD_NS) {
            return;
        }
        push_message(&mut self.books, times);
    }

    /// Whether an image received now is the first since the book was lost. If
    /// so, drops old trades received in between, which the venue may have resent.
    fn record_subscription(&mut self, received_ns: Timestamp) -> bool {
        let Some(lost_ns) = self.lost_ns.take() else {
            return false;
        };
        self.subscribed_ns = received_ns;
        let kept = (self.trades).partition_point(|trade| trade.received_ns < lost_ns);
        let recent = self.trades.split_off(kept);
        let live = (recent.into_iter())
            .filter(|trade| trade.venue_ns >= received_ns || trade.delay_ns() < OLD_NS);
        self.trades.extend(live);
        true
    }

    fn by_kind(&self) -> [(Kind, &[Times]); 2] {
        [(Kind::Book, &self.books), (Kind::Trade, &self.trades)]
    }

    /// A table by hour, then over the whole window.
    pub(crate) fn report(&self) -> Result<String> {
        ensure!(
            !(self.books.is_empty() && self.trades.is_empty()),
            "no messages with a venue time to measure, so the delay is unknown"
        );
        let mut out = format!(
            "{:<18}{:<7}{:>10}{:>10}{:>10}{:>10}{:>10}{:>10}\n",
            "hour (UTC)", "type", "messages", "min ms", "median", "p95", "p99", "max"
        );
        let mut hours: BTreeMap<(u64, Kind), Vec<i64>> = BTreeMap::new();
        let mut all: BTreeMap<Kind, Vec<i64>> = BTreeMap::new();
        for (kind, messages) in self.by_kind() {
            for message in messages {
                let hour = message.received_ns / NS_PER_HOUR;
                let delay = message.delay_ns();
                hours.entry((hour, kind)).or_default().push(delay);
                all.entry(kind).or_default().push(delay);
            }
        }
        for ((hour, kind), delays) in &mut hours {
            let start = DateTime::<Utc>::from_timestamp_nanos((hour * NS_PER_HOUR) as i64);
            let label = start.format("%Y-%m-%d %H:%M").to_string();
            writeln!(out, "{}", row(&label, *kind, delays))?;
        }
        for (kind, delays) in &mut all {
            writeln!(out, "{}", row("all", *kind, delays))?;
        }
        let early = all.values().flatten().filter(|&&delay| delay < 0).count();
        if early > 0 {
            writeln!(
                out,
                "warning: {early} messages arrived before the venue stamped them, so the \
                 recorder's clock was behind the venue's and every delay here is too short"
            )?;
        }
        for (kind, messages) in self.by_kind() {
            if in_whole_seconds(messages) {
                writeln!(
                    out,
                    "warning: the venue stamps {} messages in whole seconds, so their delays \
                     can read up to 1 s too long",
                    kind.name()
                )?;
            }
        }
        Ok(out)
    }

    /// Write `RecordedVenue` samples, one per second and leg: the book message
    /// with the median delay for responses, and the same delay for requests,
    /// which a recording cannot measure. Trades are left out: a venue can take
    /// longer to send them, so a second with more of them would look slower.
    pub(crate) fn write_latency_csv(&self, path: &Path) -> Result<()> {
        std::fs::write(path, self.latency_csv()?)
            .with_context(|| format!("failed to write {}", path.display()))
    }

    fn latency_csv(&self) -> Result<String> {
        ensure!(
            !self.books.is_empty(),
            "no book updates with a venue time, so there are no delays to replay"
        );
        ensure!(
            !in_whole_seconds(&self.books),
            "the venue stamps its book in whole seconds, which is too coarse to replay delays from"
        );
        let mut seconds: BTreeMap<u64, Vec<(i64, Timestamp)>> = BTreeMap::new();
        for book in &self.books {
            let second = book.received_ns / NS_PER_SECOND;
            seconds
                .entry(second)
                .or_default()
                .push((book.delay_ns(), book.received_ns));
        }
        let mut out = String::from("leg,departure_ns,latency_ns\n");
        for messages in seconds.values_mut() {
            messages.sort_unstable();
            let (delay, received_ns) = percentile(messages, 50);
            let delay = u64::try_from(delay).context(
                "messages arrived before the venue stamped them, so the recorder's clock was \
                 behind the venue's and these delays can't be replayed",
            )?;
            for leg in ["alo_submit", "non_alo_submit", "cancel"] {
                writeln!(out, "{leg},{received_ns},{delay}")?;
            }
            writeln!(
                out,
                "response,{},{delay}",
                received_ns.saturating_sub(delay)
            )?;
        }
        Ok(out)
    }
}

/// Adds a message unless it is the last one again, for its next level or trade.
fn push_message(messages: &mut Vec<Times>, times: Times) {
    if messages.last() != Some(&times) {
        messages.push(times);
    }
}

fn in_whole_seconds(messages: &[Times]) -> bool {
    let whole = |message: &Times| message.venue_ns.is_multiple_of(NS_PER_SECOND);
    !messages.is_empty() && messages.iter().all(whole)
}

fn row(label: &str, kind: Kind, delays: &mut [i64]) -> String {
    delays.sort_unstable();
    let mut row = format!("{label:<18}{:<7}{:>10}", kind.name(), delays.len());
    for percent in [0, 50, 95, 99, 100] {
        let ms = percentile(delays, percent) as f64 / 1e6;
        row.push_str(&format!("{ms:>10.2}"));
    }
    row
}

/// The nearest-rank percentile of `sorted`, which must not be empty.
fn percentile<T: Copy>(sorted: &[T], percent: usize) -> T {
    sorted[(sorted.len() * percent).div_ceil(100).max(1) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;
    const HOUR: u64 = 500_000 * NS_PER_HOUR;

    const IMAGE: bool = true;
    const UPDATE: bool = false;
    /// In place of a delay, for the empty book a recorder writes.
    const LOST: i64 = i64::MIN;

    fn delays(messages: &[(Kind, bool, u64, i64)]) -> Delays {
        let mut delays = Delays::default();
        for &(kind, is_image, received_ms, delay_ms) in messages {
            let received = HOUR + received_ms * MS;
            if delay_ms == LOST {
                delays.record_lost_book(received);
                continue;
            }
            let venue = received as i64 - delay_ms * MS as i64;
            let times = Times {
                received_ns: received,
                venue_ns: venue as u64,
            };
            match (kind, is_image) {
                (Kind::Trade, _) => delays.record_trade(times),
                (Kind::Book, IMAGE) => delays.record_image(times),
                (Kind::Book, UPDATE) => delays.record_change(times),
            }
        }
        delays
    }

    /// The delays counted, in ms.
    fn ms(messages: &[Times]) -> Vec<i64> {
        let delays = messages.iter().map(|message| message.delay_ns());
        delays.map(|delay| delay / MS as i64).collect()
    }

    #[test]
    fn each_message_counts_once() {
        let delays = delays(&[
            // The first image only sets where to start.
            (Kind::Book, IMAGE, 0, 5_000),
            // Two levels of one message.
            (Kind::Book, UPDATE, 1_000, 80),
            (Kind::Book, UPDATE, 1_000, 80),
            // Trades can arrive out of order, or share a venue time.
            (Kind::Trade, UPDATE, 5_000, 50),
            (Kind::Trade, UPDATE, 5_001, 90),
            (Kind::Trade, UPDATE, 5_002, 91),
            // The recorder's own image of that book, then one of an older one.
            (Kind::Book, IMAGE, 60_000, 59_080),
            (Kind::Book, IMAGE, 60_001, 59_500),
            (Kind::Book, UPDATE, 3_600_000, 100),
        ]);
        assert_eq!(ms(&delays.books), [80, 100]);
        assert_eq!(ms(&delays.trades), [50, 90, 91]);
        // Two hours of the book and one of trades, each kind's total, and titles.
        assert_eq!(delays.report().unwrap().lines().count(), 6);
    }

    #[test]
    fn subscribing_counts_neither_the_image_nor_a_backlog() {
        let delays = delays(&[
            // A trade and changes from before subscribing, around the image.
            (Kind::Trade, UPDATE, 0, 1_900),
            (Kind::Book, IMAGE, 5, 8_500),
            (Kind::Book, UPDATE, 5, 8_400),
            (Kind::Book, UPDATE, 6, 1_000),
            (Kind::Book, UPDATE, 1_000, 10),
            (Kind::Trade, UPDATE, 1_020, 30),
            (Kind::Book, IMAGE, 1_050, LOST),
            // Cut off for a minute. Trades are resent before and after the
            // image, which has the time of the book's last change.
            (Kind::Trade, UPDATE, 61_000, 50_000),
            (Kind::Trade, UPDATE, 61_000, 20_000),
            (Kind::Book, IMAGE, 61_010, 15_000),
            (Kind::Trade, UPDATE, 61_020, 40_000),
            (Kind::Trade, UPDATE, 61_100, 35),
            (Kind::Book, UPDATE, 61_200, 12),
        ]);
        assert_eq!(ms(&delays.books), [10, 12]);
        assert_eq!(ms(&delays.trades), [30, 35]);
    }

    #[test]
    fn a_quick_reconnect_counts_no_old_trades() {
        let delays = delays(&[
            (Kind::Book, UPDATE, 60_000, 80),
            (Kind::Book, IMAGE, 60_100, LOST),
            (Kind::Trade, UPDATE, 60_550, 40_000),
            (Kind::Book, IMAGE, 60_600, 90),
            (Kind::Trade, UPDATE, 60_610, 50_000),
            (Kind::Trade, UPDATE, 60_700, 70),
        ]);
        assert_eq!(ms(&delays.books), [80]);
        assert_eq!(ms(&delays.trades), [70]);
    }

    #[test]
    fn a_stall_without_a_lost_connection_counts() {
        let delays = delays(&[
            (Kind::Book, UPDATE, 1_000, 300),
            (Kind::Trade, UPDATE, 3_999, 2_400),
            (Kind::Book, IMAGE, 4_000, 2_500),
            (Kind::Book, UPDATE, 4_000, 2_000),
            (Kind::Trade, UPDATE, 4_001, 1_500),
        ]);
        assert_eq!(ms(&delays.books), [300, 2_500, 2_000]);
        assert_eq!(ms(&delays.trades), [2_400, 1_500]);
    }

    #[test]
    fn images_count_with_changes_or_alone() {
        let delays = delays(&[
            // Trades are live where the window starts mid-subscription.
            (Kind::Trade, UPDATE, 0, 340),
            (Kind::Book, IMAGE, 100, 400),
            (Kind::Book, IMAGE, 3_000, 380),
            (Kind::Trade, UPDATE, 5_000, 350),
            (Kind::Book, IMAGE, 5_010, 410),
            (Kind::Book, UPDATE, 6_000, 300),
            // The same book on another subscription, with the same venue time.
            (Kind::Book, IMAGE, 6_100, 400),
        ]);
        assert_eq!(ms(&delays.books), [380, 410, 300, 400]);
        assert_eq!(ms(&delays.trades), [340, 350]);
    }

    #[test]
    fn a_recorders_empty_book_marks_a_lost_connection() {
        let instrument = "LIGHTER.BTCUSDCP";
        let image = |received_ms: u64, bids: &[monte_feed::FeedBookLevel]| {
            let received = HOUR + received_ms * MS;
            let none: [monte_feed::FeedBookLevel; 0] = [];
            MarketDataUpdate::book_snapshot(monte_feed::BookSnapshot::new(
                received,
                instrument,
                bids.iter().cloned(),
                none,
            ))
        };
        let bid = monte_feed::FeedBookLevel::aggregate(1.0, 1.0);
        let mut delays = Delays::default();
        // A recorder's image of its book has no venue time.
        delays.observe(&image(0, std::slice::from_ref(&bid)));
        assert_eq!(delays.lost_ns, None);
        delays.observe(&image(1_000, &[]));
        assert_eq!(delays.lost_ns, Some(HOUR + 1_000 * MS));
        let mut venue = image(9_000, std::slice::from_ref(&bid));
        venue.header.venue_timestamp_ns = Some(HOUR + 2_000 * MS);
        delays.observe(&venue);
        assert_eq!((delays.lost_ns, delays.books.len()), (None, 0));
        assert_eq!(delays.subscribed_ns, HOUR + 9_000 * MS);
    }

    #[test]
    fn venue_times_in_whole_seconds_are_reported_and_not_replayed() {
        let coarse = delays(&[
            (Kind::Book, UPDATE, 1_020, 20),
            (Kind::Book, UPDATE, 2_900, 900),
        ]);
        let report = coarse.report().unwrap();
        assert!(
            report.contains("book messages in whole seconds"),
            "{report}"
        );
        let error = coarse.latency_csv().unwrap_err().to_string();
        assert!(error.contains("whole seconds"), "{error}");
    }

    #[test]
    fn the_report_gives_nearest_rank_percentiles() {
        let messages: Vec<_> = (1..=100)
            .map(|index| (Kind::Book, UPDATE, 1_000 * index, index as i64))
            .collect();
        let report = delays(&messages).report().unwrap();
        let all: Vec<_> = report.lines().last().unwrap().split_whitespace().collect();
        assert_eq!(
            all,
            [
                "all", "book", "100", "1.00", "50.00", "95.00", "99.00", "100.00"
            ]
        );
        assert!(Delays::default().report().is_err());
    }

    #[test]
    fn latency_samples_are_the_book_message_with_the_median_delay_of_each_second() {
        let delays = delays(&[
            (Kind::Book, UPDATE, 2_200, 80),
            (Kind::Book, UPDATE, 2_300, 90),
            (Kind::Book, UPDATE, 2_600, 200),
            // Trades do not count, even in a second without the book.
            (Kind::Trade, UPDATE, 2_700, 300),
            (Kind::Trade, UPDATE, 2_800, 301),
            (Kind::Trade, UPDATE, 2_900, 302),
            (Kind::Trade, UPDATE, 3_500, 303),
        ]);
        // When it was really received, so a run shorter than a second has it.
        let at = HOUR + 2_300 * MS;
        assert_eq!(
            delays.latency_csv().unwrap(),
            format!(
                "leg,departure_ns,latency_ns\nalo_submit,{at},90000000\n\
                 non_alo_submit,{at},90000000\ncancel,{at},90000000\n\
                 response,{},90000000\n",
                at - 90 * MS
            )
        );
    }

    #[test]
    fn a_clock_behind_the_venue_is_reported_and_not_replayed() {
        let messages = [(Kind::Book, UPDATE, 2_000, -5)];
        assert!(delays(&messages).latency_csv().is_err());
        let report = delays(&messages).report().unwrap();
        assert!(report.contains("warning: 1 messages"), "{report}");
    }
}
