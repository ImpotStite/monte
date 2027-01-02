//! The log events people alert on, in one place.
//!
//! Each function logs one event. Its `event` name and its field names are what
//! alerts match, so keep them when rewording a message. Messages leave the data
//! to the fields, because text logs print both. The recorder setup guide lists
//! them all under "Log Events".
//!
//! Events about one venue take it as an argument, lowercase, such as `okx`: a
//! program that embeds several recorders has nothing else to tell them apart.

use std::fmt::{Arguments, Display};
use std::path::Path;
use std::time::Duration;
use tracing::{error, info, warn};

/// An enum logged as a fixed string, so that alerts can match it exactly.
macro_rules! logged_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$doc:meta])* $variant:ident = $text:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub(crate) enum $name { $($(#[$doc])* $variant,)+ }

        impl $name {
            #[cfg(test)]
            const ALL: &[Self] = &[$(Self::$variant,)+];

            pub(crate) const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text,)+ }
            }
        }
    };
}

logged_enum! {
    /// Why a book was discarded, other than a gap.
    LostReason {
        ChecksumMismatch = "checksum_mismatch",
        Crossed = "crossed",
        EmptySide = "empty_side",
        /// A level's size would go below zero.
        InvalidLevel = "invalid_level",
        MissingSequence = "missing_sequence",
        /// The venue's sequence numbers went backwards.
        SequenceRestarted = "sequence_restarted",
        EpochChanged = "epoch_changed",
        /// The market moved past every level a depth-limited stream sent.
        OutOfRange = "out_of_range",
        /// A later snapshot disagrees with the book.
        ImageMismatch = "image_mismatch",
    }
}

logged_enum! {
    /// What a restart would apply.
    RestartSetting {
        /// The URL, depth, or channels of a venue connection.
        Connection = "connection",
        /// More markets than one connection may carry.
        MarketLimit = "market_limit",
    }
}

/// Logs what happens to one connection a recorder keeps open.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ConnectionLog<'a> {
    venue: &'a str,
    /// Which one, where a recorder replaces one of several alone.
    name: Option<&'a str>,
    /// Whose, where each category of markets has its own.
    category: Option<&'a str>,
    /// Whose, where each market has its own.
    symbol: Option<&'a str>,
}

/// The reconnect that follows a lost connection or a failed attempt.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Retry {
    pub delay: Duration,
    /// Reconnects in a row, this one included, and how many may be made.
    pub attempt: Option<(u32, u32)>,
}

impl<'a> ConnectionLog<'a> {
    pub(crate) const fn new(venue: &'a str) -> Self {
        Self {
            venue,
            name: None,
            category: None,
            symbol: None,
        }
    }

    pub(crate) const fn named(venue: &'a str, name: &'a str) -> Self {
        Self {
            venue,
            name: Some(name),
            category: None,
            symbol: None,
        }
    }

    pub(crate) const fn for_category(venue: &'a str, category: &'a str) -> Self {
        Self {
            venue,
            name: None,
            category: Some(category),
            symbol: None,
        }
    }

    pub(crate) const fn for_market(venue: &'a str, symbol: &'a str) -> Self {
        Self {
            venue,
            name: None,
            category: None,
            symbol: Some(symbol),
        }
    }

    /// An open connection was lost.
    pub(crate) fn dropped(self, cause: &dyn Display, retry: Retry) {
        warn!(
            event = "market_data.feed.dropped",
            venue = self.venue,
            connection = self.name,
            category = self.category,
            symbol = self.symbol,
            error = format_args!("{cause:#}"),
            retry_ms = retry.delay.as_millis() as u64,
            attempt = retry.attempt.map(|(attempt, _)| attempt),
            attempt_limit = retry.attempt.map(|(_, limit)| limit),
            "connection lost; reconnecting"
        );
    }

    /// An attempt to replace a lost connection failed.
    pub(crate) fn reconnect_failed(self, cause: &dyn Display, retry: Retry) {
        warn!(
            event = "market_data.feed.reconnect_failed",
            venue = self.venue,
            connection = self.name,
            category = self.category,
            symbol = self.symbol,
            error = format_args!("{cause:#}"),
            retry_ms = retry.delay.as_millis() as u64,
            attempt = retry.attempt.map(|(attempt, _)| attempt),
            attempt_limit = retry.attempt.map(|(_, limit)| limit),
            "reconnect failed; retrying"
        );
    }

    /// A lost connection was replaced.
    pub(crate) fn restored(self) {
        info!(
            event = "market_data.feed.restored",
            venue = self.venue,
            connection = self.name,
            category = self.category,
            symbol = self.symbol,
            "reconnected"
        );
    }
}

/// A book update that does not follow the one before it, so the book is unusable
/// until a new snapshot.
#[derive(Default)]
pub(crate) struct BookGap<'a> {
    pub venue: &'a str,
    pub category: Option<&'a str>,
    /// None when the venue numbers a whole connection, so that a gap costs
    /// every book on it.
    pub symbol: Option<&'a str>,
    /// The venue's name for the book stream, where a market has several.
    pub channel: Option<&'a str>,
    /// The sequence number that should have come, if known, and the one that
    /// did, both as the venue counts them.
    pub expected: Option<i64>,
    pub got: Option<i64>,
    /// Gaps in a row on this market, where the recorder stops after too many.
    pub gaps_in_a_row: Option<u32>,
    /// Gaps not logged since the last one that was, where logging is limited.
    pub unreported: Option<u64>,
}

impl BookGap<'_> {
    pub(crate) fn log(self) {
        warn!(
            event = "market_data.book.gap",
            venue = self.venue,
            category = self.category,
            symbol = self.symbol,
            channel = self.channel,
            expected = self.expected,
            got = self.got,
            gaps_in_a_row = self.gaps_in_a_row,
            unreported = self.unreported,
            "missed a book update; waiting for a new snapshot"
        );
    }
}

/// Why a recorder discards a market's book, where it may be more than a gap.
#[derive(Debug, PartialEq)]
pub(crate) struct BookLoss {
    cause: LossCause,
    /// Also for the error that stops the recorder after too many in a row.
    pub detail: String,
}

#[derive(Debug, PartialEq)]
enum LossCause {
    Gap { expected: i64, got: Option<i64> },
    Other(LostReason),
}

impl BookLoss {
    pub(crate) const fn gap(expected: i64, got: Option<i64>, detail: String) -> Self {
        Self {
            cause: LossCause::Gap { expected, got },
            detail,
        }
    }

    /// The book cannot be trusted, though no update is known to be missing.
    pub(crate) fn other(reason: LostReason, detail: impl Into<String>) -> Self {
        Self {
            cause: LossCause::Other(reason),
            detail: detail.into(),
        }
    }

    /// `in_a_row` counts losses of either kind, this one included, where the
    /// recorder stops after too many.
    pub(crate) fn log(
        &self,
        venue: &str,
        category: Option<&str>,
        symbol: &str,
        in_a_row: Option<u32>,
    ) {
        match self.cause {
            LossCause::Gap { expected, got } => BookGap {
                venue,
                category,
                symbol: Some(symbol),
                expected: Some(expected),
                got,
                gaps_in_a_row: in_a_row,
                ..BookGap::default()
            }
            .log(),
            LossCause::Other(reason) => BookLost {
                venue,
                category,
                symbol: Some(symbol),
                reason,
                detail: &self.detail,
                gaps_in_a_row: in_a_row,
            }
            .log(),
        }
    }
}

/// A book discarded though no update is known to be missing.
pub(crate) struct BookLost<'a> {
    pub venue: &'a str,
    pub category: Option<&'a str>,
    /// None when every book on the connection was.
    pub symbol: Option<&'a str>,
    pub reason: LostReason,
    pub detail: &'a str,
    /// As in [`BookGap`].
    pub gaps_in_a_row: Option<u32>,
}

impl BookLost<'_> {
    pub(crate) fn log(self) {
        warn!(
            event = "market_data.book.lost",
            venue = self.venue,
            category = self.category,
            symbol = self.symbol,
            reason = self.reason.as_str(),
            detail = self.detail,
            gaps_in_a_row = self.gaps_in_a_row,
            "discarded the book; waiting for a new snapshot"
        );
    }
}

/// A market newly listed in the config is being recorded.
pub(crate) fn market_added(venue: &str, category: Option<&str>, symbol: &str) {
    info!(
        event = "market_data.market.added",
        venue, category, symbol, "added a market"
    );
}

/// A setting changed in a way only a restart applies, so the config was not
/// reloaded. `detail` says which, as closely as the recorder knows.
pub(crate) fn restart_required(venue: &str, setting: RestartSetting, detail: &str) {
    error!(
        event = "market_data.config.restart_required",
        venue,
        setting = setting.as_str(),
        detail,
        "config change needs a restart"
    );
}

/// The config file could not be checked for changes.
pub(crate) fn config_stat_failed(path: &Path, cause: &anyhow::Error) {
    warn!(
        event = "market_data.config.stat_failed",
        path = %path.display(),
        error = format_args!("{cause:#}"),
        "could not check the config file for changes"
    );
}

/// The config file changed, but could not be loaded.
pub(crate) fn config_refresh_failed(path: &Path, cause: &anyhow::Error) {
    error!(
        event = "market_data.config.refresh_failed",
        path = %path.display(),
        error = format_args!("{cause:#}"),
        "could not reload the config file"
    );
}

pub(crate) fn diagnostic_spool_failed(venue: &str, kind: &str, cause: &anyhow::Error) {
    error!(
        event = "market_data.diagnostic.spool_failed",
        venue,
        kind,
        error = format_args!("{cause:#}"),
        "could not spool a diagnostic"
    );
}

/// A live envelope the fast parser should have read took the slow path, leaving
/// it at byte `at` of `bytes`. `unreported` more did since the last report.
pub(crate) fn slow_parse(feed: &str, at: usize, bytes: usize, unreported: u64, context: &str) {
    warn!(
        event = "market_data.envelope.slow_parse",
        feed,
        at,
        bytes,
        unreported,
        context,
        "live envelope left the fast parser; parsed it slowly"
    );
}

/// Live publishing over NATS is off until a restart.
pub(crate) fn publish_disabled(cause: Arguments<'_>) {
    error!(
        event = "market_data.publish.disabled",
        error = cause,
        "live publishing over NATS is disabled"
    );
}

/// This recorder's direct socket is off until a restart. NATS is unaffected.
pub(crate) fn publish_direct_disabled(cause: &dyn Display) {
    error!(
        event = "market_data.publish.direct_disabled",
        error = format_args!("{cause:#}"),
        "direct market data is disabled"
    );
}

pub(crate) fn publish_serialize_failed(cause: &dyn Display) {
    error!(
        event = "market_data.publish.serialize_failed",
        error = %cause,
        "could not serialize a live envelope"
    );
}

pub(crate) fn publish_connect_failed(cause: &dyn Display) {
    warn!(
        event = "market_data.publish.connect_failed",
        error = %cause,
        "could not connect to NATS"
    );
}

pub(crate) fn publish_connection_dropped(cause: &dyn Display) {
    warn!(
        event = "market_data.publish.connection_dropped",
        error = %cause,
        "NATS connection lost"
    );
}

pub(crate) fn publish_failed(cause: &dyn Display) {
    warn!(
        event = "market_data.publish.failed",
        error = %cause,
        "could not publish to NATS"
    );
}

/// Live messages were not published. `dropped` counts all since the start.
pub(crate) fn publish_dropped(dropped: u64) {
    warn!(
        event = "market_data.publish.dropped",
        dropped, "live messages were not published to NATS"
    );
}

#[cfg(test)]
pub(crate) mod recording {
    use std::collections::BTreeMap;
    use std::fmt::Debug;
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field, Visit};
    use tracing::subscriber::DefaultGuard;
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

    /// An event's fields as text, its level among them as `level`.
    pub(crate) type Fields = BTreeMap<&'static str, String>;

    /// The events this thread logs while it lives.
    pub(crate) struct Recording {
        events: Arc<Mutex<Vec<Fields>>>,
        _guard: DefaultGuard,
    }

    impl Recording {
        pub(crate) fn start() -> Self {
            let events = Arc::<Mutex<Vec<Fields>>>::default();
            let subscriber = tracing_subscriber::registry().with(Recorder(Arc::clone(&events)));
            let _guard = tracing::subscriber::set_default(subscriber);
            Self { events, _guard }
        }

        /// The events since the last call.
        pub(crate) fn take(&self) -> Vec<Fields> {
            std::mem::take(&mut self.events.lock().unwrap())
        }
    }

    struct Recorder(Arc<Mutex<Vec<Fields>>>);

    impl<S: tracing::Subscriber> Layer<S> for Recorder {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            let mut fields = Visitor(Fields::new());
            event.record(&mut fields);
            fields
                .0
                .insert("level", event.metadata().level().to_string());
            self.0.lock().unwrap().push(fields.0);
        }
    }

    struct Visitor(Fields);

    impl Visit for Visitor {
        fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
            self.0.insert(field.name(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name(), value.to_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::recording::Recording;
    use super::*;
    use std::collections::BTreeSet;

    /// Every event's level, name, and fields: what alerts match, and what the
    /// recorder setup guide must list.
    #[test]
    fn names_and_fields_are_stable_and_documented() {
        let recording = Recording::start();
        let cause = anyhow::anyhow!("inner").context("outer");
        let retry = Retry {
            delay: Duration::from_millis(250),
            attempt: Some((1, 10)),
        };
        let connection = ConnectionLog {
            venue: "coinbase",
            name: Some("exchange"),
            category: Some("spot"),
            symbol: Some("BTC-USD"),
        };
        connection.dropped(&cause, retry);
        connection.reconnect_failed(&cause, retry);
        connection.restored();
        BookGap {
            venue: "okx",
            category: Some("swap"),
            symbol: Some("BTC-USDT-SWAP"),
            channel: Some("books"),
            expected: Some(5),
            got: Some(7),
            gaps_in_a_row: Some(1),
            unreported: Some(0),
        }
        .log();
        BookLoss::other(LostReason::Crossed, "crossed book").log(
            "travix",
            Some("perp"),
            "BTC-USD",
            Some(1),
        );
        market_added("okx", Some("swap"), "BTC-USDT-SWAP");
        restart_required("okx", RestartSetting::Connection, "websocket URL");
        config_stat_failed(Path::new("a.json"), &cause);
        config_refresh_failed(Path::new("a.json"), &cause);
        diagnostic_spool_failed("kuru2", "gap", &cause);
        slow_parse("OKX.BTCUSDTP", 3, 100, 2, "{}");
        publish_disabled(format_args!("no thread"));
        publish_direct_disabled(&cause);
        publish_serialize_failed(&"bad");
        publish_connect_failed(&"refused");
        publish_connection_dropped(&"closed");
        publish_failed(&"closed");
        publish_dropped(8);

        let events = recording.take();
        let gap = &events[3];
        assert_eq!((&*gap["expected"], &*gap["got"]), ("5", "7"));
        assert_eq!(events[0]["error"], "outer: inner");

        let guide = include_str!("../../../docs/operations/recorder-setup/README.md");
        let logged: BTreeSet<String> = events
            .iter()
            .map(|event| {
                let fields: Vec<_> = event
                    .keys()
                    .filter(|name| !["event", "level", "message"].contains(name))
                    .map(|name| format!("`{name}`"))
                    .collect();
                let (name, level) = (&event["event"], &event["level"]);
                format!("| `{name}` | {level} | {} |", fields.join(", "))
            })
            .collect();
        assert_eq!(logged.len(), events.len(), "each event has its own name");
        let listed: BTreeSet<String> = guide
            .lines()
            .filter(|line| line.starts_with("| `market_data."))
            .map(|line| line.rsplitn(3, '|').nth(2).unwrap().to_owned() + "|")
            .collect();
        assert_eq!(logged, listed);
    }

    /// The guide lists exactly the values each enum field can have.
    #[test]
    fn field_values_are_documented() {
        let guide = include_str!("../../../docs/operations/recorder-setup/README.md");
        let listed = |field: &str| -> Vec<&str> {
            let start = format!("| `{field}` | `");
            guide
                .lines()
                .filter_map(|line| line.strip_prefix(&start)?.split('`').next())
                .collect()
        };
        let reasons: Vec<_> = LostReason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(listed("reason"), reasons);
        let settings: Vec<_> = RestartSetting::ALL.iter().map(|s| s.as_str()).collect();
        assert_eq!(listed("setting"), settings);
    }

    /// A lost book is a gap only when a sequence number shows one.
    #[test]
    fn a_lost_book_is_a_gap_only_when_updates_are_missing() {
        let recording = Recording::start();
        BookLoss::gap(5, Some(7), "expected 5, got 7".into()).log(
            "gate",
            None,
            "BTC_USDT",
            Some(2),
        );
        BookLoss::other(LostReason::Crossed, "crossed book").log(
            "travix",
            None,
            "BTC-USD",
            Some(1),
        );
        let events = recording.take();
        assert_eq!(events[0]["event"], "market_data.book.gap");
        assert_eq!((&*events[0]["expected"], &*events[0]["got"]), ("5", "7"));
        assert_eq!(events[0]["gaps_in_a_row"], "2");
        assert_eq!(events[1]["event"], "market_data.book.lost");
        assert_eq!(events[1]["reason"], "crossed");
        assert_eq!(events[1]["detail"], "crossed book");
    }

    /// What is not known is left out, not logged as empty.
    #[test]
    fn leaves_out_unknown_fields() {
        let recording = Recording::start();
        market_added("lighter", None, "BTC");
        let retry = Retry {
            delay: Duration::from_secs(1),
            attempt: None,
        };
        ConnectionLog::new("okx").dropped(&"closed", retry);
        let events = recording.take();
        assert!(!events[0].contains_key("category"));
        for name in [
            "connection",
            "category",
            "symbol",
            "attempt",
            "attempt_limit",
        ] {
            assert!(!events[1].contains_key(name), "{name}");
        }
        assert_eq!(events[1]["retry_ms"], "1000");
    }
}
