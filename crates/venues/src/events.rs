//! The log events a strategy process logs that people alert on, in one place.
//!
//! Each function logs one event. Its `event` name and its field names are what
//! alerts match, so keep them when rewording a message. Messages leave the data
//! to the fields, because text logs print both. The live strategies guide lists
//! them all under "Log Events". Recorders have their own, under `market_data.`.
//!
//! Anything logged while running one strategy belongs here, in every execution
//! mode that runs one. Offline simulation logs none of these.
//!
//! Every event, each under `strategy.` (a test keeps this complete):
//!
//! ```text
//! ├── process                the strategy process itself
//! │   ├── fatal_error        ERROR  cancelling orders, then exiting
//! │   ├── stopping           INFO   cancelling orders before it exits
//! │   └── failed             ERROR  exiting on an error
//! ├── connection             order entry's connection to the venue
//! │   ├── dropped            WARN   lost; one per outage
//! │   ├── reconnect_failed   WARN   an attempt to replace it failed
//! │   ├── recovery_failed    WARN   a step of settling orders failed
//! │   ├── restored           INFO   replaced, with every order settled
//! │   └── rotate_failed      WARN   a planned renewal failed
//! ├── order
//! │   ├── left_resting       ERROR  may be open with nothing managing it
//! │   ├── cancel_refused     ERROR  the venue keeps refusing; stopping
//! │   ├── cancel_failed      WARN   a cancel at shutdown failed
//! │   └── state_unknown      WARN   could not learn what became of it
//! ├── fill
//! │   ├── missing            ERROR  never arrived; stopping
//! │   ├── discarded          ERROR  arrived but was not counted
//! │   └── reversed           WARN   the venue cancelled the trade
//! ├── position
//! │   ├── unconfirmed        ERROR  exited unsure of the last fills
//! │   ├── mismatch           WARN   ours differs from the venue's
//! │   └── check_failed       WARN   could not be compared
//! ├── dead_man_switch        the venue's cancel if we go silent
//! │   ├── off                WARN   orders would outlive this process
//! │   ├── refresh_failed     WARN   could not postpone it; retrying
//! │   └── left_armed         WARN   still on after exit
//! ├── accounting
//! │   ├── funding_skipped    WARN   a payment was not counted
//! │   └── fee_estimated      WARN   the venue gave no usable fee
//! └── market_data            what the strategy receives
//!     ├── lost               WARN   unusable, for a `DataLostReason`
//!     └── parse_failed       WARN   a message could not be read
//! ```

use std::fmt::Display;
use std::time::Duration;
use tracing::{error, info, warn};

/// A venue as events name it: as recorders do, such as `kraken_futures`.
fn venue_name(venue: &str) -> String {
    let name = venue.to_ascii_lowercase().replace(' ', "_");
    match name.as_str() {
        "afperps" | "aftermathperps" => "aftermath_perps".to_owned(),
        "pendlelob" => "pendle_lob".to_owned(),
        _ => name,
    }
}

/// Why a strategy cannot use a feed's data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataLostReason {
    /// Nothing arrived for too long, or what arrived was too old.
    Stale,
    /// Messages were missed.
    Gap,
    /// A recorder restarted, and its new book has not arrived.
    Restarted,
    /// The direct connection to a recorder was lost.
    RecorderLost,
    /// A recorder cannot be connected to directly.
    RecorderUnavailable,
    /// Connected to a recorder, which has sent nothing for a market.
    NothingReceived,
    /// Too far behind to trust, in `--live-sim`.
    Backlog,
}

impl DataLostReason {
    #[cfg(test)]
    const ALL: &[Self] = &[
        Self::Stale,
        Self::Gap,
        Self::Restarted,
        Self::RecorderLost,
        Self::RecorderUnavailable,
        Self::NothingReceived,
        Self::Backlog,
    ];

    const fn as_str(self) -> &'static str {
        match self {
            Self::Stale => "stale",
            Self::Gap => "gap",
            Self::Restarted => "restarted",
            Self::RecorderLost => "recorder_lost",
            Self::RecorderUnavailable => "recorder_unavailable",
            Self::NothingReceived => "nothing_received",
            Self::Backlog => "backlog",
        }
    }
}

/// What a retried request is for, which decides the event its failure logs.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Attempt<'a> {
    /// Replacing this venue's lost connection.
    Reconnect(&'a str),
    /// A named step of settling this venue's orders afterwards.
    Recover(&'a str, &'a str),
}

impl Attempt<'_> {
    pub(crate) fn failed(self, cause: impl Display) {
        match self {
            Self::Reconnect(venue) => connection_reconnect_failed(venue, cause),
            Self::Recover(venue, step) => connection_recovery_failed(venue, step, cause),
        }
    }
}

/// Why a session's final sweep could not vouch for the account.
#[derive(Debug)]
pub(crate) enum UncleanShutdown {
    /// Orders may still be open.
    OrdersResting(String),
    /// No orders are open, but their last fills could not be confirmed.
    FillsUnconfirmed(String),
}

impl UncleanShutdown {
    pub(crate) fn log(&self, venue: &str) {
        match self {
            Self::OrdersResting(cause) => order_left_resting(venue, cause),
            Self::FillsUnconfirmed(cause) => position_unconfirmed(venue, cause),
        }
    }
}

impl From<String> for UncleanShutdown {
    fn from(cause: String) -> Self {
        Self::OrdersResting(cause)
    }
}

impl Display for UncleanShutdown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::OrdersResting(cause) | Self::FillsUnconfirmed(cause)) = self;
        f.write_str(cause)
    }
}

pub fn process_fatal_error(reason: &str, cause: impl Display) {
    error!(
        event = "strategy.process.fatal_error",
        reason,
        error = %cause,
        "fatal error; attempting graceful shutdown"
    );
}

pub fn process_stopping(reason: &str, grace: Duration) {
    info!(
        event = "strategy.process.stopping",
        reason,
        grace_seconds = grace.as_secs(),
        "graceful shutdown requested; canceling open orders"
    );
}

pub fn process_failed(cause: impl Display) {
    error!(
        event = "strategy.process.failed",
        error = %cause,
        "strategy process failed"
    );
}

/// Log once per outage; later failures to replace it are
/// [`connection_reconnect_failed`].
pub(crate) fn connection_dropped(venue: &str, cause: impl Display) {
    log_dropped(venue, None, cause);
}

/// [`connection_dropped`], for a venue that says how many orders it has to
/// settle.
pub(crate) fn connection_dropped_with(venue: &str, open_orders: usize, cause: impl Display) {
    log_dropped(venue, Some(open_orders), cause);
}

fn log_dropped(venue: &str, open_orders: Option<usize>, cause: impl Display) {
    warn!(
        event = "strategy.connection.dropped",
        venue = venue_name(venue),
        open_orders,
        error = %cause,
        "order entry connection lost; recovering"
    );
}

pub(crate) fn connection_reconnect_failed(venue: &str, cause: impl Display) {
    warn!(
        event = "strategy.connection.reconnect_failed",
        venue = venue_name(venue),
        error = %cause,
        "order entry reconnect failed"
    );
}

/// `step` is what recovery was doing, in a few fixed words.
pub(crate) fn connection_recovery_failed(venue: &str, step: &str, cause: impl Display) {
    warn!(
        event = "strategy.connection.recovery_failed",
        venue = venue_name(venue),
        step,
        error = %cause,
        "order entry recovery step failed"
    );
}

pub(crate) fn connection_restored(venue: &str) {
    log_restored(venue, None, None);
}

/// [`connection_restored`], for a venue that says how long the outage was and
/// the position it confirmed.
pub(crate) fn connection_restored_at(venue: &str, outage: Duration, position: &str) {
    log_restored(venue, Some(outage), Some(position));
}

fn log_restored(venue: &str, outage: Option<Duration>, position: Option<&str>) {
    info!(
        event = "strategy.connection.restored",
        venue = venue_name(venue),
        outage_seconds = outage.map(|outage| outage.as_secs_f64()),
        position,
        "order entry connection restored"
    );
}

pub(crate) fn connection_rotate_failed(venue: &str, cause: impl Display) {
    warn!(
        event = "strategy.connection.rotate_failed",
        venue = venue_name(venue),
        error = %cause,
        "could not renew the order entry connection or its key; retrying"
    );
}

/// Log when the last attempt to cancel failed, or was never confirmed, so
/// nothing will try again.
pub(crate) fn order_left_resting(venue: &str, cause: impl Display) {
    error!(
        event = "strategy.order.left_resting",
        venue = venue_name(venue),
        error = %cause,
        "orders may still rest with nothing managing them; check the account by hand"
    );
}

pub fn order_cancel_refused(order_id: impl Display, rejects: u32) {
    error!(
        event = "strategy.order.cancel_refused",
        order_id = %order_id,
        rejects,
        "venue keeps refusing to cancel an order; stopping"
    );
}

/// Log when something still tries again, or sweeps, after this.
pub fn order_cancel_failed(venue: Option<&str>, order_id: Option<&str>, cause: impl Display) {
    warn!(
        event = "strategy.order.cancel_failed",
        venue = venue.map(venue_name),
        order_id,
        error = %cause,
        "could not cancel at shutdown"
    );
}

pub(crate) fn order_state_unknown(venue: &str, detail: impl Display) {
    warn!(
        event = "strategy.order.state_unknown",
        venue = venue_name(venue),
        detail = %detail,
        "order state unknown"
    );
}

pub fn fill_missing(order_id: impl Display, waited: Duration) {
    error!(
        event = "strategy.fill.missing",
        order_id = %order_id,
        waited_seconds = waited.as_secs(),
        "venue says an order filled, but its fill has not arrived; stopping"
    );
}

pub fn fill_discarded(venue: &str, detail: impl Display) {
    error!(
        event = "strategy.fill.discarded",
        venue = venue_name(venue),
        detail = %detail,
        "discarded a fill; the position may be wrong"
    );
}

pub fn fill_reversed(order_id: impl Display, fill_id: &str) {
    warn!(
        event = "strategy.fill.reversed",
        order_id = %order_id,
        fill_id,
        "venue cancelled a trade; taking its fill back"
    );
}

/// Log when shutdown left no orders open but could not confirm their last
/// fills. If orders may be open, log [`order_left_resting`] instead.
pub(crate) fn position_unconfirmed(venue: &str, cause: impl Display) {
    error!(
        event = "strategy.position.unconfirmed",
        venue = venue_name(venue),
        error = %cause,
        "no orders rest, but their last fills are unconfirmed; check the position by hand"
    );
}

pub fn position_mismatch(venue: &str, detail: impl Display) {
    warn!(
        event = "strategy.position.mismatch",
        venue = venue_name(venue),
        detail = %detail,
        "position or orders differ from the venue's; re-checking"
    );
}

pub fn position_check_failed(venue: &str, cause: impl Display) {
    warn!(
        event = "strategy.position.check_failed",
        venue = venue_name(venue),
        error = %cause,
        "could not check the position against the venue"
    );
}

pub fn dead_man_switch_off(venue: &str, detail: impl Display) {
    warn!(
        event = "strategy.dead_man_switch.off",
        venue = venue_name(venue),
        detail = %detail,
        "dead-man switch is off; orders can outlive the process"
    );
}

pub(crate) fn dead_man_switch_refresh_failed(venue: &str, cause: impl Display) {
    warn!(
        event = "strategy.dead_man_switch.refresh_failed",
        venue = venue_name(venue),
        error = %cause,
        "dead-man switch refresh failed; retrying"
    );
}

pub(crate) fn dead_man_switch_left_armed(venue: &str, cause: impl Display) {
    warn!(
        event = "strategy.dead_man_switch.left_armed",
        venue = venue_name(venue),
        error = %cause,
        "dead-man switch left armed"
    );
}

pub(crate) fn funding_skipped(venue: &str, detail: impl Display) {
    warn!(
        event = "strategy.accounting.funding_skipped",
        venue = venue_name(venue),
        detail = %detail,
        "funding not counted"
    );
}

pub(crate) fn fee_estimated(venue: &str, detail: impl Display) {
    warn!(
        event = "strategy.accounting.fee_estimated",
        venue = venue_name(venue),
        detail = %detail,
        "estimated a fill's fee"
    );
}

/// `instrument` is left out when the loss covers several, which `detail` names.
pub fn market_data_lost(instrument: Option<&str>, reason: DataLostReason, detail: impl Display) {
    warn!(
        event = "strategy.market_data.lost",
        instrument,
        reason = reason.as_str(),
        detail = %detail,
        "market data lost"
    );
}

pub fn market_data_parse_failed(subject: &str, cause: impl Display) {
    warn!(
        event = "strategy.market_data.parse_failed",
        subject,
        error = %cause,
        "failed to parse a market data envelope"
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

    /// The events logged while it lives by this thread, and by any venue worker
    /// it starts.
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

        /// The events since the last call. Dependencies' lines have no name.
        pub(crate) fn take(&self) -> Vec<Fields> {
            let events = self.peek();
            self.events.lock().unwrap().clear();
            events
        }

        /// The same events, which the next call returns too.
        pub(crate) fn peek(&self) -> Vec<Fields> {
            let mut events = self.events.lock().unwrap().clone();
            events.retain(|fields| fields.contains_key("event"));
            events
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

    const GUIDE: &str = include_str!("../../../docs/operations/live-strategies.md");

    /// Every event's level, name, and fields: what alerts match, and what the
    /// live strategies guide must list.
    #[test]
    fn names_and_fields_are_stable_and_documented() {
        let recording = Recording::start();
        let second = Duration::from_secs(1);
        process_fatal_error("nats_error", "closed");
        process_stopping("signal", second);
        process_failed("closed");
        connection_dropped_with("Kraken Futures", 2, "closed");
        Attempt::Reconnect("OKX").failed("refused");
        Attempt::Recover("OKX", "position").failed("timed out");
        connection_restored_at("OKX", second, "1");
        connection_rotate_failed("OKX", "timed out");
        order_left_resting("OKX", "timed out");
        order_cancel_refused("buy-1", 3);
        order_cancel_failed(Some("OKX"), Some("buy-1"), "timed out");
        order_state_unknown("OKX", "no reply");
        fill_missing("buy-1", second);
        fill_discarded("KURU2", "no acceptance");
        fill_reversed("buy-1", "fill-1");
        position_unconfirmed("OKX", "timed out");
        position_mismatch("KURU2", "1 and 2");
        position_check_failed("KURU2", "timed out");
        dead_man_switch_off("OKX", "disabled in the config");
        dead_man_switch_refresh_failed("OKX", "timed out");
        dead_man_switch_left_armed("OKX", "timed out");
        funding_skipped("OKX", "no amount");
        fee_estimated("OKX", "no fee");
        market_data_lost(Some("OKX.BTCUSDTP"), DataLostReason::Gap, "lost 1 message");
        market_data_parse_failed("md.okx", "not JSON");

        let events = recording.take();
        assert_eq!(events[3]["venue"], "kraken_futures");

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
        let listed: BTreeSet<String> = GUIDE
            .lines()
            .filter(|line| line.starts_with("| `strategy."))
            .map(|line| line.rsplitn(3, '|').nth(2).unwrap().to_owned() + "|")
            .collect();
        assert_eq!(logged, listed);

        // The tree at the top of this file: groups, and their events indented.
        let mut group = "";
        let mut tree = BTreeSet::new();
        for line in include_str!("events.rs").lines() {
            let Some((indent, entry)) = line
                .strip_prefix("//! ")
                .and_then(|line| line.split_once("── "))
            else {
                continue;
            };
            let mut words = entry.split_whitespace();
            let name = words.next().unwrap();
            if indent.chars().count() == 1 {
                group = name;
            } else {
                let level = words.next().unwrap();
                tree.insert(format!("strategy.{group}.{name} {level}"));
            }
        }
        let logged: BTreeSet<String> = events
            .iter()
            .map(|event| format!("{} {}", event["event"], event["level"]))
            .collect();
        assert_eq!(logged, tree);
    }

    /// However a venue's code spells its name, events use the recorders' one.
    #[test]
    fn venues_are_named_as_recorders_name_them() {
        for (given, logged) in [
            ("AFPERPS", "aftermath_perps"),
            ("AftermathPerps", "aftermath_perps"),
            ("aftermathperps", "aftermath_perps"),
            ("PENDLELOB", "pendle_lob"),
            ("Kraken Futures", "kraken_futures"),
            ("KURU2", "kuru2"),
        ] {
            assert_eq!(venue_name(given), logged);
        }
    }

    /// The guide lists exactly the values `reason` can have on lost data.
    #[test]
    fn data_lost_reasons_are_documented() {
        let listed: Vec<_> = GUIDE
            .lines()
            .filter_map(|line| line.strip_prefix("| `reason` | `")?.split('`').next())
            .collect();
        let reasons: Vec<_> = DataLostReason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(listed, reasons);
    }
}
