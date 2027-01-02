//! Where log lines go.
//!
//! Library code logs with `tracing` macros, which drop a line unless the
//! process has a `tracing` subscriber. Each Monte binary installs one by
//! calling [`init`] first, which prints the lines to stderr:
//!
//! - **As text**, the default: the message, like `eprintln!`, then any fields
//!   as `name=value`.
//! - **As JSON**, with `MONTE_LOG_FORMAT=json`: one object per line, holding
//!   the message, its fields, `timestamp`, `level`, and `target`, the module
//!   that logged it. Those names are taken: a field that uses one is replaced.
//!   A process can add fields of its own to every line: [`set_process_field`].
//!
//! A program that embeds Monte can call [`init`] too, or install a subscriber
//! of its own.

mod background;

pub use background::FlushOnDrop;

use background::Queue;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::io::Write as _;
use std::sync::{Once, OnceLock, PoisonError, RwLock};
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::NoSubscriber;
use tracing::{Event, Subscriber};
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime, SystemTime};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

pub const LOG_FORMAT_ENV: &str = "MONTE_LOG_FORMAT";

/// Dependencies that log through `tracing` themselves, and the least severe
/// line kept from each. Any other crate logs at `INFO`, so an extension repo's
/// lines appear too. Each name matches every target it is a prefix of, and the
/// longest match wins.
const DEPENDENCIES: [(&str, LevelFilter); 7] = [
    // The crate root prints a malformed API key. Its modules do not.
    ("databento", LevelFilter::OFF),
    ("databento::", LevelFilter::WARN),
    // Not that crate, but ones named after it, such as `databento_backfill`.
    ("databento_", LevelFilter::INFO),
    ("h2", LevelFilter::WARN),
    ("hyper_util", LevelFilter::WARN),
    ("tonic", LevelFilter::WARN),
    ("tower", LevelFilter::WARN),
];

/// The background writer's queue, if this process's lines go through one.
static BACKGROUND: OnceLock<Queue> = OnceLock::new();

/// What [`set_process_field`] has set.
static PROCESS_FIELDS: RwLock<BTreeMap<&'static str, String>> = RwLock::new(BTreeMap::new());

/// Put `name` on every JSON line this process logs from now on, such as the
/// strategy it runs, unless the line has a field of that name. Setting it again
/// replaces the value. Text lines leave it out.
pub fn set_process_field(name: &'static str, value: &str) {
    PROCESS_FIELDS
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name, value.to_owned());
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Format {
    Text,
    Json,
}

impl Format {
    /// `None` for a value that names no format.
    fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "text" => Some(Self::Text),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

/// Print this process's log lines to stderr, in the format `MONTE_LOG_FORMAT`
/// names. Does nothing if the process already has a subscriber, so a program
/// that installs its own keeps it.
pub fn init() {
    install(None, write_stderr);
}

/// [`init`] for a live process that serves one venue, such as a recorder:
///
/// - JSON lines carry it as `venue`, unless the line names another.
/// - A background thread writes the lines, so a slow stderr never holds up the
///   thread that logs. Keep the returned value until the process is about to
///   exit: dropping it writes the last lines. Those of a killed process are lost.
pub fn init_for_venue(venue: &str) -> FlushOnDrop {
    let notice_venue = venue.to_owned();
    let report_dropped = move |count: u64| {
        // Written here rather than queued: the queue may be full again.
        let lines = Lines {
            format: requested_format().unwrap_or(Format::Text),
            venue: Some(notice_venue.clone()),
            write: write_stderr,
        };
        tracing::subscriber::with_default(subscriber(lines), || {
            tracing::warn!(count, "dropped log lines: stderr was not keeping up");
        });
    };
    let venue = Some(venue.to_owned());
    let Ok(queue) = Queue::start(write_stderr, report_dropped) else {
        // No thread to spare. Lines that may wait beat no lines.
        install(venue, write_stderr);
        return FlushOnDrop(None);
    };
    let sender = queue.clone();
    if !install(venue, move |line| sender.push(line)) {
        return FlushOnDrop(None);
    }
    let _ = BACKGROUND.set(queue.clone());
    FlushOnDrop(Some(queue))
}

/// Run `f` on the background writer thread, if there is one: to move it to
/// another CPU, which only the thread itself can do.
pub fn run_on_writer_thread(f: fn()) {
    if let Some(queue) = BACKGROUND.get() {
        queue.run(f);
    }
}

/// Unlike `eprintln!`, does not panic if stderr is a pipe nobody reads any more:
/// that must not stop a live process.
fn write_stderr(line: String) {
    let _ = std::io::stderr().write_all(line.as_bytes());
}

/// The format `MONTE_LOG_FORMAT` names, or `None` if it names no format.
fn requested_format() -> Option<Format> {
    let requested = std::env::var_os(LOG_FORMAT_ENV).unwrap_or_default();
    requested.to_str().and_then(Format::parse)
}

/// Whether the process had no subscriber, so now has this one.
fn install(venue: Option<String>, write: impl Fn(String) + Send + Sync + 'static) -> bool {
    let format = requested_format();
    let lines = Lines {
        format: format.unwrap_or(Format::Text),
        venue,
        write,
    };
    if tracing::subscriber::set_global_default(subscriber(lines)).is_err() {
        return false;
    }
    if format.is_none() {
        let requested = std::env::var_os(LOG_FORMAT_ENV).unwrap_or_default();
        // Not an error: a typo here should not keep a recorder or bot down.
        tracing::warn!("unknown {LOG_FORMAT_ENV} {requested:?}, expected text or json; using text");
    }
    true
}

/// Say so on stderr, once per process, if this thread has no subscriber, for a
/// program that embeds a recorder: it would otherwise never learn that it is
/// missing warnings. Recorders call this as they start. For the websocket ones
/// `feed_thread::run` does, so awaiting their `run_from_env` directly skips it.
pub fn warn_if_discarded() {
    static WARNED: Once = Once::new();
    if tracing::dispatcher::get_default(|current| current.is::<NoSubscriber>()) {
        WARNED.call_once(|| {
            write_stderr(
                "no tracing subscriber is installed, so Monte's log lines are discarded; call \
                 monte_core::logging::init() at startup or install your own\n"
                    .to_owned(),
            );
        });
    }
}

fn subscriber<W>(lines: Lines<W>) -> impl Subscriber + Send + Sync
where
    W: Fn(String) + Send + Sync + 'static,
{
    let targets = Targets::new()
        .with_default(LevelFilter::INFO)
        .with_targets(DEPENDENCIES);
    tracing_subscriber::registry().with(targets).with(lines)
}

/// Writes each event as one line.
struct Lines<W> {
    format: Format,
    venue: Option<String>,
    write: W,
}

impl<S: Subscriber, W: Fn(String) + 'static> Layer<S> for Lines<W> {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let mut line = match self.format {
            Format::Text => fields.text(),
            Format::Json => self.json(event, fields),
        };
        line.push('\n');
        // One write, so that lines from two threads do not mix.
        (self.write)(line);
    }
}

impl<W> Lines<W> {
    fn json(&self, event: &Event<'_>, Fields(mut fields): Fields) -> String {
        let metadata = event.metadata();
        let mut timestamp = String::new();
        // Writing to a `String` cannot fail.
        let _ = SystemTime.format_time(&mut Writer::new(&mut timestamp));
        fields.insert("timestamp".to_owned(), timestamp.into());
        fields.insert("level".to_owned(), metadata.level().as_str().into());
        fields.insert("target".to_owned(), metadata.target().into());
        if let Some(venue) = &self.venue {
            fields
                .entry("venue")
                .or_insert_with(|| venue.as_str().into());
        }
        let process_fields = PROCESS_FIELDS
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        for (name, value) in process_fields.iter() {
            fields.entry(*name).or_insert_with(|| value.as_str().into());
        }
        Value::Object(fields).to_string()
    }
}

/// An event's fields, its message among them as `message`.
#[derive(Default)]
struct Fields(Map<String, Value>);

impl Fields {
    fn set(&mut self, field: &Field, value: impl Into<Value>) {
        self.0.insert(field.name().to_owned(), value.into());
    }

    /// The message, if there is one, then the other fields: a line may give its
    /// cause only there.
    fn text(mut self) -> String {
        let mut text = match self.0.remove("message") {
            Some(Value::String(message)) => message,
            Some(other) => other.to_string(),
            None => String::new(),
        };
        for (name, value) in &self.0 {
            let space = if text.is_empty() { "" } else { " " };
            let _ = write!(text, "{space}{name}={value}");
        }
        text
    }
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.set(field, format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.set(field, value);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.set(field, value);
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.set(field, value);
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.set(field, value);
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        if value.is_finite() {
            self.set(field, value);
        } else {
            // JSON has no number for these, and null would hide which it was.
            self.set(field, value.to_string());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    /// What `log` writes in `format`.
    fn written(format: Format, venue: Option<&str>, log: impl FnOnce()) -> String {
        let output = Arc::new(Mutex::new(String::new()));
        let sink = Arc::clone(&output);
        let lines = Lines {
            format,
            venue: venue.map(str::to_owned),
            write: move |line: String| sink.lock().unwrap().push_str(&line),
        };
        tracing::subscriber::with_default(subscriber(lines), log);
        let output = output.lock().unwrap();
        output.clone()
    }

    /// A JSON line without its timestamp, which must be there.
    fn json_line(venue: Option<&str>, log: impl FnOnce()) -> Value {
        let line = written(Format::Json, venue, log);
        assert_eq!(line.matches('\n').count(), 1, "{line:?}");
        let mut value: Value = serde_json::from_str(&line).unwrap();
        let timestamp = value.as_object_mut().unwrap().remove("timestamp").unwrap();
        assert!(timestamp.as_str().unwrap().ends_with('Z'), "{timestamp}");
        // Set for the whole process by another test.
        value.as_object_mut().unwrap().remove("test_process_field");
        value
    }

    #[test]
    fn text_is_the_message_then_the_fields() {
        let text = written(Format::Text, Some("okx"), || {
            tracing::warn!(symbol = "BTC-USDT", expected = 7, "book gap");
            tracing::info!("added {}", "ETH-USDT");
        });
        assert_eq!(
            text,
            "book gap expected=7 symbol=\"BTC-USDT\"\nadded ETH-USDT\n"
        );
    }

    #[test]
    fn text_without_a_message_is_the_fields() {
        let text = written(Format::Text, None, || {
            tracing::info!(attempt = 2, symbol = "BTC-USDT");
        });
        assert_eq!(text, "attempt=2 symbol=\"BTC-USDT\"\n");
    }

    #[test]
    fn json_keeps_each_field_and_its_type() {
        let line = json_line(None, || {
            let error = "line one\nline two";
            tracing::warn!(
                symbol = "BTC-USDT",
                expected = 7_u64,
                got = -1_i64,
                ratio = 0.5,
                spread = f64::NAN,
                seeded = true,
                error = %error,
                "book gap"
            );
        });
        assert_eq!(
            line,
            json!({
                "level": "WARN",
                "target": module_path!(),
                "message": "book gap",
                "symbol": "BTC-USDT",
                "expected": 7,
                "got": -1,
                "ratio": 0.5,
                "spread": "NaN",
                "seeded": true,
                "error": "line one\nline two",
            })
        );
    }

    #[test]
    fn json_names_the_venue_unless_the_line_does() {
        let line = json_line(Some("okx"), || tracing::info!("connected"));
        assert_eq!(line["venue"], "okx");
        let line = json_line(Some("okx"), || tracing::info!(venue = "bybit", "connected"));
        assert_eq!(line["venue"], "bybit");
    }

    #[test]
    fn json_has_the_process_fields_the_line_does_not() {
        set_process_field("test_process_field", "old");
        set_process_field("test_process_field", "new");
        let log = || {
            tracing::info!(target: "process_field", "without");
            tracing::info!(target: "process_field", test_process_field = "own", "with");
        };
        let lines = written(Format::Json, None, log);
        let values: Vec<Value> = lines
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["test_process_field"].take())
            .collect();
        assert_eq!(values, ["new", "own"]);
        assert_eq!(
            written(Format::Text, None, log).lines().next(),
            Some("without")
        );
    }

    #[test]
    fn keeps_only_warnings_from_dependencies() {
        let text = written(Format::Text, None, || {
            tracing::debug!("debug");
            tracing::error!(target: "databento", "API key");
            tracing::info!(target: "databento::live::client", "dependency info");
            tracing::warn!(target: "databento::live::client", "dependency warning");
            tracing::warn!(target: "databento::historical::client", "historical warning");
            tracing::info!(target: "databento_backfill", "not the dependency");
            tracing::info!(target: "my_signals", "extension");
        });
        assert_eq!(
            text,
            "dependency warning\nhistorical warning\nnot the dependency\nextension\n"
        );
    }

    #[test]
    fn parses_the_format() {
        assert_eq!(Format::parse(""), Some(Format::Text));
        assert_eq!(Format::parse("text"), Some(Format::Text));
        assert_eq!(Format::parse(" JSON "), Some(Format::Json));
        assert_eq!(Format::parse("yaml"), None);
    }
}
