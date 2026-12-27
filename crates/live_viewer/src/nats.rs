use crate::apply::apply_envelope;
use crate::config::ViewerConfig;
use crate::state::{SharedState, ViewerStrategy};
use crate::strategy_log::StrategyLogBatch;
use monte_core::InstrumentId;
use monte_engine::MarketDataEngine;
use monte_market_data::instrument_list::{instrument_list_subjects, instruments_in_list};
use monte_market_data::live_consume::{
    NatsClient, PermissionDenials, PermissionsViolation,
};
use monte_signals::{SignalGraph, SignalRegistry};
use anyhow::Result;
use std::thread;
use std::time::{Duration, Instant};

/// How long a ladder subject the server refused stays unsubscribed before
/// the viewer tries it again.
const DENIED_SUBJECT_RETRY: Duration = Duration::from_secs(30);

/// The viewer commonly reads a production NATS through an SSH tunnel, where
/// a payload can arrive well after its `MSG` line. It has no other work to do
/// between messages, so waiting is free here.
const TUNNELED_PAYLOAD_READ_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn nats_worker(config: ViewerConfig, shared: SharedState) {
    loop {
        shared.set_connection(
            "connecting",
            format!("connecting to NATS at {}", config.nats_label),
        );
        if let Err(error) = run_nats_once(&config, &shared) {
            eprintln!("LiveViewer NATS loop failed: {error:#}");
            shared.set_connection("disconnected", format!("{error:#}"));
        }
        // A new connection must seed every book again.
        shared.clear_books_except(&Default::default());
        shared.set_subjects(Vec::new());
        thread::sleep(Duration::from_secs(2));
    }
}

/// List the instruments live on the configured subjects from the
/// publishers' instrument lists, on a connection of its own that stays
/// subscribed: every recorder sends its lists every couple of seconds, a few
/// hundred bytes a second in all, so each one updates the picker as it
/// arrives. The ladder connection subscribes only to open ladders, so it
/// cannot see the rest. A publisher that sends no list, one that predates
/// them, is not listed; reading the stream itself to find its instruments
/// would bring megabytes a second across a tunnelled link.
pub(crate) fn discovery_nats_worker(config: ViewerConfig, shared: SharedState) {
    let list_subjects = instrument_list_subjects(&config.subjects);
    if list_subjects.is_empty() {
        return;
    }
    loop {
        match run_discovery_once(&config, &list_subjects, &shared) {
            Ok(()) => eprintln!("LiveViewer instrument discovery connection closed"),
            Err(error) => eprintln!("LiveViewer instrument discovery failed: {error:#}"),
        }
        thread::sleep(Duration::from_secs(2));
    }
}

/// Read the instrument lists on `list_subjects` until the connection ends,
/// noting the instruments each names that the configured subjects match.
pub(crate) fn run_discovery_once(
    config: &ViewerConfig,
    list_subjects: &[String],
    shared: &SharedState,
) -> Result<()> {
    let mut client = NatsClient::connect(
        &config.nats_addr,
        "monte-live-viewer-discovery",
        list_subjects,
    )?;
    client.set_payload_read_timeout(TUNNELED_PAYLOAD_READ_TIMEOUT);
    let mut denials = PermissionDenials::default();
    loop {
        let message = match client.next_message() {
            Ok(message) => message,
            Err(error) => match PermissionsViolation::find(&error) {
                Some(violation) => {
                    denials.log("LiveViewer instrument discovery", violation);
                    continue;
                }
                None => return Err(error),
            },
        };
        match instruments_in_list(&message.payload, &config.subjects) {
            Ok(Some(instruments)) => shared.note_live_instruments(
                instruments
                    .iter()
                    .map(|id| id.as_str().to_owned())
                    .collect(),
            ),
            Ok(None) => {}
            Err(error) => eprintln!(
                "LiveViewer instrument discovery: bad instrument list on {}: {error:#}",
                message.subject
            ),
        }
    }
}

/// The subject an open ladder reads: its instrument's on one channel, within
/// what the configured subjects allow, or none if they allow none.
///
/// A ladder holds one book, so it reads one channel: `default` (finalized
/// blocks, for an on-chain venue) whenever the configuration allows it, else
/// the channel the configuration names. Subscribing to `md.<venue>.<symbol>.*`
/// would apply each update twice for an on-chain venue, once from `default`
/// and once from `proposed`, and interleave two publisher sessions.
pub(crate) fn ladder_subjects(instrument: &str, allowed: &[String]) -> Vec<String> {
    let subject = monte_market_data::live_consume::market_data_subject_for_instrument(
        &InstrumentId::from(instrument),
        "default",
    );
    let prefix: Vec<_> = subject.split('.').take(3).collect();
    let mut channels = std::collections::BTreeSet::new();
    for pattern in allowed {
        let tokens: Vec<_> = pattern.split('.').collect();
        let mut matches = true;
        let mut tail = false;
        for (index, token) in prefix.iter().enumerate() {
            match tokens.get(index).copied() {
                Some(">") if index + 1 == tokens.len() => {
                    tail = true;
                    break;
                }
                Some("*") => {}
                Some(value) if value == *token => {}
                _ => {
                    matches = false;
                    break;
                }
            }
        }
        if !matches {
            continue;
        }
        let channel = match (tail, tokens.get(3).copied()) {
            (true, _) | (false, Some("*" | ">")) => DEFAULT_CHANNEL,
            (false, Some(channel)) if tokens.len() == 4 => channel,
            _ => continue,
        };
        channels.insert(channel);
    }
    let channel = match channels.contains(DEFAULT_CHANNEL) {
        true => Some(DEFAULT_CHANNEL),
        false => channels.into_iter().next(),
    };
    channel
        .map(|channel| vec![format!("{}.{channel}", prefix.join("."))])
        .unwrap_or_default()
}

/// The live stream channel every recorder publishes on; on-chain recorders
/// also publish `proposed`.
const DEFAULT_CHANNEL: &str = "default";

pub(crate) fn run_nats_once(config: &ViewerConfig, shared: &SharedState) -> Result<()> {
    let mut client = NatsClient::connect(&config.nats_addr, "monte-live-viewer", &[])?;
    client.set_payload_read_timeout(TUNNELED_PAYLOAD_READ_TIMEOUT);
    let mut engines = std::collections::BTreeMap::<String, MarketDataEngine>::new();
    let mut subscriptions = std::collections::BTreeMap::<String, u64>::new();
    let mut disallowed = std::collections::BTreeSet::<String>::new();
    // Subjects the server refused this identity, and when, so they are not
    // resubscribed every pass; retried after `DENIED_SUBJECT_RETRY`, in case
    // the server's permissions have changed.
    let mut denied = std::collections::BTreeMap::<String, (Instant, String)>::new();
    let mut denials = PermissionDenials::default();
    let mut next_sid = 1;
    let mut last_parse_error: Option<std::time::Instant> = None;
    let mut last_check = std::time::Instant::now() - Duration::from_secs(1);
    shared.set_subjects(Vec::new());
    shared.set_connection("connected", "waiting for open ladders");
    let mut parser = monte_market_data::live_consume::MarketDataParser::default();
    loop {
        if last_check.elapsed() >= Duration::from_millis(100) {
            last_check = std::time::Instant::now();
            let requested = shared.requested_instruments();
            let ladders: std::collections::BTreeMap<_, _> = requested
                .iter()
                .map(|instrument| {
                    (
                        instrument.clone(),
                        ladder_subjects(instrument, &config.subjects),
                    )
                })
                .collect();
            let retried = denied.len();
            denied.retain(|_, (at, _)| at.elapsed() < DENIED_SUBJECT_RETRY);
            let retried = retried != denied.len();
            let desired: std::collections::BTreeSet<_> = ladders
                .values()
                .flatten()
                .filter(|subject| !denied.contains_key(*subject))
                .cloned()
                .collect();
            let removed: Vec<_> = subscriptions
                .keys()
                .filter(|subject| !desired.contains(*subject))
                .cloned()
                .collect();
            let changed = retried
                || !removed.is_empty()
                || desired
                    .iter()
                    .any(|subject| !subscriptions.contains_key(subject))
                || ladders.len() != engines.len() + disallowed.len();
            for subject in removed {
                client.unsubscribe(subscriptions.remove(&subject).unwrap())?;
            }
            // A ladder the configured subjects exclude never receives data;
            // report it rather than keep an engine for it.
            disallowed = ladders
                .iter()
                .filter(|(_, subjects)| subjects.is_empty())
                .map(|(instrument, _)| instrument.clone())
                .collect();
            engines.retain(|instrument, _| {
                ladders.contains_key(instrument) && !disallowed.contains(instrument)
            });
            for instrument in ladders.keys().filter(|i| !disallowed.contains(*i)) {
                engines.entry(instrument.clone()).or_insert_with(|| {
                    let registry = SignalRegistry::with_builtins();
                    let graph =
                        SignalGraph::from_configs(&[], &registry).expect("empty signal graph");
                    MarketDataEngine::new(graph, Vec::<InstrumentId>::new())
                });
            }
            for subject in desired {
                if let std::collections::btree_map::Entry::Vacant(e) = subscriptions.entry(subject)
                {
                    client.subscribe(e.key(), next_sid)?;
                    e.insert(next_sid);
                    next_sid += 1;
                }
            }
            if changed {
                shared.clear_books_except(&requested);
                shared.set_subjects(subscriptions.keys().cloned().collect());
                shared.set_connection(
                    "connected",
                    subscription_message(&ladders, &disallowed, &denied_reasons(&denied)),
                );
            }
        }
        let message = match client.next_message_timeout(Duration::from_millis(100)) {
            Ok(Some(message)) => message,
            Ok(None) => continue,
            // A ladder subject this identity may not read: drop just it and
            // say so, rather than reconnect into the same refusal.
            Err(error) => match PermissionsViolation::find(&error) {
                Some(violation) => {
                    denials.log("LiveViewer market data", violation);
                    if let Some(subject) = violation.subject() {
                        if let Some(sid) = subscriptions.remove(subject) {
                            client.unsubscribe(sid)?;
                        }
                        denied.insert(
                            subject.to_owned(),
                            (Instant::now(), violation.line().to_owned()),
                        );
                    }
                    shared.set_subjects(subscriptions.keys().cloned().collect());
                    shared.set_connection("connected", violation.to_string());
                    continue;
                }
                None => return Err(error),
            },
        };
        // The socket can still contain messages queued before UNSUB. Do not
        // seed a reopened ladder from its previous subscription.
        if !subscriptions
            .values()
            .any(|sid| *sid == message.subscription_id)
        {
            continue;
        }
        match parser.parse(&message.payload) {
            Ok(Some(envelope)) => {
                if let Some(engine) = engines.get_mut(envelope.meta.instrument.as_str()) {
                    if let Some(applied) = apply_envelope(envelope, engine, config.book_depth)? {
                        shared.apply_books(applied);
                    }
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!(
                    "failed to parse market data envelope on {}: {error:#}",
                    message.subject
                );
                // Show it too, or a feed that never parses looks like a quiet
                // one. Once a second is enough to notice without flooding.
                if last_parse_error.is_none_or(|at| at.elapsed() >= Duration::from_secs(1)) {
                    last_parse_error = Some(std::time::Instant::now());
                    shared.set_connection(
                        "connected",
                        format!("bad envelope on {}: {error:#}", message.subject),
                    );
                }
            }
        }
    }
}

fn denied_reasons(
    denied: &std::collections::BTreeMap<String, (Instant, String)>,
) -> std::collections::BTreeMap<String, String> {
    denied
        .iter()
        .map(|(subject, (_, reason))| (subject.clone(), reason.clone()))
        .collect()
}

/// The viewer's connection status: how many ladders wait for data, which the
/// configured subjects exclude, and which subjects the server refused, with
/// its reason.
pub(crate) fn subscription_message(
    ladders: &std::collections::BTreeMap<String, Vec<String>>,
    disallowed: &std::collections::BTreeSet<String>,
    denied: &std::collections::BTreeMap<String, String>,
) -> String {
    let mut message = if ladders.is_empty() {
        "waiting for open ladders".to_owned()
    } else {
        format!(
            "waiting for data on {} ladders",
            ladders.len() - disallowed.len()
        )
    };
    if !disallowed.is_empty() {
        message.push_str(&format!(
            "; not allowed by --subject: {}",
            disallowed.iter().cloned().collect::<Vec<_>>().join(", ")
        ));
    }
    if !denied.is_empty() {
        message.push_str(&format!(
            "; denied by the NATS server: {}",
            denied
                .iter()
                .map(|(subject, reason)| format!("{subject} ({reason})"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    message
}

pub(crate) fn strategy_nats_worker(config: ViewerConfig, shared: SharedState) {
    if config.strategy_subjects.is_empty() {
        return;
    }
    loop {
        match run_strategy_nats_once(&config, &shared) {
            Ok(()) => {
                eprintln!("LiveViewer strategy status connection closed");
            }
            Err(error) => {
                eprintln!("LiveViewer strategy status loop failed: {error:#}");
            }
        }
        thread::sleep(Duration::from_secs(2));
    }
}

fn run_strategy_nats_once(config: &ViewerConfig, shared: &SharedState) -> Result<()> {
    let mut subjects = config.strategy_subjects.clone();
    subjects.sort();
    subjects.dedup();
    let mut client =
        NatsClient::connect(&config.nats_addr, "monte-live-viewer-strategy", &subjects)?;
    let mut denials = PermissionDenials::default();

    loop {
        // A strategy subject this identity may not read is never delivered;
        // log it and read the rest, rather than reconnect into the same
        // refusal every 2 s.
        let message = match client.next_message() {
            Ok(message) => message,
            Err(error) => match PermissionsViolation::find(&error) {
                Some(violation) => {
                    denials.log("LiveViewer strategy subjects", violation);
                    continue;
                }
                None => return Err(error),
            },
        };
        match parse_strategy_message(&message.payload) {
            Ok(Some(StrategyMessage::Status(strategy))) => shared.apply_strategy(*strategy),
            Ok(Some(StrategyMessage::Log(batch))) => shared.apply_strategy_log(batch),
            Ok(None) => {}
            Err(error) => {
                eprintln!(
                    "failed to parse strategy message on {}: {error:#}",
                    message.subject
                );
            }
        }
    }
}

enum StrategyMessage {
    Status(Box<ViewerStrategy>),
    Log(StrategyLogBatch),
}

fn parse_strategy_message(payload: &[u8]) -> Result<Option<StrategyMessage>> {
    let value: serde_json::Value = serde_json::from_slice(payload)?;
    match value
        .get("message_type")
        .and_then(serde_json::Value::as_str)
    {
        Some("strategy_status") => Ok(Some(StrategyMessage::Status(Box::new(
            serde_json::from_value(value)?,
        )))),
        Some("strategy_log") => Ok(Some(StrategyMessage::Log(serde_json::from_value(value)?))),
        _ => Ok(None),
    }
}
