use monte_core::strategy_subjects::{
    default_control_subject, default_log_subject, default_status_subject, subject_token,
};
use monte_market_data::live_consume::{NatsClient, PermissionDenials, PermissionsViolation};
use monte_strategy::{StrategyEngine, StrategyMetrics, StrategyMode};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

#[path = "strategy_control/feed_log.rs"]
mod feed_log;
#[path = "strategy_control/log.rs"]
mod log;
#[path = "strategy_control/log_file.rs"]
mod log_file;
#[path = "strategy_control/snapshot.rs"]
mod snapshot;
pub(crate) use crate::markouts::{FillMarkouts, MARKOUT_TIMER_INTERVAL_NS, MARKOUT_TIMER_TOKEN};
pub(crate) use feed_log::FeedLog;
pub(crate) use log::{StrategyLog, StrategyLogEntry, order_event_entry};
pub(crate) use snapshot::StrategyActionDiagnostics;
pub(crate) use snapshot::{StrategyStatusContext, StrategyStatusSnapshot, build_status_snapshot};

/// Status snapshots and log batches share this queue; a full queue drops the
/// newest message rather than stall the trading loop.
const TELEMETRY_QUEUE_CAPACITY: usize = 256;
const CONTROL_QUEUE_CAPACITY: usize = 16;
const CONTROL_RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);
const CONTROL_RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// The longest the control listener waits between attempts while its
/// subscription is denied.
const CONTROL_DENIED_MAX_DELAY: Duration = Duration::from_secs(30);
#[cfg(not(test))]
const TELEMETRY_RECONNECT_DELAY: Duration = Duration::from_millis(500);
#[cfg(test)]
const TELEMETRY_RECONNECT_DELAY: Duration = Duration::from_millis(20);
/// How often the telemetry publisher answers the server's pings.
#[cfg(not(test))]
const TELEMETRY_ANSWER_SERVER_INTERVAL: Duration = Duration::from_secs(1);
#[cfg(test)]
const TELEMETRY_ANSWER_SERVER_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) struct StrategyComms {
    pub(crate) telemetry: StrategyTelemetryHandle,
    pub(crate) control_rx: Receiver<PendingControlCommand>,
    pub(crate) context: StrategyStatusContext,
}

#[derive(Clone)]
pub(crate) struct StrategyTelemetryHandle {
    sender: SyncSender<TelemetryMessage>,
}

enum TelemetryMessage {
    Status(Box<StrategyStatusSnapshot>),
    Log(log::StrategyLogBatch),
    /// Acknowledged once every earlier message has been published or dropped.
    Flush(SyncSender<()>),
}

pub(crate) struct PendingControlCommand {
    pub(crate) command: StrategyControlCommand,
    pub(crate) response_tx: SyncSender<StrategyControlResponse>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub(crate) enum StrategyControlCommand {
    SetMode {
        mode: String,
    },
    SetDrawdownParams {
        drawdown_reduce: f64,
        drawdown_shutdown: f64,
    },
    ResetHighWaterMark,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct StrategyControlResponse {
    pub(crate) accepted: bool,
    pub(crate) message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<StrategyStatusSnapshot>,
}

impl StrategyComms {
    pub(crate) fn start(
        nats_addr: impl Into<String>,
        strategy_id: impl Into<String>,
        prod_strategy_id: u64,
        session_id: String,
        status_subject: Option<String>,
        control_subject: Option<String>,
        log_path: PathBuf,
    ) -> Self {
        let nats_addr = nats_addr.into();
        let strategy_id = strategy_id.into();
        let status_subject = status_subject.unwrap_or_else(|| default_status_subject(&strategy_id));
        let control_subject =
            control_subject.unwrap_or_else(|| default_control_subject(&strategy_id));
        let context = StrategyStatusContext {
            strategy_id,
            prod_strategy_id,
            session_id,
            status_subject,
            control_subject,
            wallet_monitors: Vec::new(),
        };
        let log_subject = default_log_subject(&context.strategy_id);

        let (telemetry_tx, telemetry_rx) = mpsc::sync_channel(TELEMETRY_QUEUE_CAPACITY);
        let (control_tx, control_rx) = mpsc::sync_channel(CONTROL_QUEUE_CAPACITY);

        {
            let addr = nats_addr.clone();
            let subject = context.status_subject.clone();
            thread::Builder::new()
                .name("strategy-status-publisher".to_owned())
                .spawn(move || {
                    telemetry_loop(
                        addr,
                        subject,
                        log_subject,
                        log_file::open_or_report(&log_path),
                        telemetry_rx,
                    )
                })
                .expect("strategy telemetry thread must spawn");
        }

        {
            let addr = nats_addr;
            let strategy_id = context.strategy_id.clone();
            let subject = context.control_subject.clone();
            thread::Builder::new()
                .name("strategy-control-listener".to_owned())
                .spawn(move || control_loop(addr, strategy_id, subject, control_tx))
                .expect("strategy control thread must spawn");
        }

        Self {
            telemetry: StrategyTelemetryHandle {
                sender: telemetry_tx,
            },
            control_rx,
            context,
        }
    }

    /// Comms with no NATS behind them: telemetry goes nowhere and no command
    /// ever arrives.
    #[cfg(test)]
    pub(crate) fn offline(strategy_id: &str) -> Self {
        let (sender, _) = mpsc::sync_channel(TELEMETRY_QUEUE_CAPACITY);
        let (_, control_rx) = mpsc::sync_channel(CONTROL_QUEUE_CAPACITY);
        Self {
            telemetry: StrategyTelemetryHandle { sender },
            control_rx,
            context: StrategyStatusContext {
                strategy_id: strategy_id.to_owned(),
                prod_strategy_id: 0,
                session_id: new_strategy_session_id(strategy_id),
                status_subject: default_status_subject(strategy_id),
                control_subject: default_control_subject(strategy_id),
                wallet_monitors: Vec::new(),
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn control_sender(&mut self) -> SyncSender<PendingControlCommand> {
        let (control_tx, control_rx) = mpsc::sync_channel(CONTROL_QUEUE_CAPACITY);
        self.control_rx = control_rx;
        control_tx
    }
}

impl StrategyTelemetryHandle {
    pub(crate) fn publish(&self, snapshot: StrategyStatusSnapshot) {
        self.send(TelemetryMessage::Status(Box::new(snapshot)));
    }

    fn publish_log(&self, batch: log::StrategyLogBatch) {
        self.send(TelemetryMessage::Log(batch));
    }

    /// Wait up to `timeout` for queued telemetry to go out, so a final log entry
    /// is not lost when the process exits right after it.
    fn flush(&self, timeout: Duration) {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self
            .sender
            .try_send(TelemetryMessage::Flush(ack_tx))
            .is_ok()
        {
            let _ = ack_rx.recv_timeout(timeout);
        }
    }

    fn send(&self, message: TelemetryMessage) {
        match self.sender.try_send(message) {
            Ok(()) | Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {}
        }
    }
}

pub(crate) fn apply_control_command(
    engine: &mut StrategyEngine,
    last_metrics: Option<StrategyMetrics>,
    command: &StrategyControlCommand,
) -> Result<&'static str, String> {
    match command {
        StrategyControlCommand::SetMode { mode } => {
            engine
                .strategy
                .state
                .set_mode(
                    parse_settable_mode(mode)?,
                    monte_strategy::ModeChangeCause::ControlCommand,
                    "set by control command",
                );
            Ok("mode updated")
        }
        StrategyControlCommand::SetDrawdownParams {
            drawdown_reduce,
            drawdown_shutdown,
        } => {
            validate_drawdown_params(*drawdown_reduce, *drawdown_shutdown)?;
            engine.strategy.state.drawdown_params.drawdown_reduce = *drawdown_reduce;
            engine.strategy.state.drawdown_params.drawdown_shutdown = *drawdown_shutdown;
            Ok("drawdown parameters updated")
        }
        StrategyControlCommand::ResetHighWaterMark => {
            let Some(metrics) = last_metrics else {
                return Err("cannot reset high water mark before a valid PnL mark".to_owned());
            };
            engine.strategy.state.high_water_mark = metrics.pnl;
            Ok("high water mark reset")
        }
    }
}

pub(crate) fn accepted_response(
    message: impl Into<String>,
    status: StrategyStatusSnapshot,
) -> StrategyControlResponse {
    StrategyControlResponse {
        accepted: true,
        message: message.into(),
        status: Some(status),
    }
}

pub(crate) fn rejected_response(message: impl Into<String>) -> StrategyControlResponse {
    StrategyControlResponse {
        accepted: false,
        message: message.into(),
        status: None,
    }
}

/// Owns both telemetry sinks: the NATS publish the viewer reads live, and the
/// session's log file. Neither can stall the trading loop, which only ever
/// `try_send`s onto the queue this drains.
fn telemetry_loop(
    nats_addr: String,
    status_subject: String,
    log_subject: String,
    mut log_file: Option<log_file::StrategyLogFile>,
    rx: Receiver<TelemetryMessage>,
) {
    let mut client: Option<NatsClient> = None;
    let mut answered_at = Instant::now();
    // A status or log subject the identity may not publish on is logged once
    // and then on powers of two; the server keeps the connection.
    let mut denials = PermissionDenials::default();
    loop {
        // The publisher answers the server's pings between messages and while
        // idle; one that never does is closed as stale about every two hours.
        if answered_at.elapsed() >= TELEMETRY_ANSWER_SERVER_INTERVAL {
            answered_at = Instant::now();
            if let Some(nats) = client.as_mut()
                && let Err(error) = nats
                    .answer_server_skipping_denials(&mut denials, "strategy telemetry publisher")
            {
                eprintln!("strategy telemetry publisher: {error:#}");
                client = None;
            }
        }
        let message = match rx.recv_timeout(TELEMETRY_ANSWER_SERVER_INTERVAL) {
            Ok(message) => message,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };
        let (subject, payload) = match &message {
            TelemetryMessage::Status(snapshot) => (&status_subject, serde_json::to_vec(snapshot)),
            TelemetryMessage::Log(batch) => {
                // Written before the publish, so an unreachable NATS does not
                // also cost the file a batch.
                write_log_file(&mut log_file, batch);
                (&log_subject, serde_json::to_vec(batch))
            }
            TelemetryMessage::Flush(ack) => {
                flush_log_file(&mut log_file);
                let _ = ack.try_send(());
                continue;
            }
        };
        let payload = match payload {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!("failed to serialize strategy telemetry: {error}");
                continue;
            }
        };
        if client.is_none() {
            client = connect_publisher(&nats_addr);
        }
        let Some(nats) = client.as_mut() else {
            thread::sleep(TELEMETRY_RECONNECT_DELAY);
            continue;
        };
        if let Err(error) = nats.publish(subject, &payload) {
            eprintln!("strategy telemetry publish failed: {error:#}");
            client = None;
        }
    }
    flush_log_file(&mut log_file);
}

/// A file that stops accepting writes is dropped after one report, so a full
/// disk cannot turn into a line of stderr per batch.
fn write_log_file(file: &mut Option<log_file::StrategyLogFile>, batch: &log::StrategyLogBatch) {
    let Some(open) = file else { return };
    if let Err(error) = open.write_batch(batch) {
        eprintln!(
            "strategy log file {} failed: {error}; continuing without it",
            open.path().display()
        );
        *file = None;
    }
}

fn flush_log_file(file: &mut Option<log_file::StrategyLogFile>) {
    if let Some(open) = file
        && let Err(error) = open.flush()
    {
        eprintln!(
            "strategy log file {} flush failed: {error}",
            open.path().display()
        );
    }
}

fn control_loop(
    nats_addr: String,
    strategy_id: String,
    control_subject: String,
    command_tx: SyncSender<PendingControlCommand>,
) {
    control_loop_with(
        nats_addr,
        strategy_id,
        control_subject,
        command_tx,
        CONTROL_RECONNECT_DELAY,
        CONTROL_DENIED_MAX_DELAY,
        || false,
    );
}

enum ParsedControlMessage {
    Dispatch(StrategyControlCommand),
    /// Addressed to another strategy sharing the same normalized control
    /// subject; skip without replying so the target strategy's reply wins.
    Ignore,
    Reject(StrategyControlResponse),
}

fn parse_control_message(payload: &[u8], expected_strategy_id: &str) -> ParsedControlMessage {
    let value = match serde_json::from_slice::<serde_json::Value>(payload) {
        Ok(value) => value,
        Err(error) => {
            return ParsedControlMessage::Reject(rejected_response(format!(
                "invalid control command: {error}"
            )));
        }
    };
    let Some(object) = value.as_object() else {
        return ParsedControlMessage::Reject(rejected_response(
            "invalid control command: expected JSON object",
        ));
    };
    let Some(target_strategy_id) = object
        .get("strategy_id")
        .and_then(serde_json::Value::as_str)
    else {
        return ParsedControlMessage::Reject(rejected_response(
            "invalid control command: missing strategy_id",
        ));
    };
    if target_strategy_id != expected_strategy_id {
        return ParsedControlMessage::Ignore;
    }
    match serde_json::from_value::<StrategyControlCommand>(value) {
        Ok(command) => ParsedControlMessage::Dispatch(command),
        Err(error) => ParsedControlMessage::Reject(rejected_response(format!(
            "invalid control command: {error}"
        ))),
    }
}

/// [`control_loop`], with its delays and a stop condition, checked between
/// connections, for tests.
///
/// A denied control subscription is not skipped: the server holds no such
/// subscription, so the listener would wait for ever on a subject it never
/// gets, and the strategy could not be stopped from the viewer even once
/// the permissions were fixed. It reconnects instead, backing off from
/// `reconnect_delay` to `denied_max_delay`, so it resubscribes after a
/// server reload. It does not exit the strategy: losing remote control is
/// not a reason to stop quoting a market it still sees, the unit can still
/// be stopped on the host, and every denial is logged as an error.
fn control_loop_with(
    nats_addr: String,
    strategy_id: String,
    control_subject: String,
    command_tx: SyncSender<PendingControlCommand>,
    reconnect_delay: Duration,
    denied_max_delay: Duration,
    stop: impl Fn() -> bool,
) {
    let mut denials = PermissionDenials::default();
    let mut delay = reconnect_delay;
    while !stop() {
        let mut client = match NatsClient::connect(
            &nats_addr,
            "monte-strategy-control-listener",
            std::slice::from_ref(&control_subject),
        ) {
            Ok(client) => client,
            Err(error) => {
                eprintln!("strategy control connect failed: {error:#}");
                thread::sleep(reconnect_delay);
                continue;
            }
        };

        loop {
            let message = match client.next_message() {
                Ok(message) => {
                    delay = reconnect_delay;
                    message
                }
                Err(error) => match PermissionsViolation::find(&error) {
                    // A denied reply: that one response is lost, and the
                    // listener goes on.
                    Some(violation) if !violation.is_subscription() => {
                        denials.log("strategy control listener", violation);
                        continue;
                    }
                    // A denied control subscription: reconnect, backing off.
                    Some(violation) => {
                        denials.log("strategy control listener", violation);
                        delay = (delay * 2).min(denied_max_delay);
                        break;
                    }
                    // An ordinary disconnect: reconnect at once, whatever
                    // denials came before.
                    None => {
                        eprintln!("strategy control listener failed: {error:#}");
                        delay = reconnect_delay;
                        break;
                    }
                },
            };
            let response = match parse_control_message(&message.payload, &strategy_id) {
                ParsedControlMessage::Dispatch(command) => dispatch_control(command, &command_tx),
                ParsedControlMessage::Ignore => continue,
                ParsedControlMessage::Reject(response) => response,
            };
            if let Some(reply) = message.reply {
                if let Err(error) = publish_control_response(&mut client, &reply, &response) {
                    eprintln!("strategy control response publish failed: {error:#}");
                    break;
                }
            }
        }
        thread::sleep(delay);
    }
}

fn dispatch_control(
    command: StrategyControlCommand,
    command_tx: &SyncSender<PendingControlCommand>,
) -> StrategyControlResponse {
    let (response_tx, response_rx) = mpsc::sync_channel(1);
    match command_tx.try_send(PendingControlCommand {
        command,
        response_tx,
    }) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            return rejected_response("strategy control queue is full");
        }
        Err(TrySendError::Disconnected(_)) => {
            return rejected_response("strategy control loop is not running");
        }
    }
    response_rx
        .recv_timeout(CONTROL_RESPONSE_TIMEOUT)
        .unwrap_or_else(|_| rejected_response("strategy control command timed out"))
}

fn publish_control_response(
    client: &mut NatsClient,
    reply: &str,
    response: &StrategyControlResponse,
) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(response)?;
    client.publish(reply, &payload)
}

fn connect_publisher(nats_addr: &str) -> Option<NatsClient> {
    match NatsClient::connect(nats_addr, "monte-strategy-status-publisher", &[]) {
        Ok(client) => Some(client),
        Err(error) => {
            eprintln!("strategy status publisher connect failed: {error:#}");
            None
        }
    }
}

pub(super) fn parse_settable_mode(value: &str) -> Result<StrategyMode, String> {
    match normalized_token(value).as_str() {
        "normal" => Ok(StrategyMode::Normal),
        "reduceposition" | "reduce_position" => Ok(StrategyMode::ReducePosition),
        "stopped" => Ok(StrategyMode::Stopped),
        _ => Err(format!(
            "mode must be one of Normal, ReducePosition, or Stopped; got {value}"
        )),
    }
}

fn validate_drawdown_params(drawdown_reduce: f64, drawdown_shutdown: f64) -> Result<(), String> {
    for (name, value) in [
        ("drawdown_reduce", drawdown_reduce),
        ("drawdown_shutdown", drawdown_shutdown),
    ] {
        if !value.is_finite() || value < 0.0 {
            return Err(format!("{name} must be a finite non-negative number"));
        }
    }
    if drawdown_reduce > 0.0 && drawdown_shutdown > 0.0 && drawdown_reduce > drawdown_shutdown {
        return Err(
            "drawdown_reduce must be <= drawdown_shutdown when both are enabled".to_owned(),
        );
    }
    Ok(())
}

fn normalized_token(value: &str) -> String {
    value
        .trim()
        .chars()
        .filter(|ch| *ch != '-' && !ch.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect()
}

/// A strategy's name: its ID without the `Strategy:` prefix, as the live
/// viewer shows it, made safe for a path (`Strategy:kuru2_monusdc` is
/// `kuru2_monusdc`). It names the run's default output directory and starts
/// its session ID.
pub(crate) fn strategy_name(strategy_id: &str) -> String {
    subject_token(strategy_id.strip_prefix("Strategy:").unwrap_or(strategy_id))
}

/// A run's session ID: `<strategy name>-<UTC start>-<pid>`, such as
/// `kuru2_monusdc-20261123T153012Z-4242`. It prefixes every file the run
/// writes, so it is readable, sorts by start time, and the process ID keeps two
/// runs started in the same second apart.
pub(crate) fn new_strategy_session_id(strategy_id: &str) -> String {
    session_id_at(strategy_id, chrono::Utc::now(), std::process::id())
}

fn session_id_at(strategy_id: &str, started_at: chrono::DateTime<chrono::Utc>, pid: u32) -> String {
    format!(
        "{}-{}-{pid}",
        strategy_name(strategy_id),
        started_at.format("%Y%m%dT%H%M%SZ"),
    )
}

#[cfg(test)]
fn now_unix_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

#[cfg(test)]
mod tests {
    use super::*;
    use log::{StrategyLogEntry, StrategyLogKind};

    fn batch(sequence: u64, kind: StrategyLogKind) -> log::StrategyLogBatch {
        log::StrategyLogBatch {
            schema_version: 1,
            message_type: "strategy_log",
            strategy_id: "Strategy:test".to_owned(),
            session_id: "s1".to_owned(),
            sequence,
            entries: vec![StrategyLogEntry {
                timestamp_ns: 200,
                kind,
                internal_order_id: Some("Strategy:test|Quoter:q1|buy|1".to_owned()),
                instrument: Some("KURU1.MONUSDC".to_owned()),
                side: Some("buy"),
                price: Some(0.0341),
                quantity: Some(120.0),
                message: None,
                transaction_hash: None,
                reject_reason: None,
                replaces_order_id: None,
                fill_id: None,
                mode_change: None,
                feed_status: None,
            }],
        }
    }

    /// A denied control subscription leaves no subscription on the server,
    /// so the listener must not wait on it: it reconnects and subscribes
    /// again, and once the server allows it, control requests arrive.
    #[test]
    fn a_denied_control_subscription_reconnects_until_it_is_allowed() {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (command_tx, command_rx) = mpsc::sync_channel(1);
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let listener_thread = {
            let stop = std::sync::Arc::clone(&stop);
            std::thread::spawn(move || {
                control_loop_with(
                    addr,
                    "Strategy:test".to_owned(),
                    "strategy.test.control".to_owned(),
                    command_tx,
                    Duration::from_millis(10),
                    Duration::from_millis(300),
                    move || stop.load(std::sync::atomic::Ordering::Relaxed),
                )
            })
        };
        let accept = || {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut writer = stream.try_clone().unwrap();
            let mut reader = BufReader::new(stream);
            writer.write_all(b"INFO {}\r\n").unwrap();
            let mut subscribed = false;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                subscribed |= line.starts_with("SUB strategy.test.control ");
                if line.trim_end() == "PING" {
                    break;
                }
            }
            assert!(subscribed);
            (reader, writer)
        };
        // Denied six times, backing off to the 300 ms cap: each time the
        // listener comes back and subscribes.
        for _ in 0..6 {
            let (_reader, mut writer) = accept();
            writer
                .write_all(
                    b"-ERR 'Permissions Violation for Subscription to \"strategy.test.control\"'\r\n",
                )
                .unwrap();
        }
        // Allowed, then an ordinary disconnect before any request: the
        // listener reconnects at its base delay, not the backed-off 300 ms.
        let (reader, writer) = accept();
        drop((reader, writer));
        let started = std::time::Instant::now();
        let (reader, mut writer) = accept();
        assert!(
            started.elapsed() < Duration::from_millis(150),
            "reconnected after {:?}",
            started.elapsed()
        );

        // A control request reaches the strategy.
        let request = br#"{"strategy_id":"Strategy:test","command":"set_mode","mode":"Stopped"}"#;
        write!(writer, "MSG strategy.test.control 1 {}\r\n", request.len()).unwrap();
        writer.write_all(request).unwrap();
        writer.write_all(b"\r\n").unwrap();
        let pending = command_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the control request arrives");
        drop(pending);

        // Stopped, the listener returns once its connection ends.
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        drop((reader, writer));
        listener_thread.join().unwrap();
    }

    /// Two distinct strategy IDs that normalize to the same default control
    /// subject (e.g. `Strategy:btc-mm` and `Strategy:btc_mm`) must not act on
    /// or reply to each other's control commands, and commands missing
    /// `strategy_id` must be rejected.
    #[test]
    fn control_listener_ignores_other_strategy_ids_and_rejects_missing_strategy_id() {
        use std::io::{BufRead, BufReader, Write};
        assert_eq!(
            default_control_subject("Strategy:btc-mm"),
            default_control_subject("Strategy:btc_mm")
        );
        let shared_subject = default_control_subject("Strategy:btc-mm");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (command_tx, command_rx) = mpsc::sync_channel(4);
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let listener_thread = {
            let stop = std::sync::Arc::clone(&stop);
            let subject = shared_subject.clone();
            std::thread::spawn(move || {
                control_loop_with(
                    addr,
                    "Strategy:btc-mm".to_owned(),
                    subject,
                    command_tx,
                    Duration::from_millis(10),
                    Duration::from_secs(2),
                    move || stop.load(std::sync::atomic::Ordering::Relaxed),
                )
            })
        };

        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer.write_all(b"INFO {}\r\n").unwrap();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line.trim_end() == "PING" {
                break;
            }
        }

        // 1. Command addressed to the colliding sibling strategy is ignored
        //    completely (not dispatched and no reply published).
        let other = br#"{"strategy_id":"Strategy:btc_mm","command":"set_mode","mode":"Normal"}"#;
        write!(
            writer,
            "MSG {shared_subject} 1 _INBOX.other {}\r\n",
            other.len()
        )
        .unwrap();
        writer.write_all(other).unwrap();
        writer.write_all(b"\r\n").unwrap();

        // 2. Command missing strategy_id is rejected and not dispatched.
        let missing = br#"{"command":"set_mode","mode":"Stopped"}"#;
        write!(
            writer,
            "MSG {shared_subject} 1 _INBOX.missing {}\r\n",
            missing.len()
        )
        .unwrap();
        writer.write_all(missing).unwrap();
        writer.write_all(b"\r\n").unwrap();

        let mut pub_line = String::new();
        reader.read_line(&mut pub_line).unwrap();
        // The first reply must be for _INBOX.missing, proving _INBOX.other got no reply.
        assert!(
            pub_line.starts_with("PUB _INBOX.missing "),
            "unexpected reply line: {pub_line}"
        );
        let mut payload_line = String::new();
        reader.read_line(&mut payload_line).unwrap();
        let rejected: serde_json::Value = serde_json::from_str(payload_line.trim_end()).unwrap();
        assert_eq!(rejected["accepted"], false);
        assert!(
            rejected["message"]
                .as_str()
                .unwrap()
                .contains("missing strategy_id"),
            "{rejected}"
        );
        assert!(command_rx.try_recv().is_err());

        // 3. Command addressed to this exact strategy_id is dispatched and replied to.
        let matching =
            br#"{"strategy_id":"Strategy:btc-mm","command":"set_mode","mode":"Stopped"}"#;
        write!(
            writer,
            "MSG {shared_subject} 1 _INBOX.match {}\r\n",
            matching.len()
        )
        .unwrap();
        writer.write_all(matching).unwrap();
        writer.write_all(b"\r\n").unwrap();

        let pending = command_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("matching control command is dispatched");
        assert!(matches!(
            pending.command,
            StrategyControlCommand::SetMode { ref mode } if mode == "Stopped"
        ));
        pending
            .response_tx
            .send(StrategyControlResponse {
                accepted: true,
                message: "mode updated".to_owned(),
                status: None,
            })
            .unwrap();

        pub_line.clear();
        reader.read_line(&mut pub_line).unwrap();
        assert!(
            pub_line.starts_with("PUB _INBOX.match "),
            "unexpected reply line: {pub_line}"
        );
        payload_line.clear();
        reader.read_line(&mut payload_line).unwrap();
        let accepted: serde_json::Value = serde_json::from_str(payload_line.trim_end()).unwrap();
        assert_eq!(accepted["accepted"], true);

        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        drop((reader, writer));
        listener_thread.join().unwrap();
    }

    #[test]
    fn session_id_reads_as_strategy_start_time_and_process() {
        let started_at = chrono::DateTime::from_timestamp(1_795_361_412, 999_000_000).unwrap();
        assert_eq!(
            session_id_at("Strategy:kuru2_monusdc", started_at, 4242),
            "kuru2_monusdc-20261122T153012Z-4242"
        );
    }

    /// The file is the durable copy, so it has to survive the case the NATS
    /// publish does not: an unreachable server.
    #[test]
    fn log_batches_reach_the_file_even_with_nats_down() {
        let dir = std::env::temp_dir().join(format!(
            "monte-telemetry-loop-{}-{}",
            std::process::id(),
            now_unix_nanos()
        ));
        let (tx, rx) = mpsc::sync_channel(8);
        let log_file = log_file::StrategyLogFile::open(&dir.join("s1.jsonl")).unwrap();
        let worker = thread::spawn(move || {
            telemetry_loop(
                // Port 1 refuses, so every publish fails and the loop only ever
                // gets as far as the file.
                "127.0.0.1:1".to_owned(),
                "strategy.test.status".to_owned(),
                "strategy.test.log".to_owned(),
                Some(log_file),
                rx,
            )
        });

        tx.send(TelemetryMessage::Log(batch(1, StrategyLogKind::Ack)))
            .unwrap();
        tx.send(TelemetryMessage::Log(batch(2, StrategyLogKind::Fill)))
            .unwrap();
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        tx.send(TelemetryMessage::Flush(ack_tx)).unwrap();
        ack_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(tx);
        worker.join().unwrap();

        let body = std::fs::read_to_string(dir.join("s1.jsonl")).unwrap();
        let lines: Vec<serde_json::Value> = body
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["sequence"], 1);
        assert_eq!(lines[0]["kind"], "ack");
        assert_eq!(lines[1]["sequence"], 2);
        assert_eq!(lines[1]["kind"], "fill");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The telemetry connection only publishes, so it answers the server's
    /// pings itself, including while it has nothing to send. The server
    /// closes a connection that leaves two unanswered.
    #[test]
    fn the_telemetry_publisher_answers_server_pings_while_idle() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, rx) = mpsc::sync_channel(8);
        let worker = thread::spawn(move || {
            telemetry_loop(
                addr,
                "strategy.test.status".to_owned(),
                "strategy.test.log".to_owned(),
                None,
                rx,
            )
        });
        // The first batch makes the loop connect.
        tx.send(TelemetryMessage::Log(batch(1, StrategyLogKind::Ack)))
            .unwrap();

        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut server = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        server.write_all(b"INFO {}\r\n").unwrap();
        let mut line = String::new();
        while !line.starts_with("PUB strategy.test.log ") {
            line.clear();
            reader.read_line(&mut line).unwrap();
        }
        line.clear();
        reader.read_line(&mut line).unwrap(); // the batch

        server.write_all(b"PING\r\n").unwrap();
        line.clear();
        reader
            .read_line(&mut line)
            .expect("the idle publisher answers in time");
        assert_eq!(line.trim_end(), "PONG");

        drop(tx);
        worker.join().unwrap();
    }
}
