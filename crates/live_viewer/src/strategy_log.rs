//! Per-strategy order logs. The bot publishes batches of structured entries on
//! `strategy.<id>.log`; the viewer keeps the most recent `LOG_CAPACITY` lines
//! per strategy and notes session restarts and dropped batches inline.

use monte_core::strategy_telemetry::{FeedStatusChange, StrategyModeChange};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};

const LOG_CAPACITY: usize = 2000;

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct StrategyLogBatch {
    pub(crate) strategy_id: String,
    pub(crate) session_id: String,
    pub(crate) sequence: u64,
    #[serde(default)]
    pub(crate) entries: Vec<StrategyLogEntry>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct StrategyLogEntry {
    pub(crate) timestamp_ns: u64,
    pub(crate) kind: String,
    pub(crate) internal_order_id: Option<String>,
    pub(crate) instrument: Option<String>,
    pub(crate) side: Option<String>,
    pub(crate) price: Option<f64>,
    pub(crate) quantity: Option<f64>,
    pub(crate) message: Option<String>,
    pub(crate) transaction_hash: Option<String>,
    /// A reject's reason code; bots from before it was published send none.
    #[serde(default)]
    pub(crate) reject_reason: Option<String>,
    /// The order a modify replaces; older bots send none.
    #[serde(default)]
    pub(crate) replaces_order_id: Option<String>,
    /// The fill a `fill` reports or a `warn` takes back; older bots send none.
    #[serde(default)]
    pub(crate) fill_id: Option<String>,
    #[serde(default)]
    pub(crate) mode_change: Option<StrategyModeChange>,
    #[serde(default)]
    pub(crate) feed_status: Option<FeedStatusChange>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct ViewerLogLine {
    /// Increases across all strategies, so a client can resume after any line.
    pub(crate) id: u64,
    pub(crate) timestamp_ns: u64,
    pub(crate) level: &'static str,
    pub(crate) kind: String,
    /// What to show for a line that is not about an order; blank for one that
    /// is, which the client words from the fields below.
    pub(crate) text: String,
    /// On a `new_session` line, the session that starts there.
    pub(crate) session_id: Option<String>,
    pub(crate) instrument: Option<String>,
    pub(crate) side: Option<String>,
    pub(crate) price: Option<f64>,
    pub(crate) quantity: Option<f64>,
    /// The bot's own words, such as the venue's reason for a reject.
    pub(crate) message: Option<String>,
    pub(crate) internal_order_id: Option<String>,
    pub(crate) transaction_hash: Option<String>,
    /// Carried through so the client can leave a cancel or modify refused
    /// because the order had filled out of its error count.
    pub(crate) reject_reason: Option<String>,
    /// Carried through so the client can follow an order through its modifies.
    pub(crate) replaces_order_id: Option<String>,
    /// Carried through so the client can match a cancelled fill to its fill.
    pub(crate) fill_id: Option<String>,
    pub(crate) mode_change: Option<StrategyModeChange>,
    pub(crate) feed_status: Option<FeedStatusChange>,
}

#[derive(Default)]
pub(crate) struct StrategyLogs {
    by_strategy: BTreeMap<String, StrategyLogState>,
    next_id: u64,
}

struct StrategyLogState {
    session_id: String,
    last_sequence: u64,
    lines: VecDeque<ViewerLogLine>,
}

impl StrategyLogs {
    /// Store a batch and return the lines it added; empty for a replayed batch.
    pub(crate) fn apply(&mut self, batch: StrategyLogBatch) -> Vec<ViewerLogLine> {
        let first_ts = batch.entries.first().map_or(0, |entry| entry.timestamp_ns);
        let mut notes = Vec::new();
        match self.by_strategy.get(&batch.strategy_id) {
            Some(state) if state.session_id == batch.session_id => {
                if batch.sequence <= state.last_sequence {
                    return Vec::new();
                }
                let dropped = batch.sequence - state.last_sequence - 1;
                if dropped > 0 {
                    let text = format!("{dropped} log batch(es) dropped");
                    notes.push(("warn", "note", text, None));
                }
            }
            Some(_) => {
                let session_id = batch.session_id.clone();
                let text = format!("new session {session_id}");
                notes.push(("info", "new_session", text, Some(session_id)));
            }
            None => {}
        }

        let mut added = Vec::with_capacity(notes.len() + batch.entries.len());
        for (level, kind, text, session_id) in notes {
            added.push(ViewerLogLine {
                id: self.next_line_id(),
                timestamp_ns: first_ts,
                level,
                kind: kind.to_owned(),
                text,
                session_id,
                instrument: None,
                side: None,
                price: None,
                quantity: None,
                message: None,
                internal_order_id: None,
                transaction_hash: None,
                reject_reason: None,
                replaces_order_id: None,
                fill_id: None,
                mode_change: None,
                feed_status: None,
            });
        }
        for entry in batch.entries {
            added.push(ViewerLogLine {
                id: self.next_line_id(),
                timestamp_ns: entry.timestamp_ns,
                level: entry_level(&entry),
                text: entry_text(&entry),
                session_id: None,
                kind: entry.kind,
                instrument: entry.instrument,
                side: entry.side,
                price: entry.price,
                quantity: entry.quantity,
                message: entry.message,
                internal_order_id: entry.internal_order_id,
                transaction_hash: entry.transaction_hash,
                reject_reason: entry.reject_reason,
                replaces_order_id: entry.replaces_order_id,
                fill_id: entry.fill_id,
                mode_change: entry.mode_change,
                feed_status: entry.feed_status,
            });
        }

        let state = self
            .by_strategy
            .entry(batch.strategy_id)
            .or_insert_with(|| StrategyLogState {
                session_id: String::new(),
                last_sequence: 0,
                lines: VecDeque::new(),
            });
        state.session_id = batch.session_id;
        state.last_sequence = batch.sequence;
        state.lines.extend(added.iter().cloned());
        let excess = state.lines.len().saturating_sub(LOG_CAPACITY);
        state.lines.drain(..excess);
        added
    }

    pub(crate) fn lines(&self, strategy_id: &str) -> Vec<ViewerLogLine> {
        self.by_strategy
            .get(strategy_id)
            .map(|state| state.lines.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn next_line_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}

fn entry_level(entry: &StrategyLogEntry) -> &'static str {
    match entry.kind.as_str() {
        "reject" | "cancel_reject" | "modify_reject" | "error" => "error",
        "warn" => "warn",
        // A stopped strategy needs an operator.
        "mode_change" if matches!(&entry.mode_change, Some(change) if change.to == "Stopped") => {
            "error"
        }
        _ => "info",
    }
}

/// `WARN feed ... removed 1 stale bid`. Blank for an order's line, which the
/// client words from its fields.
fn entry_text(entry: &StrategyLogEntry) -> String {
    let message = entry.message.as_deref().unwrap_or_default();
    if let Some(change) = &entry.mode_change {
        let level = entry_level(entry).to_ascii_uppercase();
        let StrategyModeChange { from, to, .. } = change;
        return format!("{level} strategy mode {from} -> {to}: {message}");
    }
    if let Some(status) = &entry.feed_status {
        let instrument = entry.instrument.as_deref().unwrap_or("unknown");
        return if status.valid {
            format!("INFO feed {instrument} valid")
        } else {
            format!(
                "INFO feed {instrument} invalid: {}",
                status.problems.join(", ")
            )
        };
    }
    match entry.kind.as_str() {
        "ack" | "cancel_ack" | "modify_ack" | "submit" | "cancel" | "modify" | "fill"
        | "expired" | "reject" | "cancel_reject" | "modify_reject" => String::new(),
        "error" => format!("ERROR {}", entry.message.as_deref().unwrap_or("unknown")),
        other => format!("{} {message}", other.to_ascii_uppercase()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(kind: &str, side: &str, price: f64, quantity: f64) -> StrategyLogEntry {
        StrategyLogEntry {
            timestamp_ns: 1,
            kind: kind.to_owned(),
            internal_order_id: Some("Strategy:test|Quoter:q1|buy|1".to_owned()),
            instrument: Some("KURU1.MONUSDC".to_owned()),
            side: Some(side.to_owned()),
            price: Some(price),
            quantity: Some(quantity),
            message: None,
            transaction_hash: None,
            reject_reason: None,
            replaces_order_id: None,
            fill_id: None,
            mode_change: None,
            feed_status: None,
        }
    }

    fn batch(session: &str, sequence: u64, entries: Vec<StrategyLogEntry>) -> StrategyLogBatch {
        StrategyLogBatch {
            strategy_id: "Strategy:test".to_owned(),
            session_id: session.to_owned(),
            sequence,
            entries,
        }
    }

    /// The client words an order's line, so it gets the fields and no text.
    #[test]
    fn order_lines_are_sent_as_fields() {
        for kind in [
            "ack",
            "cancel_ack",
            "modify_ack",
            "submit",
            "cancel",
            "modify",
            "fill",
            "expired",
            "reject",
            "cancel_reject",
            "modify_reject",
        ] {
            let mut order = entry(kind, "buy", 0.0341, 120.0);
            order.message = Some("why".to_owned());
            let lines = StrategyLogs::default().apply(batch("s1", 1, vec![order]));
            let json = serde_json::to_value(&lines[0]).unwrap();
            assert_eq!(json["text"], "", "{kind}");
            assert_eq!(json["price"], 0.0341);
            assert_eq!(json["quantity"], 120.0);
            assert_eq!(json["message"], "why");
            let rejected = kind.ends_with("reject");
            assert_eq!(json["level"], if rejected { "error" } else { "info" });
        }
    }

    #[test]
    fn other_lines_are_sent_as_text() {
        for (kind, text) in [
            ("error", "ERROR nonce too low"),
            // A feed repairing its book is a warning, which "Errors only" keeps.
            ("warn", "WARN nonce too low"),
            // A stale feed recovering is news, not a failure.
            ("info", "INFO nonce too low"),
        ] {
            let mut other = entry(kind, "", 0.0, 0.0);
            other.message = Some("nonce too low".to_owned());
            assert_eq!(entry_text(&other), text);
            assert_eq!(entry_level(&other), kind);
        }
    }

    #[test]
    fn mode_changes_and_feed_statuses_are_sent_as_fields_and_text() {
        let line = |json| {
            let entry = serde_json::from_value(json).unwrap();
            let lines = StrategyLogs::default().apply(batch("s1", 1, vec![entry]));
            serde_json::to_value(&lines[0]).unwrap()
        };
        let mode = |to| {
            line(serde_json::json!({
                "timestamp_ns": 1, "kind": "mode_change", "message": "set by control command",
                "mode_change": {"from": "Normal", "to": to, "reason": "control_command"}
            }))
        };
        let stopped = mode("Stopped");
        assert_eq!(
            stopped["text"],
            "ERROR strategy mode Normal -> Stopped: set by control command"
        );
        assert_eq!(stopped["level"], "error");
        assert_eq!(stopped["mode_change"]["reason"], "control_command");
        assert_eq!(mode("ReducePosition")["level"], "info");

        let feed = |valid, problems: &[&str]| {
            line(serde_json::json!({
                "timestamp_ns": 1, "kind": "feed_status", "instrument": "KURU2.MONUSDC",
                "feed_status": {"valid": valid, "problems": problems}
            }))
        };
        let invalid = feed(false, &["stale", "gapped"]);
        assert_eq!(
            invalid["text"],
            "INFO feed KURU2.MONUSDC invalid: stale, gapped"
        );
        assert_eq!(invalid["level"], "info");
        assert_eq!(invalid["instrument"], "KURU2.MONUSDC");
        assert_eq!(invalid["feed_status"]["valid"], false);
        assert_eq!(feed(true, &[])["text"], "INFO feed KURU2.MONUSDC valid");
    }

    /// The client colours a line from `kind` and `side`, so both have to
    /// survive into the serialized line.
    #[test]
    fn lines_carry_the_side_the_client_colours_by() {
        let mut logs = StrategyLogs::default();
        let lines = logs.apply(batch(
            "s1",
            1,
            vec![
                entry("submit", "buy", 1.0, 1.0),
                entry("cancel", "sell", 2.0, 2.0),
            ],
        ));

        assert_eq!(
            lines
                .iter()
                .map(|line| (line.kind.as_str(), line.side.as_deref()))
                .collect::<Vec<_>>(),
            vec![("submit", Some("buy")), ("cancel", Some("sell"))]
        );
        let json = serde_json::to_value(&lines[1]).unwrap();
        assert_eq!(json["side"], "sell");
        assert_eq!(json["kind"], "cancel");
    }

    /// The client counts errors by a reject's reason, so it reaches the line;
    /// a bot that publishes none still parses.
    #[test]
    fn lines_carry_the_reject_reason_the_client_counts_by() {
        let filled: StrategyLogEntry = serde_json::from_value(serde_json::json!({
            "timestamp_ns": 1,
            "kind": "cancel_reject",
            "message": "order already filled",
            "reject_reason": "order_already_filled"
        }))
        .unwrap();
        let older: StrategyLogEntry = serde_json::from_value(serde_json::json!({
            "timestamp_ns": 1,
            "kind": "cancel_reject",
            "message": "order already filled"
        }))
        .unwrap();
        let mut logs = StrategyLogs::default();
        let lines = logs.apply(batch("s1", 1, vec![filled, older]));
        assert_eq!(
            lines[0].reject_reason.as_deref(),
            Some("order_already_filled")
        );
        assert_eq!(
            serde_json::to_value(&lines[0]).unwrap()["reject_reason"],
            "order_already_filled"
        );
        assert_eq!(lines[1].reject_reason, None);
    }

    /// The client draws an order's history from these; a bot that publishes
    /// neither still parses.
    #[test]
    fn lines_carry_the_ids_that_link_orders_and_fills() {
        let parse = |json| serde_json::from_value::<StrategyLogEntry>(json).unwrap();
        let modify = parse(serde_json::json!({
            "timestamp_ns": 1, "kind": "modify_ack", "replaces_order_id": "buy|1"
        }));
        let fill = parse(serde_json::json!({
            "timestamp_ns": 1, "kind": "fill", "fill_id": "f1"
        }));
        let older = parse(serde_json::json!({"timestamp_ns": 1, "kind": "modify_ack"}));
        let lines = StrategyLogs::default().apply(batch("s1", 1, vec![modify, fill, older]));
        let json = serde_json::to_value(&lines).unwrap();
        assert_eq!(json[0]["replaces_order_id"], "buy|1");
        assert_eq!(json[1]["fill_id"], "f1");
        assert!(json[2]["replaces_order_id"].is_null());
        assert!(json[2]["fill_id"].is_null());
    }

    #[test]
    fn lines_carry_the_instrument_the_client_links_by() {
        let mut order = entry("submit", "buy", 1.0, 1.0);
        order.instrument = Some("UNIV3.8453.ETHUSDC_500".to_owned());
        let lines = StrategyLogs::default().apply(batch("s1", 1, vec![order]));
        let json = serde_json::to_value(&lines[0]).unwrap();
        assert_eq!(json["instrument"], "UNIV3.8453.ETHUSDC_500");
    }

    #[test]
    fn notes_have_no_side_to_colour_by() {
        let mut logs = StrategyLogs::default();
        logs.apply(batch("s1", 1, vec![entry("submit", "buy", 1.0, 1.0)]));
        let restart = logs.apply(batch("s2", 1, vec![entry("submit", "buy", 1.0, 1.0)]));

        assert_eq!(restart[0].side, None);
    }

    #[test]
    fn notes_dropped_batches_and_new_sessions_and_skips_replays() {
        let mut logs = StrategyLogs::default();
        let submit = || vec![entry("submit", "buy", 1.0, 1.0)];
        assert_eq!(logs.apply(batch("s1", 1, submit())).len(), 1);
        assert!(logs.apply(batch("s1", 1, submit())).is_empty());

        let gap = logs.apply(batch("s1", 4, submit()));
        assert_eq!(gap[0].text, "2 log batch(es) dropped");
        assert_eq!(gap[0].level, "warn");
        assert_eq!(gap[0].kind, "note");

        let restart = logs.apply(batch("s2", 1, submit()));
        assert_eq!(restart[0].text, "new session s2");
        assert_eq!(restart[0].kind, "new_session");
        assert_eq!(restart[0].session_id.as_deref(), Some("s2"));
        assert_eq!(restart[1].session_id, None);

        let lines = logs.lines("Strategy:test");
        assert_eq!(lines.len(), 5);
        assert!(lines.windows(2).all(|pair| pair[0].id < pair[1].id));
    }

    #[test]
    fn keeps_only_the_most_recent_lines() {
        let mut logs = StrategyLogs::default();
        for sequence in 1..=(LOG_CAPACITY as u64 + 5) {
            logs.apply(batch(
                "s1",
                sequence,
                vec![entry("submit", "buy", 1.0, 1.0)],
            ));
        }
        let lines = logs.lines("Strategy:test");
        assert_eq!(lines.len(), LOG_CAPACITY);
        assert_eq!(lines[0].id, 6);
    }
}
