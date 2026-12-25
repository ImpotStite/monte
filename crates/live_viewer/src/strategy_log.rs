//! Per-strategy order logs. The bot publishes batches of structured entries on
//! `strategy.<id>.log`; the viewer keeps the most recent `LOG_CAPACITY` lines
//! per strategy, formatted for display, and notes session restarts and dropped
//! batches inline.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};

const LOG_CAPACITY: usize = 2000;
/// Longest suffix first, so `AUSD` is not read as `A` + `USD`.
const QUOTE_SYMBOLS: &[&str] = &["AUSD", "USDC", "USDT", "USD"];
/// The venues that can quote in AUSD. On any other, `NVDAUSD` is NVDA in USD.
const AUSD_VENUES: &[&str] = &["CRYSTAL", "KURU", "KURU1", "KURU2", "PERPL"];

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
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct ViewerLogLine {
    /// Increases across all strategies, so a client can resume after any line.
    pub(crate) id: u64,
    pub(crate) timestamp_ns: u64,
    pub(crate) level: &'static str,
    pub(crate) kind: String,
    pub(crate) text: String,
    /// Carried through so the client can link a transaction on its own chain.
    pub(crate) instrument: Option<String>,
    /// Carried through so the client can colour a line by side without
    /// re-parsing `text`.
    pub(crate) side: Option<String>,
    pub(crate) internal_order_id: Option<String>,
    pub(crate) transaction_hash: Option<String>,
    /// Carried through so the client can leave a cancel or modify refused
    /// because the order had filled out of its error count.
    pub(crate) reject_reason: Option<String>,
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
                    notes.push(("warn", format!("{dropped} log batch(es) dropped")));
                }
            }
            Some(_) => notes.push(("info", format!("new session {}", batch.session_id))),
            None => {}
        }

        let mut added = Vec::with_capacity(notes.len() + batch.entries.len());
        for (level, text) in notes {
            added.push(ViewerLogLine {
                id: self.next_line_id(),
                timestamp_ns: first_ts,
                level,
                kind: "note".to_owned(),
                text,
                instrument: None,
                side: None,
                internal_order_id: None,
                transaction_hash: None,
                reject_reason: None,
            });
        }
        for entry in batch.entries {
            added.push(ViewerLogLine {
                id: self.next_line_id(),
                timestamp_ns: entry.timestamp_ns,
                level: entry_level(&entry.kind),
                text: format_entry(&entry),
                kind: entry.kind,
                instrument: entry.instrument,
                side: entry.side,
                internal_order_id: entry.internal_order_id,
                transaction_hash: entry.transaction_hash,
                reject_reason: entry.reject_reason,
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

fn entry_level(kind: &str) -> &'static str {
    match kind {
        "reject" | "cancel_reject" | "modify_reject" | "error" => "error",
        "warn" => "warn",
        _ => "info",
    }
}

/// `ACK SUB Bid 120 MON @ 0.0341 USDC`; rejects prefix `REJ` instead and
/// append the reason.
pub(crate) fn format_entry(entry: &StrategyLogEntry) -> String {
    let (action, rejected) = match entry.kind.as_str() {
        "ack" => ("ACK SUB", false),
        "cancel_ack" => ("ACK CXL", false),
        "modify_ack" => ("ACK MOD", false),
        // Bots that log the action itself rather than the venue's ack.
        "submit" => ("SUB", false),
        "cancel" => ("CXL", false),
        "modify" => ("MOD", false),
        "fill" => ("FILL", false),
        "reject" => ("SUB", true),
        "cancel_reject" => ("CXL", true),
        "modify_reject" => ("MOD", true),
        "error" => {
            return format!("ERROR {}", entry.message.as_deref().unwrap_or("unknown"));
        }
        other => {
            return format!(
                "{} {}",
                other.to_ascii_uppercase(),
                entry.message.as_deref().unwrap_or_default()
            );
        }
    };
    let order = match entry.instrument.as_deref() {
        Some(instrument) => {
            let (base, quote) = split_symbol(instrument);
            let side = match entry.side.as_deref() {
                Some("buy") => "Bid",
                Some("sell") => "Ask",
                _ => "?",
            };
            format!(
                "{action} {side} {} {base} @ {} {quote}",
                format_number(entry.quantity),
                format_number(entry.price),
            )
            .trim_end()
            .to_owned()
        }
        // An order the bot no longer knows: name it by id instead.
        None => format!(
            "{action} {}",
            entry
                .internal_order_id
                .as_deref()
                .unwrap_or("unknown order")
        ),
    };
    if rejected {
        format!(
            "REJ {order}: {}",
            entry.message.as_deref().unwrap_or("no reason")
        )
    } else {
        order
    }
}

/// `KURU1.MONUSDC` -> (`MON`, `USDC`); perpetuals drop their trailing `P`.
pub(crate) fn split_symbol(instrument: &str) -> (String, String) {
    let symbol = instrument.rsplit('.').next().unwrap_or(instrument);
    let venue = instrument.split('.').next().unwrap_or_default();
    for candidate in [symbol, symbol.strip_suffix('P').unwrap_or(symbol)] {
        for quote in QUOTE_SYMBOLS {
            if let Some(base) = candidate.strip_suffix(quote)
                && !base.is_empty()
                && (*quote != "AUSD" || AUSD_VENUES.contains(&venue))
            {
                return (base.to_owned(), (*quote).to_owned());
            }
        }
    }
    (symbol.to_owned(), String::new())
}

fn format_number(value: Option<f64>) -> String {
    let Some(value) = value.filter(|value| value.is_finite()) else {
        return "?".to_owned();
    };
    // At least five significant digits, so neighbouring ticks stay apart.
    let decimals = match value.abs() {
        0.0 => 8,
        abs => (4 - abs.log10().floor() as i32).clamp(8, 20) as usize,
    };
    let text = format!("{value:.decimals$}");
    let text = text.trim_end_matches('0').trim_end_matches('.');
    if text == "-0" { "0" } else { text }.to_owned()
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

    #[test]
    fn formats_orders_with_base_and_quote() {
        assert_eq!(
            format_entry(&entry("submit", "buy", 0.0341, 120.0)),
            "SUB Bid 120 MON @ 0.0341 USDC"
        );
        assert_eq!(
            format_entry(&entry("cancel", "sell", 0.0345000000001, 12.5)),
            "CXL Ask 12.5 MON @ 0.0345 USDC"
        );
        assert_eq!(
            format_entry(&entry("fill", "sell", 0.0345, 3.0)),
            "FILL Ask 3 MON @ 0.0345 USDC"
        );
    }

    #[test]
    fn formats_acks_like_the_order_they_ack() {
        assert_eq!(
            format_entry(&entry("ack", "buy", 0.0341, 120.0)),
            "ACK SUB Bid 120 MON @ 0.0341 USDC"
        );
        assert_eq!(
            format_entry(&entry("cancel_ack", "sell", 0.0345, 12.5)),
            "ACK CXL Ask 12.5 MON @ 0.0345 USDC"
        );
        let mut modify = entry("modify_ack", "buy", 0.0342, 100.0);
        modify.message = Some("replaces Strategy:test|Quoter:q1|buy|1".to_owned());
        assert_eq!(format_entry(&modify), "ACK MOD Bid 100 MON @ 0.0342 USDC");
        let mut rejected = entry("modify_reject", "buy", 0.0342, 100.0);
        rejected.message = Some("transaction reverted: PostOnlyError()".to_owned());
        assert_eq!(
            format_entry(&rejected),
            "REJ MOD Bid 100 MON @ 0.0342 USDC: transaction reverted: PostOnlyError()"
        );
        assert_eq!(entry_level("modify_reject"), "error");
    }

    #[test]
    fn formats_rejects_with_reason() {
        let mut reject = entry("reject", "buy", 0.0341, 120.0);
        reject.message = Some("transaction reverted: PostOnlyError()".to_owned());
        assert_eq!(
            format_entry(&reject),
            "REJ SUB Bid 120 MON @ 0.0341 USDC: transaction reverted: PostOnlyError()"
        );
        let mut unknown = entry("cancel_reject", "buy", 0.0, 0.0);
        unknown.instrument = None;
        unknown.message = Some("order already filled".to_owned());
        assert_eq!(
            format_entry(&unknown),
            "REJ CXL Strategy:test|Quoter:q1|buy|1: order already filled"
        );
        let error = StrategyLogEntry {
            kind: "error".to_owned(),
            message: Some("fatal venue_error: nonce too low".to_owned()),
            ..entry("error", "", 0.0, 0.0)
        };
        assert_eq!(
            format_entry(&error),
            "ERROR fatal venue_error: nonce too low"
        );
        // A stale feed recovering is news, not a failure: neutral level.
        let info = StrategyLogEntry {
            message: Some("feed KURU2.WETHUSDC fresh again: data arrived 1.4s old".to_owned()),
            ..entry("info", "", 0.0, 0.0)
        };
        assert_eq!(
            format_entry(&info),
            "INFO feed KURU2.WETHUSDC fresh again: data arrived 1.4s old"
        );
        // A feed repairing its book is a warning, which "Errors only" keeps.
        let warn = StrategyLogEntry {
            message: Some(
                "feed KURU1.MONUSDC removed 1 stale bid (20 at 0.0215) crossed by a trade at 0.0213"
                    .to_owned(),
            ),
            ..entry("warn", "", 0.0, 0.0)
        };
        assert_eq!(
            format_entry(&warn),
            "WARN feed KURU1.MONUSDC removed 1 stale bid (20 at 0.0215) crossed by a trade at 0.0213"
        );
        assert_eq!(entry_level("info"), "info");
        assert_eq!(entry_level("warn"), "warn");
        assert_eq!(entry_level("error"), "error");
    }

    #[test]
    fn a_very_low_price_keeps_its_digits() {
        assert_eq!(format_number(Some(0.0000039201)), "0.0000039201");
        assert_eq!(format_number(Some(0.00012345)), "0.00012345");
        assert_eq!(format_number(Some(1500.25)), "1500.25");
        assert_eq!(format_number(Some(-0.0)), "0");
    }

    #[test]
    fn splits_spot_and_perp_symbols() {
        let split = |instrument| split_symbol(instrument);
        assert_eq!(split("KURU1.MONUSDC"), ("MON".into(), "USDC".into()));
        assert_eq!(split("KURU1.AUSDUSDC"), ("AUSD".into(), "USDC".into()));
        assert_eq!(split("KURU1.XAUT0USDC"), ("XAUT0".into(), "USDC".into()));
        assert_eq!(split("HYPERLIQUID.BTCUSDCP"), ("BTC".into(), "USDC".into()));
        assert_eq!(split("BINANCE.ETHUSDTP"), ("ETH".into(), "USDT".into()));
        assert_eq!(split("COINBASE.BTCUSD"), ("BTC".into(), "USD".into()));
        assert_eq!(split("QFEX.NVDAUSDP"), ("NVDA".into(), "USD".into()));
        assert_eq!(split("COINBASE.ADAUSD"), ("ADA".into(), "USD".into()));
        assert_eq!(split("KURU2.MONAUSD"), ("MON".into(), "AUSD".into()));
        assert_eq!(split("DB.EQUSM.SPY"), ("SPY".into(), String::new()));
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

        assert_eq!(restart[0].kind, "note");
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

        let restart = logs.apply(batch("s2", 1, submit()));
        assert_eq!(restart[0].text, "new session s2");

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
