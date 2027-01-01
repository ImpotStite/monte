//! Gate (gate.io) public market-data recorder for Spot and USDT-settled
//! perpetual futures.
//!
//! Each category (`spot` or `perp`) runs on its own SBE WebSocket connection
//! (`wss://api.gateio.ws/ws/v4/ws/spot/sbe` for spot,
//! `wss://fx-ws.gateio.ws/v4/ws/usdt/sbe` for USDT perpetuals), subscribing to
//! `<prefix>.obu` (`ob.<PAIR>.50` at 20 ms cadence) and `<prefix>.trades`.
//! Control frames (`subscribe`, `unsubscribe`, `pong`, `error`) arrive as JSON
//! text; market-data pushes arrive as binary SBE frames (overriding the URL to
//! a JSON endpoint still works transparently via the text parser).
//!
//! A local order book per market verifies OBU `U`/`u` sequence continuity,
//! resubscribes on a gap to trigger a fresh `full: true` snapshot, and writes a
//! periodic minute book image so replay can seed close to any start time.

mod config;
mod parse;
mod sbe;
#[cfg(test)]
mod tests;

use crate::sequenced_obu::{ObuConfig, ParsedMessage, SequencedObuVenue};
use anyhow::Result;
use serde_json::json;
use std::future::Future;
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::Duration;

struct GateVenue;

impl GateVenue {
    fn channel_prefix(category: &str) -> &'static str {
        match category {
            "spot" => "spot",
            _ => "futures",
        }
    }

    fn obu_payload(pairs: &[String], obu_depth: &str) -> Vec<String> {
        pairs
            .iter()
            .map(|p| format!("ob.{p}.{obu_depth}"))
            .collect()
    }
}

impl SequencedObuVenue for GateVenue {
    const LABEL: &'static str = "Gate";
    const VENUE_ID: &'static str = monte_venues::gate::VENUE;
    const EXCHANGE_KEY: &'static str = "gate";
    const WRITER_THREAD_NAME: &'static str = "gate-avro-writer";
    const PUBLISHER_NAME: &'static str = "gate-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../../schemas/gate_market_event.avsc");
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(20);
    const RECORD_FIRST_UPDATE_ID: bool = true;
    const FIRST_SEQ_LABEL: &'static str = "U";
    const LAST_SEQ_LABEL: &'static str = "u";
    type TradeExtra = ();

    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config::load_config())
    }

    fn parse_message(text: &str) -> Result<ParsedMessage> {
        parse::parse_message(text)
    }

    fn parse_binary(category: &str, bytes: &[u8]) -> Result<ParsedMessage> {
        let trimmed = bytes.trim_ascii_start();
        if trimmed.starts_with(b"{\"") {
            if let Ok(text) = std::str::from_utf8(trimmed) {
                return parse::parse_message(text);
            }
        }
        sbe::parse_binary(category, bytes)
    }

    fn depth_levels(obu_depth: &str) -> u16 {
        obu_depth.parse::<u16>().unwrap_or(50)
    }

    fn subscribe_messages(
        category: &str,
        obu_depth: &str,
        _fast_obu_depth: Option<&str>,
        pairs: &[String],
        _next_req_id: &mut u64,
    ) -> Vec<serde_json::Value> {
        let prefix = Self::channel_prefix(category);
        let obu_payload = Self::obu_payload(pairs, obu_depth);
        vec![
            json!({
                "time": unix_secs(),
                "channel": format!("{prefix}.obu"),
                "event": "subscribe",
                "payload": obu_payload,
            }),
            json!({
                "time": unix_secs(),
                "channel": format!("{prefix}.trades"),
                "event": "subscribe",
                "payload": pairs,
            }),
        ]
    }

    fn resubscribe_obu_messages(
        category: &str,
        obu_depth: &str,
        pairs: &[String],
        _next_req_id: &mut u64,
    ) -> Vec<serde_json::Value> {
        let prefix = Self::channel_prefix(category);
        let obu_payload = Self::obu_payload(pairs, obu_depth);
        vec![
            json!({
                "time": unix_secs(),
                "channel": format!("{prefix}.obu"),
                "event": "unsubscribe",
                "payload": obu_payload,
            }),
            json!({
                "time": unix_secs(),
                "channel": format!("{prefix}.obu"),
                "event": "subscribe",
                "payload": obu_payload,
            }),
        ]
    }

    fn ping_message(category: &str, _next_req_id: &mut u64) -> serde_json::Value {
        json!({
            "time": unix_secs(),
            "channel": format!("{}.ping", Self::channel_prefix(category)),
        })
    }
}

pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<GateVenue>().await
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
