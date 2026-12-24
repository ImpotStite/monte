//! KuCoin UTA public market-data recorder for Spot and linear perpetual
//! futures.
//!
//! Each category (`spot` or `perp`) runs on its own WebSocket connection
//! (`wss://x-push-spot.kucoin.com` for spot, `wss://x-push-futures.kucoin.com`
//! for futures), subscribing to `obu` (`depth: "increment@10ms"`, 500-level
//! in-band snapshot + 10 ms incremental level updates), `obu` (`depth: "1"`,
//! real-time BBO snapshots arbitrated over `increment@10ms` by `C` sequence),
//! and `trade`.
//!
//! A multi-depth local order book per market verifies `increment@10ms` `O`/`C`
//! sequence continuity, resubscribes on a gap to trigger a fresh `snapshot`,
//! and writes a periodic minute book image so replay can seed close to any
//! start time.

mod config;
mod parse;
#[cfg(test)]
mod tests;

use crate::sequenced_obu::{ObuConfig, ParsedMessage, SequencedObuVenue};
use anyhow::Result;
use serde_json::json;
use std::future::Future;
use std::pin::Pin;
use tokio::time::Duration;

struct KucoinVenue;

impl KucoinVenue {
    fn trade_type(category: &str) -> &'static str {
        match category {
            "spot" => "SPOT",
            _ => "FUTURES",
        }
    }

    fn alloc_request_id(next_req_id: &mut u64) -> String {
        let id = *next_req_id;
        *next_req_id = next_req_id.wrapping_add(1);
        id.to_string()
    }
}

impl SequencedObuVenue for KucoinVenue {
    const LABEL: &'static str = "KuCoin";
    const VENUE_ID: &'static str = monte_venues::kucoin::VENUE;
    const EXCHANGE_KEY: &'static str = "kucoin";
    const WRITER_THREAD_NAME: &'static str = "kucoin-avro-writer";
    const PUBLISHER_NAME: &'static str = "kucoin-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../../schemas/kucoin_market_event.avsc");
    /// Matches KuCoin UTA's `pingInterval: 18000` (overridden by welcome frame).
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(18);
    const RECORD_FIRST_UPDATE_ID: bool = true;
    const FIRST_SEQ_LABEL: &'static str = "O";
    const LAST_SEQ_LABEL: &'static str = "C";
    type TradeExtra = parse::KucoinTradeExtra;

    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config::load_config())
    }

    fn parse_message(text: &str) -> Result<ParsedMessage<parse::KucoinTradeExtra>> {
        parse::parse_message(text)
    }

    fn depth_levels(obu_depth: &str) -> u16 {
        match obu_depth {
            "1" => 1,
            _ => 500,
        }
    }

    fn subscribe_messages(
        category: &str,
        obu_depth: &str,
        fast_obu_depth: Option<&str>,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<serde_json::Value> {
        let trade_type = Self::trade_type(category);
        let per_pair = if fast_obu_depth.is_some() { 3 } else { 2 };
        let mut messages = Vec::with_capacity(pairs.len() * per_pair);
        for pair in pairs {
            let obu_id = Self::alloc_request_id(next_req_id);
            messages.push(json!({
                "id": obu_id,
                "action": "SUBSCRIBE",
                "channel": "obu",
                "tradeType": trade_type,
                "symbol": pair,
                "depth": obu_depth,
                "rpiFilter": 0,
            }));
            if let Some(fast_depth) = fast_obu_depth {
                let fast_id = Self::alloc_request_id(next_req_id);
                messages.push(json!({
                    "id": fast_id,
                    "action": "SUBSCRIBE",
                    "channel": "obu",
                    "tradeType": trade_type,
                    "symbol": pair,
                    "depth": fast_depth,
                    "rpiFilter": 0,
                }));
            }
            let trade_id = Self::alloc_request_id(next_req_id);
            messages.push(json!({
                "id": trade_id,
                "action": "SUBSCRIBE",
                "channel": "trade",
                "tradeType": trade_type,
                "symbol": pair,
            }));
        }
        messages
    }

    fn resubscribe_obu_messages(
        category: &str,
        obu_depth: &str,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<serde_json::Value> {
        let trade_type = Self::trade_type(category);
        let mut messages = Vec::with_capacity(pairs.len() * 2);
        for pair in pairs {
            let unsub_id = Self::alloc_request_id(next_req_id);
            messages.push(json!({
                "id": unsub_id,
                "action": "UNSUBSCRIBE",
                "channel": "obu",
                "tradeType": trade_type,
                "symbol": pair,
                "depth": obu_depth,
                "rpiFilter": 0,
            }));
            let sub_id = Self::alloc_request_id(next_req_id);
            messages.push(json!({
                "id": sub_id,
                "action": "SUBSCRIBE",
                "channel": "obu",
                "tradeType": trade_type,
                "symbol": pair,
                "depth": obu_depth,
                "rpiFilter": 0,
            }));
        }
        messages
    }

    fn ping_message(_category: &str, next_req_id: &mut u64) -> serde_json::Value {
        json!({
            "id": Self::alloc_request_id(next_req_id),
            "type": "ping",
        })
    }
}

pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<KucoinVenue>().await
}
