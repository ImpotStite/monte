//! Bullet perpetual futures public WebSocket recorder (`@depth100` + `@aggTrade`).
//!
//! Each `depthUpdate` carries `mt: "s"` (full top-100 snapshot, accepted
//! unconditionally even when `u` resets) or `mt: "u"` (incremental delta with
//! absolute level sizes where `"0"` removes a level, including a level pushed
//! outside the top 100). Deltas must satisfy `pu == previous u` and `u > previous u`;
//! empty updates still advance `u`. On a mismatch the book is cleared, an empty
//! snapshot marker is emitted, and the recorder unsubscribes and resubscribes
//! `@depth100`.
//!
//! Public connections close after 21.6–26.4 hours (`max_duration`); routine
//! reconnect clears every book and waits for new snapshots.
use crate::{
    level_events::{Level, TradeExtra},
    recorded_instruments::load_recorded,
    recorder_common::rest_client,
    sequenced_obu::*,
};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::types::Value as Avro;
use monte_core::Side;
use monte_venues::bullet;
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use std::{future::Future, pin::Pin, time::Duration};

const WS: &str = "wss://tradingapi.bullet.xyz/ws";
/// Top 100 levels per side, the deepest public `@depth` tier.
const DEPTH: u16 = 100;
/// Bullet allows 1,000 active subscriptions per connection, and each market
/// takes two topics (`@depth100` and `@aggTrade`).
const MAX_MARKETS: usize = 500;

async fn config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        "bullet",
        &["BULLET_WS_URL"],
        WS,
        &["BULLET_WS_URL"],
        WS,
        "BULLET_REST_URL",
        bullet::REST,
    )?;
    let ids = load_recorded()?;
    ensure!(
        ids.len() <= MAX_MARKETS,
        "Bullet allows {MAX_MARKETS} markets per connection, not {}",
        ids.len()
    );
    let markets = bullet::definitions(&rest_client("Bullet")?, &common.rest_url, &ids)
        .await
        .map_err(anyhow::Error::msg)?
        .into_iter()
        .map(|definition| {
            Ok(MarketConfig {
                category: "perp",
                definition_json: serde_json::to_string(&definition)?,
                instrument_symbol: definition.instrument["BULLET.".len()..].into(),
                instrument: definition.instrument,
                pair: definition.symbol,
            })
        })
        .collect::<Result<_>>()?;
    Ok(common.into_config(DEPTH.to_string(), None, Some("perp"), markets))
}

#[derive(Deserialize)]
struct Envelope<'a> {
    e: Option<&'a str>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct DepthUpdate<'a> {
    #[serde(rename = "E")]
    event_time_us: i64,
    #[serde(rename = "T")]
    chain_time_us: i64,
    s: &'a str,
    #[serde(rename = "U")]
    first_update_id: i64,
    u: i64,
    pu: i64,
    mt: &'a str,
    #[serde(borrow)]
    b: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    a: Vec<[&'a str; 2]>,
}

#[derive(Deserialize)]
struct AggTrade<'a> {
    #[serde(rename = "E")]
    event_time_us: i64,
    #[serde(rename = "T")]
    trade_time_us: i64,
    s: &'a str,
    a: u64,
    p: &'a str,
    q: &'a str,
    m: bool,
    #[serde(default)]
    th: &'a str,
}

#[derive(Deserialize)]
struct Ack<'a> {
    result: &'a str,
}

#[derive(Deserialize)]
struct Status<'a> {
    status: &'a str,
    reason: Option<&'a str>,
}

fn us_to_ns(value: i64) -> Result<i64> {
    ensure!(value > 0, "invalid Bullet microsecond timestamp {value}");
    value
        .checked_mul(1_000)
        .context("Bullet timestamp overflow")
}

fn decimal(raw: &str, allow_zero: bool) -> Result<f64> {
    let value: f64 = raw
        .parse()
        .with_context(|| format!("invalid Bullet decimal {raw}"))?;
    ensure!(
        value.is_finite() && (value > 0.0 || (allow_zero && value == 0.0)),
        "invalid Bullet price or size {raw}"
    );
    Ok(value)
}

fn levels(rows: Vec<[&str; 2]>, allow_zero_size: bool) -> Result<Vec<Level>> {
    rows.into_iter()
        .map(|[price, size]| {
            Ok(Level {
                price: decimal(price, false)?,
                size: decimal(size, allow_zero_size)?,
            })
        })
        .collect()
}

#[derive(Debug, PartialEq)]
struct BulletTradeExtra {
    tx_hash: String,
}

impl TradeExtra for BulletTradeExtra {
    // One socket read may include trades with different execution times.
    // Keep each trade's own header so live Signals group them as replay does.
    fn live_public_trade(
        &self,
        trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        Some(monte_feed::PublicTradeUpdate::TradeUpdate(trade))
    }

    fn avro_fields(self) -> Vec<(String, Avro)> {
        vec![("txHash".into(), Avro::String(self.tx_hash))]
    }
}

struct Bullet;

impl SequencedObuVenue for Bullet {
    const CHECK_PREV_SEQUENCE: bool = true;
    const CLEAR_BOOK_BEFORE_FIRST_TRADE: bool = true;
    // Bullet can pause one market's depth while the socket stays busy.
    const BOOK_SILENCE_WARNING: Option<Duration> = Some(Duration::from_secs(60));
    // `@aggTrade` streams live executions without subscription history.
    const FILTER_SUBSCRIPTION_HISTORY: bool = false;
    const RECONNECT: bool = true;
    const LABEL: &'static str = "Bullet";
    const VENUE_ID: &'static str = bullet::VENUE;
    const EXCHANGE_KEY: &'static str = "bullet";
    const WRITER_THREAD_NAME: &'static str = "bullet-avro-writer";
    const PUBLISHER_NAME: &'static str = "bullet-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../schemas/bullet_market_event.avsc");
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(20);
    const FIRST_SEQ_LABEL: &'static str = "pu";
    const LAST_SEQ_LABEL: &'static str = "u";
    type TradeExtra = BulletTradeExtra;

    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config())
    }

    fn depth_levels(_: &str) -> u16 {
        DEPTH
    }

    fn subscribe_messages(
        _: &str,
        obu_depth: &str,
        _: Option<&str>,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<Value> {
        let id = *next_req_id;
        *next_req_id += 1;
        let params: Vec<String> = pairs
            .iter()
            .flat_map(|symbol| {
                [
                    format!("{symbol}@depth{obu_depth}"),
                    format!("{symbol}@aggTrade"),
                ]
            })
            .collect();
        vec![json!({"method": "SUBSCRIBE", "id": id, "params": params})]
    }

    fn resubscribe_obu_messages(
        _: &str,
        obu_depth: &str,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<Value> {
        let unsub_id = *next_req_id;
        *next_req_id += 1;
        let sub_id = *next_req_id;
        *next_req_id += 1;
        let params: Vec<String> = pairs
            .iter()
            .map(|symbol| format!("{symbol}@depth{obu_depth}"))
            .collect();
        vec![
            json!({"method": "UNSUBSCRIBE", "id": unsub_id, "params": params}),
            json!({"method": "SUBSCRIBE", "id": sub_id, "params": params}),
        ]
    }

    fn ping_message(_: &str, next_req_id: &mut u64) -> Value {
        let id = *next_req_id;
        *next_req_id += 1;
        json!({"method": "PING", "id": id})
    }

    fn parse_message(text: &str) -> Result<ParsedMessage<BulletTradeExtra>> {
        let env: Envelope = serde_json::from_str(text)?;
        if env.error.is_some() {
            return Ok(ParsedMessage::Error(text.into()));
        }
        match env.e {
            Some("depthUpdate") => {
                let d: DepthUpdate = serde_json::from_str(text)?;
                let full = match d.mt {
                    "s" => true,
                    "u" => false,
                    other => bail!("unknown Bullet depthUpdate mt {other}"),
                };
                // `pu` proves continuity, so a delta may span several updates.
                ensure!(
                    d.pu >= 0 && (0..=d.u).contains(&d.first_update_id),
                    "invalid Bullet depthUpdate ids U={} u={} pu={}",
                    d.first_update_id,
                    d.u,
                    d.pu
                );
                Ok(ParsedMessage::Obu(ObuUpdate {
                    pair: d.s.into(),
                    depth: DEPTH,
                    incremental: true,
                    full,
                    first_update_id: None,
                    first_seq: d.pu,
                    last_seq: d.u,
                    timestamp_ns: us_to_ns(d.chain_time_us)?,
                    event_timestamp_ns: Some(us_to_ns(d.event_time_us)?),
                    bids: levels(d.b, !full)?,
                    asks: levels(d.a, !full)?,
                }))
            }
            Some("aggTrade") => {
                let t: AggTrade = serde_json::from_str(text)?;
                // `m: true` means the buyer was the maker, so the aggressor sold.
                let side = if t.m { Side::Sell } else { Side::Buy };
                Ok(ParsedMessage::Trades(vec![ParsedTrade {
                    pair: t.s.into(),
                    side,
                    price: decimal(t.p, false)?,
                    size: decimal(t.q, false)?,
                    trade_id: t.a.to_string(),
                    source_sequence: None,
                    timestamp_ns: us_to_ns(t.trade_time_us)?,
                    event_timestamp_ns: Some(us_to_ns(t.event_time_us)?),
                    extra: BulletTradeExtra {
                        tx_hash: t.th.into(),
                    },
                }]))
            }
            Some("subscribe") | Some("unsubscribe") => {
                let ack: Ack = serde_json::from_str(text)?;
                if ack.result == "success" {
                    Ok(ParsedMessage::Control)
                } else {
                    Ok(ParsedMessage::Error(text.into()))
                }
            }
            Some("pong") => Ok(ParsedMessage::Control),
            Some("status") => {
                let st: Status = serde_json::from_str(text)?;
                match st.status {
                    "connected" => Ok(ParsedMessage::Control),
                    "disconnecting" => {
                        eprintln!(
                            "Bullet websocket disconnecting (reason: {})",
                            st.reason.unwrap_or("unspecified")
                        );
                        Ok(ParsedMessage::Control)
                    }
                    _ => Ok(ParsedMessage::Error(text.into())),
                }
            }
            _ => Ok(ParsedMessage::Error(text.into())),
        }
    }
}

pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<Bullet>().await
}

#[cfg(test)]
#[path = "bullet_tests.rs"]
mod tests;
