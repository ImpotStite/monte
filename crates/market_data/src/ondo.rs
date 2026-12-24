//! Ondo sends complete depth images and separate aggressor prints.
use crate::{
    level_events::Level, recorded_instruments::load_recorded, recorder_common::rest_client,
    sequenced_obu::*,
};
use anyhow::{Context, Result, bail, ensure};
use monte_core::Side;
use monte_venues::ondo;
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use std::{future::Future, pin::Pin, time::Duration};

const WS: &str = "wss://api.ondoperps.xyz/ws";
async fn config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        "ondo",
        &["ONDO_WS_URL"],
        WS,
        &["ONDO_WS_URL"],
        WS,
        "ONDO_REST_URL",
        ondo::REST,
    )?;
    let ids = load_recorded()?;
    let defs = ondo::definitions(&rest_client("Ondo")?, &common.rest_url, &ids)
        .await
        .map_err(anyhow::Error::msg)?;
    let markets = defs
        .into_iter()
        .map(|d| {
            Ok(MarketConfig {
                category: "perp",
                definition_json: serde_json::to_string(&d)?,
                instrument_symbol: d.instrument.trim_start_matches("ONDO.").into(),
                instrument: d.instrument,
                pair: d.market,
            })
        })
        .collect::<Result<_>>()?;
    Ok(common.into_config("100".into(), None, Some("perp"), markets))
}
#[derive(Deserialize)]
struct Frame<'a> {
    r#type: &'a str,
    channel: Option<&'a str>,
    timestamp: Option<&'a str>,
    sequence: Option<i64>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}
#[derive(Deserialize)]
struct Book<'a> {
    market: &'a str,
    time: &'a str,
    #[serde(borrow)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 2]>,
}
#[derive(Deserialize)]
struct Trade<'a> {
    market: &'a str,
    time: &'a str,
    price: &'a str,
    size: &'a str,
    id: &'a str,
    aggressor_side: &'a str,
}
fn ns(raw: &str) -> Result<i64> {
    chrono::DateTime::parse_from_rfc3339(raw)?
        .timestamp_nanos_opt()
        .context("invalid Ondo timestamp")
}
fn positive(s: &str) -> Result<f64> {
    let n = s.parse::<f64>()?;
    ensure!(n.is_finite() && n > 0.0, "invalid Ondo price or size");
    Ok(n)
}
fn levels(rows: Vec<[&str; 2]>) -> Result<Vec<Level>> {
    rows.into_iter()
        .map(|[p, q]| {
            Ok(Level {
                price: positive(p)?,
                size: positive(q)?,
            })
        })
        .collect()
}
struct Ondo;
impl SequencedObuVenue for Ondo {
    const IMAGES_ONLY: bool = true;
    const SEQUENCED_TRADE_BATCHES: bool = true;
    const LABEL: &'static str = "Ondo Perps";
    const VENUE_ID: &'static str = ondo::VENUE;
    const EXCHANGE_KEY: &'static str = "ondo";
    const WRITER_THREAD_NAME: &'static str = "ondo-avro-writer";
    const PUBLISHER_NAME: &'static str = "ondo-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../schemas/ondo_market_event.avsc");
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(20);
    const FIRST_SEQ_LABEL: &'static str = "sequence";
    const LAST_SEQ_LABEL: &'static str = "sequence";
    type TradeExtra = ();
    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config())
    }
    fn depth_levels(_: &str) -> u16 {
        100
    }
    fn subscribe_messages(
        _: &str,
        _: &str,
        _: Option<&str>,
        pairs: &[String],
        _: &mut u64,
    ) -> Vec<Value> {
        vec![
            json!({"op":"subscribe","channel":"depthBooksPerps","markets":pairs,"limit":100}),
            json!({"op":"subscribe","channel":"tradesPerps","markets":pairs,"numPastTrades":0}),
        ]
    }
    fn resubscribe_obu_messages(_: &str, _: &str, _: &[String], _: &mut u64) -> Vec<Value> {
        vec![]
    }
    fn ping_message(_: &str, _: &mut u64) -> Value {
        json!({"op":"ping"})
    }
    fn parse_message(text: &str) -> Result<ParsedMessage> {
        let f: Frame = serde_json::from_str(text)?;
        match f.r#type {
            "subscribed" | "pong" => return Ok(ParsedMessage::Control),
            "update" => {}
            _ => bail!("Ondo websocket: {text}"),
        }
        // A subscription to a market with no book yet has no sequence.
        if f.channel == Some("depthBooksPerps") && f.sequence.is_none() {
            return Ok(ParsedMessage::Control);
        }
        let seq = f.sequence.context("missing sequence")?;
        let event_timestamp_ns = f.timestamp.map(ns).transpose()?;
        let data = f.data.context("missing data")?.get();
        match f.channel {
            Some("depthBooksPerps") => {
                let [book]: [Book; 1] = serde_json::from_str(data)?;
                Ok(ParsedMessage::Obu(ObuUpdate {
                    pair: book.market.into(),
                    depth: 100,
                    incremental: false,
                    full: true,
                    first_update_id: None,
                    first_seq: seq,
                    last_seq: seq,
                    timestamp_ns: ns(book.time)?,
                    event_timestamp_ns,
                    bids: levels(book.bids)?,
                    asks: levels(book.asks)?,
                }))
            }
            Some("tradesPerps") => Ok(ParsedMessage::Trades(
                serde_json::from_str::<Vec<Trade>>(data)?
                    .into_iter()
                    .map(|t| {
                        Ok(ParsedTrade {
                            pair: t.market.into(),
                            side: match t.aggressor_side {
                                "buy" => Side::Buy,
                                "sell" => Side::Sell,
                                _ => bail!("invalid aggressor"),
                            },
                            price: positive(t.price)?,
                            size: positive(t.size)?,
                            trade_id: t.id.into(),
                            source_sequence: Some(seq),
                            timestamp_ns: ns(t.time)?,
                            event_timestamp_ns,
                            extra: (),
                        })
                    })
                    .collect::<Result<_>>()?,
            )),
            _ => bail!("unexpected Ondo channel"),
        }
    }
}
pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<Ondo>().await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_image_keeps_both_clocks_and_sequence() {
        let ParsedMessage::Obu(book)=Ondo::parse_message(r#"{"type":"update","channel":"depthBooksPerps","sequence":1653147,"timestamp":"2026-12-21T02:40:15.564351301Z","data":[{"market":"BTC-USD.P","time":"2026-12-21T02:40:15.448756423Z","asks":[["45837","1.1058"]],"bids":[["45832","1.0909"]]}]}"#).unwrap() else{panic!()};
        assert!(book.full);
        assert_eq!(book.last_seq, 1653147);
        assert_eq!(book.timestamp_ns, 1797820815448756423);
        assert_eq!(book.event_timestamp_ns, Some(1797820815564351301));
        assert_eq!(book.asks[0].size, 1.1058);
    }
    #[test]
    fn trade_without_publish_time_keeps_execution_time() {
        let frame = r#"{"type":"update","channel":"tradesPerps","sequence":1842,"data":[{"market":"AAPL-USD.P","price":"227.50","size":"5.00","cost":"1137.50","aggressor_side":"buy","time":"2025-03-05T14:30:00Z","id":"70a37d8f972f2494837f9dba8364cbb4"}]}"#;
        let ParsedMessage::Trades(trades) = Ondo::parse_message(frame).unwrap() else {
            panic!()
        };
        assert_eq!(trades[0].event_timestamp_ns, None);
        assert_eq!(trades[0].timestamp_ns, ns("2025-03-05T14:30:00Z").unwrap());
        assert!(Ondo::parse_message(&frame.replace("2025-03-05T14:30:00Z", "invalid")).is_err());
    }

    #[test]
    fn trades_require_a_valid_aggressor() {
        let frame = r#"{"type":"update","channel":"tradesPerps","sequence":40329,"timestamp":"2026-12-21T02:41:05.252894125Z","data":[{"market":"BTC-USD.P","price":"45836","size":"0.001","cost":"45.836","aggressor_side":"sell","time":"2026-12-21T02:41:05.252894125Z","id":"cc0290b78068f76af88c8a9021f1b65e"}]}"#;
        let ParsedMessage::Trades(t) = Ondo::parse_message(frame).unwrap() else {
            panic!()
        };
        assert_eq!(t[0].side, Side::Sell);
        assert_eq!(t[0].price * t[0].size, 45.836);
        assert!(Ondo::parse_message(&frame.replace("sell", "unknown")).is_err());
        assert!(Ondo::parse_message(&frame.replace("0.001", "NaN")).is_err());
    }
}
