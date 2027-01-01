//! BULK sends one initial full book snapshot per subscription, then atomic
//! absolute-size deltas (`sz == 0` removes a level). Deltas carry nanosecond
//! timestamps and no sequence number or checksum, so a message dropped by the
//! venue cannot be detected here; on any connection loss the recorder clears
//! every book, reconnects, and waits for a fresh snapshot.
use crate::{
    level_events::{Level, TradeExtra},
    recorded_instruments::load_recorded,
    recorder_common::rest_client,
    sequenced_obu::*,
};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::types::Value as Avro;
use monte_core::Side;
use monte_venues::bulk;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{future::Future, pin::Pin, time::Duration};

const WS: &str = "wss://mainnet-ws1.bulk.trade";
const DEPTH: u16 = 1000;

async fn config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        "bulk",
        &["BULK_WS_URL"],
        WS,
        &["BULK_WS_URL"],
        WS,
        "BULK_REST_URL",
        bulk::REST,
    )?;
    let ids = load_recorded()?;
    let defs = bulk::definitions(&rest_client("BULK")?, &common.rest_url, &ids)
        .await
        .map_err(anyhow::Error::msg)?;
    let markets = defs
        .into_iter()
        .map(|d| {
            Ok(MarketConfig {
                category: "perp",
                definition_json: serde_json::to_string(&d)?,
                instrument_symbol: d.instrument.trim_start_matches("BULK.").into(),
                instrument: d.instrument,
                pair: d.symbol,
            })
        })
        .collect::<Result<_>>()?;
    Ok(common.into_config(DEPTH.to_string(), None, Some("perp"), markets))
}

#[derive(Deserialize)]
struct Frame<'a> {
    r#type: &'a str,
    #[serde(borrow)]
    data: Option<Data<'a>>,
}

#[derive(Deserialize)]
struct Data<'a> {
    #[serde(borrow)]
    book: Option<Book<'a>>,
    #[serde(borrow)]
    trades: Option<Vec<Trade<'a>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Book<'a> {
    update_type: &'a str,
    symbol: &'a str,
    levels: [Vec<Quote>; 2],
    timestamp: i64,
}

#[derive(Deserialize)]
struct Quote {
    px: f64,
    sz: f64,
}

#[derive(Deserialize)]
struct Trade<'a> {
    s: &'a str,
    px: f64,
    sz: f64,
    time: i64,
    /// `true` when the taker bought.
    side: bool,
    maker: &'a str,
    taker: &'a str,
    maker_fee: f64,
    taker_fee: f64,
    reason_code: i64,
}

fn levels(rows: Vec<Quote>, full: bool) -> Result<Vec<Level>> {
    rows.into_iter()
        .map(|q| {
            ensure!(
                q.px.is_finite() && q.px > 0.0 && q.sz.is_finite(),
                "invalid BULK level"
            );
            ensure!(q.sz > 0.0 || (!full && q.sz == 0.0), "invalid BULK size");
            Ok(Level {
                price: q.px,
                size: q.sz,
            })
        })
        .collect()
}

#[derive(Debug, PartialEq)]
struct Extra {
    maker: String,
    taker: String,
    maker_fee: f64,
    taker_fee: f64,
    reason_code: i64,
}

impl TradeExtra for Extra {
    fn live_public_trade(
        &self,
        trade_update: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        Some(monte_feed::PublicTradeUpdate::Bulk(
            monte_feed::BulkTradeUpdate {
                trade_update,
                maker: self.maker.clone(),
                taker: self.taker.clone(),
                maker_fee: self.maker_fee,
                taker_fee: self.taker_fee,
                reason_code: self.reason_code,
            },
        ))
    }

    fn avro_fields(self) -> Vec<(String, Avro)> {
        vec![
            ("maker".into(), Avro::String(self.maker)),
            ("taker".into(), Avro::String(self.taker)),
            ("makerFee".into(), Avro::Double(self.maker_fee)),
            ("takerFee".into(), Avro::Double(self.taker_fee)),
            ("reasonCode".into(), Avro::Long(self.reason_code)),
        ]
    }
}

struct Bulk;

impl SequencedObuVenue for Bulk {
    const CLEAR_BOOK_BEFORE_FIRST_TRADE: bool = true;
    const BOOK_SEQUENCE_IS_TIME: bool = true;
    const BOOK_SILENCE_WARNING: Option<Duration> = Some(Duration::from_secs(60));
    // Public trades stream sends no historical replay on subscribe.
    const FILTER_SUBSCRIPTION_HISTORY: bool = false;
    const LABEL: &'static str = "BULK";
    const VENUE_ID: &'static str = bulk::VENUE;
    const EXCHANGE_KEY: &'static str = "bulk";
    const WRITER_THREAD_NAME: &'static str = "bulk-avro-writer";
    const PUBLISHER_NAME: &'static str = "bulk-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../schemas/bulk_market_event.avsc");
    // The venue pings at the WebSocket transport level every 30 s and rejects a
    // JSON `ping`, so an application heartbeat is never due.
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(10 * 365 * 86_400);
    const FIRST_SEQ_LABEL: &'static str = "none";
    const LAST_SEQ_LABEL: &'static str = "timestamp";
    type TradeExtra = Extra;

    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config())
    }

    fn depth_levels(_: &str) -> u16 {
        DEPTH
    }

    fn subscribe_messages(
        _: &str,
        _: &str,
        _: Option<&str>,
        pairs: &[String],
        _: &mut u64,
    ) -> Vec<Value> {
        let topics: Vec<Value> = pairs
            .iter()
            .flat_map(|pair| {
                ["l2Delta", "trades"].map(|kind| json!({"type": kind, "symbol": pair}))
            })
            .collect();
        vec![json!({"method": "subscribe", "subscription": topics})]
    }

    fn resubscribe_obu_messages(_: &str, _: &str, pairs: &[String], _: &mut u64) -> Vec<Value> {
        let mut messages: Vec<Value> = pairs
            .iter()
            .map(|pair| json!({"method": "unsubscribe", "topic": format!("l2delta.{pair}")}))
            .collect();
        let topics: Vec<Value> = pairs
            .iter()
            .map(|pair| json!({"type": "l2Delta", "symbol": pair}))
            .collect();
        messages.push(json!({"method": "subscribe", "subscription": topics}));
        messages
    }

    fn ping_message(_: &str, _: &mut u64) -> Value {
        json!({"method": "ping"})
    }

    fn parse_message(text: &str) -> Result<ParsedMessage<Extra>> {
        let frame: Frame = serde_json::from_str(text)
            .with_context(|| format!("BULK websocket: {}", text.get(..200).unwrap_or(text)))?;
        match frame.r#type {
            "l2Delta" => {
                let book = frame.data.and_then(|d| d.book).context("missing book")?;
                ensure!(book.timestamp > 0, "invalid BULK book timestamp");
                let full = match book.update_type {
                    "snapshot" => true,
                    "delta" => false,
                    other => bail!("unknown BULK book update {other}"),
                };
                let [bids, asks] = book.levels;
                Ok(ParsedMessage::Obu(ObuUpdate {
                    pair: book.symbol.into(),
                    depth: DEPTH,
                    incremental: true,
                    full,
                    first_update_id: None,
                    // No sequence number: never triggers a false gap. The
                    // timestamp stands in for one; the recorder raises it when
                    // it repeats or steps back.
                    first_seq: 0,
                    last_seq: book.timestamp,
                    timestamp_ns: book.timestamp,
                    event_timestamp_ns: None,
                    bids: levels(bids, full)?,
                    asks: levels(asks, full)?,
                }))
            }
            "trades" => {
                let trades = frame
                    .data
                    .and_then(|d| d.trades)
                    .context("missing trades")?;
                Ok(ParsedMessage::Trades(
                    trades
                        .into_iter()
                        .map(|t| {
                            ensure!(
                                t.px.is_finite()
                                    && t.px > 0.0
                                    && t.sz.is_finite()
                                    && t.sz > 0.0
                                    && t.maker_fee.is_finite()
                                    && t.taker_fee.is_finite()
                                    && t.time > 0,
                                "invalid BULK trade"
                            );
                            Ok(ParsedTrade {
                                pair: t.s.into(),
                                side: if t.side { Side::Buy } else { Side::Sell },
                                price: t.px,
                                size: t.sz,
                                // The public stream carries no trade ID; leave
                                // empty so identical fills are never dropped.
                                trade_id: String::new(),
                                source_sequence: None,
                                timestamp_ns: t
                                    .time
                                    .checked_mul(1_000_000)
                                    .context("trade time overflow")?,
                                event_timestamp_ns: None,
                                extra: Extra {
                                    maker: t.maker.into(),
                                    taker: t.taker.into(),
                                    maker_fee: t.maker_fee,
                                    taker_fee: t.taker_fee,
                                    reason_code: t.reason_code,
                                },
                            })
                        })
                        .collect::<Result<_>>()?,
                ))
            }
            "error" => Ok(ParsedMessage::Error(text.into())),
            "subscriptionResponse" | "unsubscribeResponse" | "pong" => Ok(ParsedMessage::Control),
            _ => Ok(ParsedMessage::Control),
        }
    }
}

pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<Bulk>().await
}

#[cfg(test)]
#[path = "bulk_tests.rs"]
mod tests;
