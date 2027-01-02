//! EdgeX V2 public perpetuals. Depth versions bound (startVersion, endVersion].
use crate::level_events::{Level, TradeExtra};
use crate::sequenced_obu::{
    CommonObuEnv, MarketConfig, ObuConfig, ObuUpdate, ParsedMessage, ParsedTrade, SequencedObuVenue,
};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::types::Value;
use monte_core::Side;
use monte_venues::edgex;
use serde::Deserialize;
use serde_json::json;
use std::{future::Future, pin::Pin, time::Duration};

const WS: &str = "wss://edgex-quote-prod-v2.edgex.exchange/api/v1/public/ws";
struct EdgeX;

async fn config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        "edgex",
        &[],
        WS,
        &["EDGEX_WS_URL"],
        WS,
        "EDGEX_REST_URL",
        edgex::REST,
    )?;
    let ids = crate::recorded_instruments::load_recorded()?;
    let http = crate::recorder_common::rest_client("EdgeX")?;
    let defs = edgex::definitions(&http, &common.rest_url, &ids)
        .await
        .map_err(anyhow::Error::msg)?;
    let markets = defs
        .into_iter()
        .map(|def| {
            Ok(MarketConfig {
                category: "perp",
                definition_json: serde_json::to_string(&def)?,
                pair: def.contract_id,
                instrument_symbol: def.instrument["EDGEX.".len()..].into(),
                instrument: def.instrument,
            })
        })
        .collect::<Result<_>>()?;
    Ok(common.into_config("200".into(), None, Some("perp"), markets))
}

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    time: Option<&'a str>,
    channel: Option<&'a str>,
    #[serde(borrow)]
    content: Option<Content<'a>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Content<'a> {
    data_type: Option<&'a str>,
    #[serde(borrow, default)]
    data: Vec<Row<'a>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row<'a> {
    contract_id: &'a str,
    depth_type: Option<&'a str>,
    start_version: Option<&'a str>,
    end_version: Option<&'a str>,
    level: Option<u16>,
    #[serde(borrow)]
    bids: Option<Vec<Quote<'a>>>,
    #[serde(borrow)]
    asks: Option<Vec<Quote<'a>>>,
    price: Option<&'a str>,
    size: Option<&'a str>,
    is_buyer_maker: Option<bool>,
    ticket_id: Option<&'a str>,
    time: Option<&'a str>,
    maker_order_id: Option<&'a str>,
    taker_order_id: Option<&'a str>,
    value: Option<&'a str>,
}
#[derive(Deserialize)]
struct Quote<'a> {
    price: &'a str,
    size: &'a str,
}
fn number(raw: &str, allow_zero: bool) -> Result<f64> {
    let v: f64 = raw.parse()?;
    ensure!(
        v.is_finite() && (v > 0. || allow_zero && v == 0.),
        "invalid EdgeX decimal"
    );
    Ok(v)
}
fn levels(rows: Option<Vec<Quote<'_>>>) -> Result<Vec<Level>> {
    rows.context("missing depth side")?
        .into_iter()
        .map(|q| {
            Ok(Level {
                price: number(q.price, false)?,
                size: number(q.size, true)?,
            })
        })
        .collect()
}
#[derive(Debug, PartialEq)]
struct Extra {
    maker: String,
    taker: String,
    value: String,
}
impl TradeExtra for Extra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            ("makerOrder".into(), Value::String(self.maker)),
            ("takerOrder".into(), Value::String(self.taker)),
            ("value".into(), Value::String(self.value)),
        ]
    }
}
impl SequencedObuVenue for EdgeX {
    const LABEL: &'static str = "EdgeX";
    const VENUE_ID: &'static str = edgex::VENUE;
    const EXCHANGE_KEY: &'static str = "edgex";
    const WRITER_THREAD_NAME: &'static str = "edgex-avro-writer";
    const PUBLISHER_NAME: &'static str = "edgex-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../schemas/edgex_market_event.avsc");
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(10);
    const BOOK_HAS_TIMESTAMP: bool = false;
    const FIRST_SEQ_LABEL: &'static str = "startVersion+1";
    const LAST_SEQ_LABEL: &'static str = "endVersion";
    type TradeExtra = Extra;
    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config())
    }
    fn depth_levels(_: &str) -> u16 {
        200
    }
    fn subscribe_messages(
        _: &str,
        d: &str,
        _: Option<&str>,
        pairs: &[String],
        _: &mut u64,
    ) -> Vec<serde_json::Value> {
        pairs
            .iter()
            .flat_map(|id| [format!("depth.{id}.{d}"), format!("trades.{id}")])
            .map(|channel| json!({"type":"subscribe","channel":channel}))
            .collect()
    }
    fn resubscribe_obu_messages(
        _: &str,
        d: &str,
        pairs: &[String],
        _: &mut u64,
    ) -> Vec<serde_json::Value> {
        pairs
            .iter()
            .flat_map(|id| {
                ["unsubscribe", "subscribe"]
                    .map(|kind| json!({"type":kind,"channel":format!("depth.{id}.{d}")}))
            })
            .collect()
    }
    fn ping_message(_: &str, _: &mut u64) -> serde_json::Value {
        json!({"type":"ping","time":(crate::recorder_common::now_timestamp_ns().unwrap_or_default()/1_000_000).to_string()})
    }
    fn parse_message(text: &str) -> Result<ParsedMessage<Extra>> {
        let frame: Frame = serde_json::from_str(text)?;
        match frame.kind {
            "connected" | "subscribed" | "unsubscribed" | "pong" => {
                return Ok(ParsedMessage::Control);
            }
            "ping" => {
                return Ok(ParsedMessage::Ping(
                    json!({"type":"pong","time":frame.time.context("missing ping time")?})
                        .to_string(),
                ));
            }
            "quote-event" => {}
            _ => return Ok(ParsedMessage::Error(text.into())),
        }
        let content = frame.content.context("missing content")?;
        let mut parts = frame.channel.context("missing channel")?.split('.');
        let kind = parts.next();
        let id = parts.next().context("missing contract")?;
        ensure!(
            content.data.iter().all(|r| r.contract_id == id),
            "EdgeX channel mismatch"
        );
        match kind {
            Some("depth") => {
                ensure!(content.data.len() == 1, "expected one depth row");
                let r = content.data.into_iter().next().unwrap();
                let full = match r.depth_type {
                    Some("SNAPSHOT") => true,
                    Some("CHANGED") => false,
                    _ => bail!("unknown depth type"),
                };
                ensure!(
                    r.level == Some(200) && parts.next() == Some("200"),
                    "unexpected depth"
                );
                let start: i64 = r.start_version.context("startVersion")?.parse()?;
                let end = r.end_version.context("endVersion")?.parse()?;
                ensure!(start >= 0 && end >= start, "invalid depth versions");
                Ok(ParsedMessage::Obu(ObuUpdate {
                    pair: id.into(),
                    depth: 200,
                    incremental: true,
                    full,
                    first_update_id: None,
                    first_seq: start.saturating_add(1),
                    last_seq: end,
                    timestamp_ns: 0,
                    event_timestamp_ns: None,
                    bids: levels(r.bids)?,
                    asks: levels(r.asks)?,
                }))
            }
            // The initial trade snapshot is history, not new executions.
            Some("trades") if content.data_type == Some("Snapshot") => Ok(ParsedMessage::Control),
            Some("trades") if content.data_type == Some("changed") => Ok(ParsedMessage::Trades(
                content
                    .data
                    .into_iter()
                    .map(|r| {
                        Ok(ParsedTrade {
                            pair: id.into(),
                            trade_id: r.ticket_id.context("ticketId")?.into(),
                            source_sequence: None,
                            side: if r.is_buyer_maker.context("isBuyerMaker")? {
                                Side::Sell
                            } else {
                                Side::Buy
                            },
                            price: number(r.price.context("price")?, false)?,
                            size: number(r.size.context("size")?, false)?,
                            timestamp_ns: r
                                .time
                                .context("time")?
                                .parse::<i64>()?
                                .checked_mul(1_000_000)
                                .context("trade time overflow")?,
                            event_timestamp_ns: None,
                            extra: Extra {
                                maker: r.maker_order_id.context("makerOrderId")?.into(),
                                taker: r.taker_order_id.context("takerOrderId")?.into(),
                                value: r.value.context("value")?.into(),
                            },
                        })
                    })
                    .collect::<Result<_>>()?,
            )),
            _ => bail!("unknown EdgeX quote"),
        }
    }
}
pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<EdgeX>().await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn subscription_history_and_ping() {
        assert_eq!(EdgeX::parse_message(r#"{"type":"quote-event","channel":"trades.30000001","content":{"dataType":"Snapshot","data":[{"contractId":"30000001"}]}}"#).unwrap(),ParsedMessage::Control);
        assert!(
            matches!(EdgeX::parse_message(r#"{"type":"ping","time":"123"}"#).unwrap(),ParsedMessage::Ping(reply) if reply.contains("pong") && reply.contains("123"))
        );
    }
    #[test]
    fn mixed_read_preserves_trade_times_and_close_finalizes_the_segment() {
        use crate::replay::HistoricalMarketDataReader;
        use crate::test_env::{
            assert_live_replay_equivalence, batched_socket, captured_envelopes, capturing_nats,
            parity_signals, run_until_done, serve_json, with_recorder_env,
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let rest = rt.block_on(serve_json(|_, _| {
            (
                200,
                serde_json::from_str(include_str!("../../venues/src/edgex/metadata.json")).unwrap(),
            )
        }));
        let (nats, payloads) = capturing_nats();
        let ms = chrono::Utc::now().timestamp_millis();
        let trade = |t: i64| json!({"contractId":"30000001","time":t.to_string(),"ticketId":t.to_string(),"isBuyerMaker":false,"price":"45","size":"1","value":"45","makerOrderId":"1","takerOrderId":"2"});
        let trades = json!({"type":"quote-event","channel":"trades.30000001","content":{"dataType":"changed","data":[trade(ms),trade(ms+1)]}});
        let depth = |kind: &str, start: i32, qty: &str| json!({"type":"quote-event","channel":"depth.30000001.200","content":{"data":[{"contractId":"30000001","depthType":kind,"level":200,"startVersion":start.to_string(),"endVersion":(start+1).to_string(),"bids":[{"price":"44","size":"1"}],"asks":[{"price":"45","size":qty}]}]}});
        let socket = rt.block_on(batched_socket(
            2,
            vec![
                vec![depth("SNAPSHOT", 0, "3")],
                // Replenished back to the original size after the trades.
                vec![trades, depth("CHANGED", 1, "3")],
            ],
        ));
        with_recorder_env(
            "edgex_close",
            &[json!({"contract_id":"30000001"})],
            &[
                ("EDGEX_REST_URL", Some(&rest)),
                ("EDGEX_WS_URL", Some(&socket)),
                ("MARKET_DATA_NATS_URL", Some(&nats)),
            ],
            |root| {
                let err = run_until_done(&rt, run_from_env).expect_err("closed");
                assert!(
                    err.to_string().contains("websocket closed by the venue"),
                    "{err:#}"
                );
                let name = "EDGEX.BTCUSDCP";
                let live = captured_envelopes(&payloads, name, 2);
                let updates = live[1].packet.as_ref().unwrap().updates();
                let first = ms as u64 * 1_000_000;
                assert_eq!(
                    updates
                        .iter()
                        .map(|u| u.header.venue_timestamp_ns)
                        .collect::<Vec<_>>(),
                    [Some(first), Some(first + 1_000_000), None]
                );
                let instrument = monte_core::InstrumentId::from(name);
                let reader =
                    HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
                let replay = reader
                    .load_packets(&instrument, first - 60_000_000_000, first + 60_000_000_000)
                    .unwrap();
                assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
            },
        );
    }
    #[test]
    fn a_reconnect_clears_the_book_and_seeds_from_the_new_connection_only() {
        use crate::test_env::{
            Hangup, Pace, assert_gave_up, assert_live_replay_equivalence, captured_envelopes,
            capturing_nats, frames, parity_signals, reconnect_books, reconnecting_socket,
            run_until_done, serve_json, with_recorder_env,
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let rest = rt.block_on(serve_json(|_, _| {
            (
                200,
                serde_json::from_str(include_str!("../../venues/src/edgex/metadata.json")).unwrap(),
            )
        }));
        let (nats, payloads) = capturing_nats();
        let depth = |kind: &str, start: i32, bid: &str| json!({"type":"quote-event","channel":"depth.30000001.200","content":{"data":[{"contractId":"30000001","depthType":kind,"level":200,"startVersion":start.to_string(),"endVersion":(start+1).to_string(),"bids":[{"price":bid,"size":"1"}],"asks":[{"price":"50","size":"1"}]}]}});
        let socket = rt.block_on(reconnecting_socket(
            2,
            Pace::Now,
            vec![
                (frames([depth("SNAPSHOT", 0, "44")]), Hangup::Away),
                // The first follows on from the lost book, so only clearing it
                // keeps the change out.
                (
                    frames([depth("CHANGED", 1, "45"), depth("SNAPSHOT", 7, "46")]),
                    Hangup::Drop,
                ),
            ],
        ));
        with_recorder_env(
            "edgex_reconnect",
            &[json!({"contract_id":"30000001"})],
            &[
                ("EDGEX_REST_URL", Some(&rest)),
                ("EDGEX_WS_URL", Some(&socket.url)),
                ("MARKET_DATA_NATS_URL", Some(&nats)),
                ("WS_RECONNECT_LIMIT", Some("1")),
            ],
            |root| {
                let before = crate::recorder_common::now_timestamp_ns().unwrap() as u64;
                let recording = crate::events::recording::Recording::start();
                assert_gave_up(run_until_done(&rt, run_from_env), &socket, 1, "EdgeX");
                recording.assert_reconnected("perp");
                let rows = reconnect_books(&root.join("market_data/edgex/perp/events/30000001"));
                assert_eq!(
                    rows,
                    [
                        "Snapshot [44.0]",
                        "Snapshot []",
                        "Snapshot [46.0]",
                        "Snapshot []"
                    ]
                );
                let name = "EDGEX.BTCUSDCP";
                let instrument = monte_core::InstrumentId::from(name);
                let live = captured_envelopes(&payloads, name, rows.len());
                let replay =
                    crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                        .unwrap()
                        .load_packets(&instrument, before, before + 60_000_000_000)
                        .unwrap();
                assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
            },
        );
    }
    #[test]
    fn exclusive_start_and_absolute_sizes() {
        let raw = r#"{"type":"quote-event","channel":"depth.30000001.200","content":{"dataType":"changed","data":[{"contractId":"30000001","level":200,"startVersion":"41","endVersion":"43","depthType":"CHANGED","bids":[{"price":"45","size":"0"}],"asks":[]}]}}"#;
        let ParsedMessage::Obu(book) = EdgeX::parse_message(raw).unwrap() else {
            panic!()
        };
        assert_eq!(
            (book.first_seq, book.last_seq, book.bids[0].size),
            (42, 43, 0.)
        );
        assert!(EdgeX::parse_message(&raw.replace("depth.30000001", "depth.30000002")).is_err());
    }
}
