//! Gum Perps sends the whole visible book on every change and each fill as a
//! separate aggressor print. Neither stream carries a sequence number, so a
//! book image stands alone and a missed print cannot be detected.
use crate::{
    level_events::{Level, TradeExtra},
    recorded_instruments::load_recorded,
    recorder_common::rest_client,
    sequenced_obu::*,
};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::types::Value as Avro;
use monte_core::Side;
use monte_venues::gum;
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use std::{future::Future, pin::Pin, time::Duration};

const WS: &str = "wss://api.gum.ag/perps/ws";
/// Levels per side, the deepest tier the venue streams.
const DEPTH: u16 = 100;
/// The venue allows 200 subscriptions per connection, and a market takes two.
const MAX_MARKETS: usize = 100;

async fn config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        "gum",
        &["GUM_WS_URL"],
        WS,
        &["GUM_WS_URL"],
        WS,
        "GUM_REST_URL",
        gum::REST,
    )?;
    let ids = load_recorded()?;
    ensure!(
        ids.len() <= MAX_MARKETS,
        "Gum allows {MAX_MARKETS} markets per connection, not {}",
        ids.len()
    );
    let markets = gum::definitions(&rest_client("Gum")?, &common.rest_url, &ids)
        .await
        .map_err(anyhow::Error::msg)?
        .into_iter()
        .map(|definition| {
            Ok(MarketConfig {
                category: "perp",
                definition_json: serde_json::to_string(&definition)?,
                instrument_symbol: definition.instrument.trim_start_matches("GUM.").into(),
                instrument: definition.instrument,
                pair: definition.symbol,
            })
        })
        .collect::<Result<_>>()?;
    Ok(common.into_config(DEPTH.to_string(), None, Some("perp"), markets))
}

#[derive(Deserialize)]
struct Frame<'a> {
    r#type: &'a str,
    #[serde(borrow)]
    data: &'a RawValue,
    /// When the server sent the message, in Unix milliseconds.
    ts: i64,
}

#[derive(Deserialize)]
struct Ack {
    success: bool,
}

#[derive(Deserialize)]
struct Book<'a> {
    symbol: &'a str,
    bids: Vec<[f64; 2]>,
    asks: Vec<[f64; 2]>,
    /// Chain time of the book, in whole Unix seconds.
    timestamp: i64,
    #[serde(rename = "lastUpdatedMs")]
    cache_age_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Trade<'a> {
    symbol: &'a str,
    /// The taker's side.
    side: &'a str,
    price: &'a str,
    size: &'a str,
    txid: &'a str,
    /// Chain time of the fill, in whole Unix seconds.
    time: i64,
    /// Buyer, then seller.
    #[serde(borrow)]
    trading_accounts: [&'a str; 2],
}

fn ns(value: i64, unit_ns: i64) -> Result<i64> {
    ensure!(value > 0, "invalid Gum timestamp {value}");
    value.checked_mul(unit_ns).context("Gum timestamp overflow")
}

fn positive(value: f64) -> Result<f64> {
    ensure!(
        value.is_finite() && value > 0.0,
        "invalid Gum price or size {value}"
    );
    Ok(value)
}

fn levels(rows: Vec<[f64; 2]>) -> Result<Vec<Level>> {
    rows.into_iter()
        .map(|[price, size]| {
            Ok(Level {
                price: positive(price)?,
                size: positive(size)?,
            })
        })
        .collect()
}

/// The two trading accounts of a fill. The aggressor is the buyer of a `Buy`
/// and the seller of a `Sell`.
#[derive(Debug, PartialEq)]
struct Accounts {
    buyer: String,
    seller: String,
}

impl TradeExtra for Accounts {
    fn level_trade_extra(&self, trade_id: &str) -> crate::replay::level_archive::LevelTradeExtra {
        crate::replay::level_archive::LevelTradeExtra::gum(trade_id, &self.buyer, &self.seller)
    }

    fn avro_fields(self) -> Vec<(String, Avro)> {
        vec![
            ("buyer".into(), Avro::String(self.buyer)),
            ("seller".into(), Avro::String(self.seller)),
        ]
    }
}

struct Gum;

impl SequencedObuVenue for Gum {
    const IMAGES_ONLY: bool = true;
    const BOOK_HAS_SEQUENCE: bool = false;
    const BOOK_SILENCE_WARNING: Option<Duration> = Some(Duration::from_secs(30));
    // No trade history on subscribe. A restart can deliver late fills whose
    // whole-second execution time predates the recorder's initial lookback.
    const FILTER_SUBSCRIPTION_HISTORY: bool = false;
    const MAX_MARKETS: usize = MAX_MARKETS;
    const LABEL: &'static str = "Gum Perps";
    const VENUE_ID: &'static str = gum::VENUE;
    const EXCHANGE_KEY: &'static str = "gum";
    const WRITER_THREAD_NAME: &'static str = "gum-avro-writer";
    const PUBLISHER_NAME: &'static str = "gum-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../schemas/gum_market_event.avsc");
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(20);
    const FIRST_SEQ_LABEL: &'static str = "none";
    const LAST_SEQ_LABEL: &'static str = "none";
    type TradeExtra = Accounts;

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
        pairs
            .iter()
            .flat_map(|symbol| {
                [
                    // `updateMs: 0` sends every change instead of sampling.
                    json!({"type": "orderbook", "symbol": symbol, "depth": DEPTH, "updateMs": 0}),
                    json!({"type": "trades", "symbol": symbol}),
                ]
            })
            .map(|subscription| json!({"method": "subscribe", "subscription": subscription}))
            .collect()
    }

    // Images need no resubscription: there is no sequence to lose.
    fn resubscribe_obu_messages(_: &str, _: &str, _: &[String], _: &mut u64) -> Vec<Value> {
        vec![]
    }

    fn ping_message(_: &str, next_req_id: &mut u64) -> Value {
        let id = *next_req_id;
        *next_req_id += 1;
        json!({"method": "get", "id": id.to_string(), "payload": {"type": "ping"}})
    }

    fn parse_message(text: &str) -> Result<ParsedMessage<Accounts>> {
        let frame: Frame = serde_json::from_str(text)?;
        let data = frame.data.get();
        match frame.r#type {
            "orderbook" => {
                let book: Book = serde_json::from_str(data)?;
                ensure!(
                    book.cache_age_ms.is_none_or(|age| age >= 0),
                    "negative Gum cache age"
                );
                Ok(ParsedMessage::CachedImage(
                    ObuUpdate {
                        pair: book.symbol.into(),
                        depth: DEPTH,
                        incremental: false,
                        full: true,
                        first_update_id: None,
                        first_seq: 0,
                        last_seq: 0,
                        timestamp_ns: ns(book.timestamp, 1_000_000_000)?,
                        event_timestamp_ns: Some(ns(frame.ts, 1_000_000)?),
                        bids: levels(book.bids)?,
                        asks: levels(book.asks)?,
                    },
                    book.cache_age_ms,
                ))
            }
            "trades" => {
                let trade: Trade = serde_json::from_str(data)?;
                let [buyer, seller] = trade.trading_accounts.map(String::from);
                Ok(ParsedMessage::Trades(vec![ParsedTrade {
                    pair: trade.symbol.into(),
                    side: match trade.side {
                        "Bid" => Side::Buy,
                        "Ask" => Side::Sell,
                        side => bail!("unknown Gum taker side {side}"),
                    },
                    price: positive(trade.price.parse()?)?,
                    size: positive(trade.size.parse()?)?,
                    trade_id: trade.txid.into(),
                    source_sequence: None,
                    timestamp_ns: ns(trade.time, 1_000_000_000)?,
                    event_timestamp_ns: Some(ns(frame.ts, 1_000_000)?),
                    extra: Accounts { buyer, seller },
                }]))
            }
            // A refused subscription would leave a market silently unrecorded.
            "subscription" if serde_json::from_str::<Ack>(data)?.success => {
                Ok(ParsedMessage::Control)
            }
            // Replies to our pings. A refused one still proves the link is up.
            "request" => Ok(ParsedMessage::Control),
            _ => Ok(ParsedMessage::Error(text.into())),
        }
    }
}

pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<Gum>().await
}

#[cfg(test)]
#[path = "gum_tests.rs"]
mod tests;
