//! The Phoenix API shapes order entry reads: the exchange view's accounts
//! and fees, and the `traderState` snapshot and delta (WebSocket and REST).
//! Only the fields the adapter uses are declared; the rest are ignored.

use crate::units::DecimalStep;
use serde::Deserialize;
use serde_json::json;

/// `GET /v1/view/exchange`, as order entry reads it.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExchangeView {
    pub keys: ExchangeKeys,
    pub markets: Vec<ExchangeMarket>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExchangeKeys {
    #[serde(default)]
    pub program_id: Option<String>,
    pub global_config: String,
    pub perp_asset_map: String,
    pub global_trader_index: Vec<String>,
    pub active_trader_buffer: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExchangeMarket {
    pub symbol: String,
    pub asset_id: u32,
    pub market_status: String,
    pub market_pubkey: String,
    pub spline_pubkey: String,
    /// Decimal fractions, such as `0.0005` for 5 bps.
    pub taker_fee: f64,
    pub maker_fee: f64,
    #[serde(default)]
    pub isolated_only: bool,
}

/// `GET /v1/trader/state/{authority}?traderPdaIndex=N`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SnapshotResponse {
    pub snapshot: Snapshot,
}

/// One frame on the WebSocket, by its `channel`.
#[derive(Debug)]
pub(crate) enum ServerFrame {
    TraderState(TraderStateMessage),
    Subscribed,
    Error(String),
    Other,
}

/// Borrowed header peeked first so we never use `#[serde(tag)]` or
/// `#[serde(flatten)]` (which break `f64` fields when workspace feature
/// unification enables `serde_json/arbitrary_precision`).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FrameHeader<'a> {
    channel: Option<std::borrow::Cow<'a, str>>,
    message_type: Option<std::borrow::Cow<'a, str>>,
    status: Option<std::borrow::Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SnapshotFrame {
    authority: String,
    trader_pda_index: u8,
    slot: u64,
    #[serde(default)]
    slot_index: Option<u64>,
    #[serde(default = "one")]
    maker_fee_override_multiplier: f64,
    #[serde(default = "one")]
    taker_fee_override_multiplier: f64,
    subaccounts: Vec<SubaccountSnapshot>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaFrame {
    authority: String,
    trader_pda_index: u8,
    slot: u64,
    #[serde(default)]
    slot_index: Option<u64>,
    deltas: Vec<SubaccountDelta>,
}

pub(crate) fn parse_frame(text: &str) -> Result<ServerFrame, String> {
    let header: FrameHeader<'_> = serde_json::from_str(text)
        .map_err(|e| format!("bad Phoenix stream frame ({e}): {text}"))?;
    match header.channel.as_deref() {
        Some("traderState") => match header.message_type.as_deref() {
            Some("snapshot") => {
                let f: SnapshotFrame = serde_json::from_str(text)
                    .map_err(|e| format!("bad Phoenix stream frame ({e}): {text}"))?;
                Ok(ServerFrame::TraderState(TraderStateMessage {
                    authority: f.authority,
                    trader_pda_index: f.trader_pda_index,
                    slot: f.slot,
                    slot_index: f.slot_index,
                    payload: Payload::Snapshot(Snapshot {
                        maker_fee_override_multiplier: f.maker_fee_override_multiplier,
                        taker_fee_override_multiplier: f.taker_fee_override_multiplier,
                        subaccounts: f.subaccounts,
                    }),
                }))
            }
            Some("delta") => {
                let f: DeltaFrame = serde_json::from_str(text)
                    .map_err(|e| format!("bad Phoenix stream frame ({e}): {text}"))?;
                Ok(ServerFrame::TraderState(TraderStateMessage {
                    authority: f.authority,
                    trader_pda_index: f.trader_pda_index,
                    slot: f.slot,
                    slot_index: f.slot_index,
                    payload: Payload::Delta(Delta { deltas: f.deltas }),
                }))
            }
            other => Err(format!(
                "bad Phoenix stream frame (unknown messageType {other:?}): {text}"
            )),
        },
        Some("subscriptionStatus") => {
            if header.status.as_deref() == Some("subscribed") {
                Ok(ServerFrame::Subscribed)
            } else {
                Ok(ServerFrame::Error(text.to_string()))
            }
        }
        Some("error") => Ok(ServerFrame::Error(text.to_string())),
        Some(_) => Ok(ServerFrame::Other),
        None => Err(format!(
            "bad Phoenix stream frame (missing channel): {text}"
        )),
    }
}

pub(crate) fn subscribe_message(authority: &str, trader_pda_index: u8) -> String {
    json!({
        "type": "subscribe",
        "subscription": {
            "channel": "traderState",
            "authority": authority,
            "traderPdaIndex": trader_pda_index,
        }
    })
    .to_string()
}

#[derive(Clone, Debug)]
pub(crate) struct TraderStateMessage {
    pub authority: String,
    pub trader_pda_index: u8,
    pub slot: u64,
    /// Orders messages within one slot.
    pub slot_index: Option<u64>,
    pub payload: Payload,
}

impl TraderStateMessage {
    /// Where the message sits in the stream: its slot, then its place in it.
    pub(crate) fn cursor(&self) -> (u64, u64) {
        (self.slot, self.slot_index.unwrap_or(0))
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Payload {
    Snapshot(Snapshot),
    Delta(Delta),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Snapshot {
    #[serde(default = "one")]
    pub maker_fee_override_multiplier: f64,
    #[serde(default = "one")]
    pub taker_fee_override_multiplier: f64,
    pub subaccounts: Vec<SubaccountSnapshot>,
}

fn one() -> f64 {
    1.0
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SubaccountSnapshot {
    pub subaccount_index: u8,
    pub sequence: u64,
    /// Quote lots (USDC micro-units), as a decimal string.
    pub collateral: String,
    #[serde(default)]
    pub positions: Vec<PositionSnapshot>,
    #[serde(default)]
    pub orders: Vec<MarketOrders>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionSnapshot {
    pub symbol: String,
    pub base_position_lots: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Delta {
    pub deltas: Vec<SubaccountDelta>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SubaccountDelta {
    pub subaccount_index: u8,
    pub sequence: u64,
    #[serde(default)]
    pub positions: Vec<PositionDelta>,
    #[serde(default)]
    pub orders: Vec<MarketOrders>,
    #[serde(default)]
    pub trade_history: Vec<TradeRow>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Change {
    Updated,
    Closed,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionDelta {
    pub symbol: String,
    pub change: Change,
    #[serde(default)]
    pub position: Option<PositionRow>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    pub base_position_lots: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarketOrders {
    pub symbol: String,
    pub orders: Vec<OrderRow>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum WireSide {
    #[serde(alias = "Bid")]
    Bid,
    #[serde(alias = "Ask")]
    Ask,
}

/// A resting order. A `closed` row repeats the order's last values: its
/// `sizeRemainingLots` is what rested before it left, not zero, so whether
/// it filled or was cancelled is read from the position.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    #[serde(default)]
    pub change: Option<Change>,
    pub order_sequence_number: String,
    pub side: WireSide,
    pub price_ticks: String,
    pub size_remaining_lots: String,
    pub initial_size_lots: String,
}

/// One of the account's fills, maker or taker. Quantities and prices are
/// `f64`s the indexer printed, so they can carry float noise.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TradeRow {
    pub signature: String,
    #[serde(default)]
    pub fill_id: Option<String>,
    /// Unix seconds.
    #[serde(default)]
    pub timestamp: u64,
    /// The Phoenix instruction's ordinal in its transaction, not counting
    /// the compute budget's.
    pub instruction_index: i32,
    #[serde(default)]
    pub event_index: i32,
    pub market: String,
    /// `limit`, `market`, `liquidation`, or `adl`.
    pub trade_type: String,
    /// The position before and after the fill, base units, signed: which
    /// way it moved is the fill's side.
    pub base_qty_before: String,
    pub base_qty_after: String,
    /// Base units, unsigned.
    pub size: String,
    /// `maker` or `taker`.
    pub liquidity: String,
    /// USD per base unit.
    pub price: String,
    /// USD paid; negative for a rebate.
    #[serde(default)]
    pub fee: Option<String>,
}

impl TradeRow {
    /// The fill's ID: Phoenix's, or one built from where it happened.
    pub(crate) fn id(&self) -> String {
        self.fill_id.clone().unwrap_or_else(|| {
            format!(
                "{}:{}:{}",
                self.signature, self.instruction_index, self.event_index
            )
        })
    }

    /// Whether the fill bought: the position rose.
    pub(crate) fn is_buy(&self) -> Result<bool, String> {
        let before = parse_f64(&self.base_qty_before, "baseQtyBefore")?;
        let after = parse_f64(&self.base_qty_after, "baseQtyAfter")?;
        if after == before {
            return Err(format!(
                "a Phoenix fill in transaction {} did not move the position",
                self.signature
            ));
        }
        Ok(after > before)
    }

    pub(crate) fn fee_usd(&self) -> Result<Option<f64>, String> {
        self.fee
            .as_deref()
            .map(|fee| parse_f64(fee, "fee"))
            .transpose()
    }

    /// The fill's time, in nanoseconds; `None` if the row has none.
    pub(crate) fn venue_ns(&self) -> Option<u64> {
        (self.timestamp > 0).then(|| self.timestamp.saturating_mul(1_000_000_000))
    }
}

pub(crate) fn parse_f64(text: &str, what: &str) -> Result<f64, String> {
    text.trim()
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| format!("Phoenix {what} {text:?} is not a number"))
}

/// How far a printed `f64` may sit from a whole number of steps.
const STEP_TOLERANCE: f64 = 1e-9;

/// `text`, an `f64` in units, as a whole number of `step`s: the indexer
/// prints quantities through `f64`, so `0.3` lots may read as
/// `0.30000000000000004`, and a market whose lots are whole tens prints
/// sizes the decimal grid cannot parse.
pub(crate) fn steps_near(step: &DecimalStep, text: &str, what: &str) -> Result<u64, String> {
    let value = parse_f64(text, what)?;
    let steps = value / step.value();
    let rounded = steps.round();
    if rounded < 0.0 || (steps - rounded).abs() > STEP_TOLERANCE * rounded.max(1.0) {
        return Err(format!(
            "Phoenix {what} {text:?} is not a whole number of steps of {}",
            step.value()
        ));
    }
    Ok(rounded as u64)
}

pub(crate) fn parse_u64(text: &str, what: &str) -> Result<u64, String> {
    text.trim()
        .parse()
        .map_err(|_| format!("Phoenix {what} {text:?} is not an unsigned integer"))
}

pub(crate) fn parse_i64(text: &str, what: &str) -> Result<i64, String> {
    text.trim()
        .parse()
        .map_err(|_| format!("Phoenix {what} {text:?} is not an integer"))
}

impl SubaccountSnapshot {
    /// The base position in `symbol`, in signed base lots.
    pub(crate) fn position_lots(&self, symbol: &str) -> Result<i64, String> {
        self.positions
            .iter()
            .find(|position| position.symbol.eq_ignore_ascii_case(symbol))
            .map_or(Ok(0), |position| {
                parse_i64(&position.base_position_lots, "basePositionLots")
            })
    }

    /// The resting orders in `symbol`.
    pub(crate) fn orders_in<'a>(&'a self, symbol: &'a str) -> impl Iterator<Item = &'a OrderRow> {
        self.orders
            .iter()
            .filter(move |market| market.symbol.eq_ignore_ascii_case(symbol))
            .flat_map(|market| market.orders.iter())
    }

    /// Symbols other than `symbol` with resting orders.
    pub(crate) fn other_markets_with_orders(&self, symbol: &str) -> Vec<String> {
        self.orders
            .iter()
            .filter(|market| !market.symbol.eq_ignore_ascii_case(symbol))
            .filter(|market| !market.orders.is_empty())
            .map(|market| market.symbol.clone())
            .collect()
    }
}

impl Snapshot {
    pub(crate) fn subaccount(&self, index: u8) -> Option<&SubaccountSnapshot> {
        self.subaccounts
            .iter()
            .find(|subaccount| subaccount.subaccount_index == index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_snapshot_and_delta_frames() {
        let snapshot = r#"{
            "channel": "traderState", "authority": "A", "traderPdaIndex": 0, "slot": 5,
            "slotIndex": 1, "messageType": "snapshot", "version": 1,
            "capabilities": {"flags": 0, "state": "active"},
            "makerFeeOverrideMultiplier": 0.5, "takerFeeOverrideMultiplier": 1.0,
            "subaccounts": [{
                "subaccountIndex": 0, "sequence": 3, "collateral": "1000000",
                "positions": [{"symbol": "SOL", "positionSequenceNumber": "1",
                    "basePositionLots": "-20", "entryPriceTicks": "1", "entryPriceUsd": "1",
                    "virtualQuotePositionLots": "0", "unsettledFundingQuoteLots": "0",
                    "accumulatedFundingQuoteLots": "0"}],
                "orders": [{"symbol": "SOL", "orders": [{"orderSequenceNumber": "9",
                    "side": "ask", "orderType": "limit", "priceTicks": "100",
                    "priceUsd": "1.0", "sizeRemainingLots": "5", "initialSizeLots": "5",
                    "reduceOnly": false, "status": "open"}]}]
            }]
        }"#;
        let ServerFrame::TraderState(message) = parse_frame(snapshot).unwrap() else {
            panic!("not traderState");
        };
        assert_eq!(message.cursor(), (5, 1));
        let Payload::Snapshot(snapshot) = message.payload else {
            panic!("not a snapshot");
        };
        assert_eq!(snapshot.maker_fee_override_multiplier, 0.5);
        let sub = snapshot.subaccount(0).unwrap();
        assert_eq!(sub.position_lots("sol").unwrap(), -20);
        assert_eq!(sub.orders_in("SOL").count(), 1);

        let delta = r#"{
            "channel": "traderState", "authority": "A", "traderPdaIndex": 0, "slot": 6,
            "messageType": "delta",
            "deltas": [{"subaccountIndex": 0, "sequence": 4, "collateral": "1",
                "positions": [{"symbol": "SOL", "change": "closed"}],
                "orders": [{"symbol": "SOL", "orders": [{"change": "closed",
                    "orderSequenceNumber": "9", "side": "ask", "orderType": "limit",
                    "priceTicks": "100", "priceUsd": "1.0", "sizeRemainingLots": "5",
                    "initialSizeLots": "5", "reduceOnly": false, "status": "open"}]}],
                "tradeHistory": [{"signature": "S", "timestamp": 1, "slot": 6,
                    "slotIndex": 0, "instructionIndex": 2, "eventIndex": 0,
                    "market": "SOL", "instructionType": "x", "tradeType": "market",
                    "baseQtyBefore": "0", "baseQtyAfter": "1", "size": "1",
                    "liquidity": "taker", "price": "1.5", "fee": "0", "realizedPnl": "0"}]}]
        }"#;
        let ServerFrame::TraderState(message) = parse_frame(delta).unwrap() else {
            panic!("not traderState");
        };
        let Payload::Delta(delta) = message.payload else {
            panic!("not a delta");
        };
        let sub = &delta.deltas[0];
        assert_eq!(sub.positions[0].change, Change::Closed);
        assert_eq!(sub.orders[0].orders[0].change, Some(Change::Closed));
        let trade = &sub.trade_history[0];
        assert_eq!(trade.instruction_index, 2);
        assert!(trade.is_buy().unwrap());
        assert_eq!(trade.venue_ns(), Some(1_000_000_000));
        assert_eq!(trade.fee_usd().unwrap(), Some(0.0));
        assert_eq!(trade.id(), "S:2:0");
    }

    #[test]
    fn float_printed_sizes_round_to_whole_steps() {
        let milli = DecimalStep::parse("0.001", "Phoenix", "lot").unwrap();
        assert_eq!(
            steps_near(&milli, "0.30000000000000004", "size").unwrap(),
            300
        );
        assert_eq!(steps_near(&milli, "1.25", "size").unwrap(), 1_250);
        // A market whose base lot is ten units.
        let tens = DecimalStep::parse("10", "Phoenix", "lot").unwrap();
        assert_eq!(steps_near(&tens, "30.000000000000004", "size").unwrap(), 3);
        assert!(steps_near(&milli, "0.0005", "size").is_err());
        assert!(steps_near(&milli, "-0.001", "size").is_err());
    }

    #[test]
    fn subscription_acks_and_errors() {
        let ack = r#"{"channel":"subscriptionStatus","status":"subscribed","clientId":"c",
            "subscription":{"channel":"traderState","authority":"A","traderPdaIndex":0}}"#;
        assert!(matches!(parse_frame(ack).unwrap(), ServerFrame::Subscribed));
        let error = r#"{"channel":"error","error":"bad"}"#;
        assert!(matches!(parse_frame(error).unwrap(), ServerFrame::Error(_)));
        assert!(matches!(
            parse_frame(r#"{"channel":"heartbeat"}"#).unwrap(),
            ServerFrame::Other
        ));
    }
}
