//! End-to-end tests for Phoenix order entry, against a fake exchange: the
//! Phoenix REST API, a Solana JSON-RPC node, and the `traderState` stream,
//! one shared state behind all three. The fake decodes each transaction the
//! adapter sends and applies its instructions the way the program does:
//! post-only and limit orders rest, IOC orders fill in full at their limit,
//! a cancel of an order that is gone does nothing, and every landed
//! transaction is reported on the stream as one delta. Each subscription
//! numbers its messages from 0, its snapshot's, as Phoenix does.

use super::adapter::{MarketRules, SentTx, Tracker};
use super::instructions::{
    CANCEL_ALL, CANCEL_ORDERS_BY_ID, PLACE_LIMIT_ORDER, PLACE_MARKET_ORDER, PROD_PROGRAM_ID,
    ProgramAccounts, spline_collection, trader_account,
};
use super::multi_limit_order::PLACE_MULTI_LIMIT_ORDER;
use super::wire::{ServerFrame, TraderStateMessage, parse_frame};
use super::{PhoenixLiveConfig, PhoenixStartupInfo, connect_with_limits};
use crate::live_session::RecoveryLimits;
use crate::solana::{Commitment, Pubkey, Signature, SolanaSigner};
use crate::units::DecimalStep;
use crate::worker::WorkerVenue;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

const SYMBOL: &str = "SOL";
const INSTRUMENT: &str = "PHOENIX.SOLUSDCP";
/// `tickSize` 10 quote lots with 3 base-lot decimals: a $0.01 tick, 0.001 SOL lots.
const TICK_SIZE: u64 = 10;
const BASE_LOTS_DECIMALS: i8 = 3;
/// How many blocks a served blockhash stays valid.
const BLOCKHASH_LIFETIME: u64 = 150;
/// The fees the fake charges, in bps: the market's in `exchange_view`.
const MAKER_FEE_BPS: f64 = 1.0;
const TAKER_FEE_BPS: f64 = 5.0;
/// Sent on the feed to make every subscriber drop its connection.
const DISCONNECT: &str = "disconnect";

fn key(byte: u8) -> Pubkey {
    Pubkey::from_bytes([byte; 32])
}

fn program_id() -> Pubkey {
    Pubkey::from_str(PROD_PROGRAM_ID).unwrap()
}

fn signer() -> SolanaSigner {
    SolanaSigner::from_seed([9; 32])
}

fn authority() -> String {
    signer().pubkey().to_string()
}

/// A resting order on the fake book.
#[derive(Clone, Debug)]
struct Resting {
    seq: u64,
    bid: bool,
    price_ticks: u64,
    remaining: u64,
    initial: u64,
}

/// One instruction of a decoded transaction.
#[derive(Clone, Debug)]
struct DecodedIx {
    program: Pubkey,
    accounts: Vec<Pubkey>,
    data: Vec<u8>,
}

#[derive(Clone, Debug)]
struct DecodedTx {
    signature: String,
    blockhash: [u8; 32],
    priority_fee_lamports: u64,
    instructions: Vec<DecodedIx>,
}

impl DecodedTx {
    /// The discriminants of its Phoenix instructions, in order.
    fn phoenix_ops(&self) -> Vec<[u8; 8]> {
        self.instructions
            .iter()
            .filter(|ix| ix.program == program_id())
            .map(|ix| ix.data[..8].try_into().unwrap())
            .collect()
    }
}

#[derive(Default)]
struct Exchange {
    orders: Vec<Resting>,
    /// Orders the account rests in another market.
    foreign_orders: usize,
    position: i64,
    /// An older position the REST replica still serves.
    rest_position: Option<i64>,
    account_reads: usize,
    /// The REST snapshot's sequence; the stream numbers its own.
    sequence: u64,
    slot: u64,
    block_height: u64,
    blockhashes_served: u8,
    /// Hold one RPC response while the test queues work and closes the sender.
    pause_rpc: Option<(&'static str, tokio::sync::oneshot::Receiver<()>)>,
    next_seq: u64,
    /// Signatures with a status: their slot, error, and commitment.
    statuses: HashMap<String, (u64, Option<Value>, &'static str)>,
    /// Every transaction received, landed or not.
    received: Vec<DecodedTx>,
    /// A JSON-RPC error to answer the next `sendTransaction` with.
    refuse_next: Option<Value>,
    /// Take the next transaction but never land it.
    drop_next: bool,
    /// Apply the dropped placement immediately after the first sweep.
    land_after_sweep: bool,
    status_polls: Vec<u64>,
    history_lag: u64,
    history_reads: usize,
    fail_status_until_second_sweep: bool,
    /// Take the next transaction, report it `processed` with this error,
    /// and never confirm it: a minority fork's.
    processed_error_next: Option<Value>,
    /// Skip a sequence number before the next delta.
    gap_next: bool,
    feed: Option<broadcast::Sender<String>>,
    maker_fills: u64,
    /// `traderState` subscriptions served.
    subscriptions: usize,
    /// List the market as isolated-margin only.
    isolated_only: bool,
    /// Skip any order at this price in `PlaceMultiLimitOrder`, simulating a
    /// crossing post-only order silently skipped by the program.
    skip_multi_limit_price: Option<u64>,
    /// Samples returned by `getRecentPrioritizationFees` (in micro-lamports/CU).
    recent_prioritization_fees: Vec<u64>,
}

impl Exchange {
    fn row(&self, order: &Resting, change: Option<&str>) -> Value {
        let mut row = json!({
            "orderSequenceNumber": order.seq.to_string(),
            "side": if order.bid { "bid" } else { "ask" },
            "orderType": "limit",
            "priceTicks": order.price_ticks.to_string(),
            "priceUsd": "0",
            "sizeRemainingLots": order.remaining.to_string(),
            "initialSizeLots": order.initial.to_string(),
            "reduceOnly": false,
            "status": "open",
        });
        if let Some(change) = change {
            row["change"] = json!(change);
        }
        row
    }

    fn snapshot_body(&self) -> Value {
        let mut orders = vec![json!({
            "symbol": SYMBOL,
            "orders": self.orders.iter().map(|order| self.row(order, None)).collect::<Vec<_>>(),
        })];
        if self.foreign_orders > 0 {
            orders.push(json!({
                "symbol": "ETH",
                "orders": (0..self.foreign_orders).map(|i| self.row(&Resting {
                    seq: 900 + i as u64, bid: true, price_ticks: 1, remaining: 1, initial: 1,
                }, None)).collect::<Vec<_>>(),
            }));
        }
        json!({
            "makerFeeOverrideMultiplier": 1.0,
            "takerFeeOverrideMultiplier": 1.0,
            "subaccounts": [{
                "subaccountIndex": 0,
                "sequence": self.sequence,
                "collateral": "1000000000",
                "positions": [{"symbol": SYMBOL, "basePositionLots": self.position.to_string()}],
                "orders": orders,
            }],
        })
    }

    fn snapshot_message(&self) -> String {
        let mut message = self.snapshot_body();
        message["subaccounts"][0]["sequence"] = json!(0);
        message["channel"] = json!("traderState");
        message["authority"] = json!(authority());
        message["traderPdaIndex"] = json!(0);
        message["slot"] = json!(self.slot);
        message["messageType"] = json!("snapshot");
        message.to_string()
    }

    /// Bump the sequence and publish one delta.
    fn publish(&mut self, rows: Vec<Value>, trades: Vec<Value>, position_moved: bool) {
        self.sequence += 1;
        let gap = std::mem::take(&mut self.gap_next);
        let positions = if !position_moved {
            json!([])
        } else if self.position == 0 {
            json!([{"symbol": SYMBOL, "change": "closed"}])
        } else {
            json!([{"symbol": SYMBOL, "change": "updated",
                "position": {"basePositionLots": self.position.to_string()}}])
        };
        let message = json!({
            "channel": "traderState",
            "authority": authority(),
            "traderPdaIndex": 0,
            "slot": self.slot,
            "gap": gap,
            "messageType": "delta",
            "deltas": [{
                "subaccountIndex": 0,
                "sequence": self.sequence,
                "collateral": "1000000000",
                "positions": positions,
                "orders": [{"symbol": SYMBOL, "orders": rows}],
                "tradeHistory": trades,
            }],
        });
        if let Some(feed) = &self.feed {
            let _ = feed.send(message.to_string());
        }
    }

    /// Drop every stream connection.
    fn disconnect(&self) {
        if let Some(feed) = &self.feed {
            let _ = feed.send(DISCONNECT.to_string());
        }
    }

    /// Apply a landed transaction's Phoenix instructions.
    fn apply(&mut self, tx: &DecodedTx) {
        self.slot += 1;
        let mut rows = Vec::new();
        let mut trades = Vec::new();
        let mut position_moved = false;
        let phoenix = tx
            .instructions
            .iter()
            .filter(|ix| ix.program == program_id());
        // `instructionIndex` counts Phoenix instructions only.
        for (index, ix) in phoenix.enumerate() {
            let data = &ix.data;
            let discriminant: [u8; 8] = data[..8].try_into().unwrap();
            let u64_at = |at: usize| u64::from_le_bytes(data[at..at + 8].try_into().unwrap());
            if discriminant == PLACE_LIMIT_ORDER {
                let order = Resting {
                    seq: self.next_seq,
                    bid: data[9] == 0,
                    price_ticks: u64_at(10),
                    remaining: u64_at(18),
                    initial: u64_at(18),
                };
                self.next_seq += 1;
                rows.push(self.row(&order, Some("updated")));
                self.orders.push(order);
            } else if discriminant == PLACE_MULTI_LIMIT_ORDER {
                let mut cursor = 8;
                for bid in [true, false] {
                    let count = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap());
                    cursor += 4;
                    for _ in 0..count {
                        let price_ticks = u64_at(cursor);
                        let lots = u64_at(cursor + 8);
                        cursor += 16;
                        if data[cursor] == 1 {
                            cursor += 9;
                        } else {
                            cursor += 1;
                        }
                        if self.skip_multi_limit_price == Some(price_ticks) {
                            continue;
                        }
                        let order = Resting {
                            seq: self.next_seq,
                            bid,
                            price_ticks,
                            remaining: lots,
                            initial: lots,
                        };
                        self.next_seq += 1;
                        rows.push(self.row(&order, Some("updated")));
                        self.orders.push(order);
                    }
                }
            } else if discriminant == PLACE_MARKET_ORDER {
                assert_eq!(data[8], 2, "PlaceMarketOrder carries an IOC packet");
                let bid = data[9] == 0;
                let (price_ticks, lots) = (u64_at(11), u64_at(19));
                position_moved = true;
                trades.push(self.trade(&tx.signature, index, bid, price_ticks, lots, "taker"));
            } else if discriminant == CANCEL_ORDERS_BY_ID {
                let count = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;
                for i in 0..count {
                    let at = 12 + i * 20;
                    let (price, seq) = (u64_at(at + 4), u64_at(at + 12));
                    if let Some(found) = self
                        .orders
                        .iter()
                        .position(|o| o.seq == seq && o.price_ticks == price)
                    {
                        let order = self.orders.remove(found);
                        rows.push(self.row(&order, Some("closed")));
                    }
                }
            } else if discriminant == CANCEL_ALL {
                for order in std::mem::take(&mut self.orders) {
                    rows.push(self.row(&order, Some("closed")));
                }
            } else {
                panic!("unexpected Phoenix instruction {discriminant:?}");
            }
        }
        // Every landed transaction reaches the stream, at least as the
        // order-history rows the adapter does not read.
        self.publish(rows, trades, position_moved);
        self.statuses
            .insert(tx.signature.clone(), (self.slot, None, "finalized"));
    }

    /// A `tradeHistory` row of the account's fill, which moves its position,
    /// with the fee and the float-printed quantities the indexer reports.
    fn trade(
        &mut self,
        signature: &str,
        index: usize,
        bid: bool,
        price_ticks: u64,
        lots: u64,
        liquidity: &str,
    ) -> Value {
        let before = self.position;
        self.position += if bid { lots as i64 } else { -(lots as i64) };
        let price = price_ticks as f64 / 100.0;
        let size = lots as f64 / 1_000.0;
        let bps = if liquidity == "maker" {
            MAKER_FEE_BPS
        } else {
            TAKER_FEE_BPS
        };
        json!({
            "signature": signature,
            "fillId": format!("{signature}-fill-{index}"),
            "timestamp": 1_700_000_000u64 + self.slot, "slot": self.slot, "slotIndex": 0,
            "instructionIndex": index, "eventIndex": 0,
            "market": SYMBOL, "instructionType": "placeMarketOrder",
            "tradeType": if liquidity == "maker" { "limit" } else { "market" },
            "baseQtyBefore": (before as f64 / 1_000.0).to_string(),
            "baseQtyAfter": (self.position as f64 / 1_000.0).to_string(),
            "size": size.to_string(),
            "liquidity": liquidity,
            "price": price.to_string(),
            "fee": (price * size * bps / 10_000.0).to_string(),
            "realizedPnl": "0",
        })
    }

    /// A taker elsewhere fills `lots` of resting order `seq`. A full fill
    /// closes the row, which repeats the order's last size, as Phoenix does.
    fn maker_fill(&mut self, seq: u64, lots: u64) {
        self.maker_fills_in_one_delta(&[(seq, lots)], false);
    }

    /// Fills of resting orders, `(seq, lots)` each, reported in one delta,
    /// as the server batches what happens in 500 ms. With `close_rest`
    /// every order filled also leaves the book, its rest cancelled.
    fn maker_fills_in_one_delta(&mut self, fills: &[(u64, u64)], close_rest: bool) {
        self.slot += 1;
        let (mut rows, mut trades) = (Vec::new(), Vec::new());
        for &(seq, lots) in fills {
            let at = self
                .orders
                .iter()
                .position(|o| o.seq == seq)
                .expect("order rests");
            let order = self.orders[at].clone();
            self.maker_fills += 1;
            let signature = format!("maker-{}", self.maker_fills);
            trades.push(self.trade(&signature, 0, order.bid, order.price_ticks, lots, "maker"));
            if lots == order.remaining || close_rest {
                self.orders.remove(at);
                rows.push(self.row(&order, Some("closed")));
            } else {
                self.orders[at].remaining -= lots;
                rows.push(self.row(&self.orders[at], Some("updated")));
            }
        }
        self.publish(rows, trades, true);
    }

    fn rpc(&mut self, request: &Value) -> Value {
        let ok = |result: Value| json!({"jsonrpc": "2.0", "id": request["id"], "result": result});
        match request["method"].as_str().unwrap() {
            "getLatestBlockhash" => {
                self.blockhashes_served += 1;
                ok(json!({
                    "context": {"slot": self.slot + u64::from(self.blockhashes_served)},
                    "value": {
                        "blockhash": key(self.blockhashes_served).to_string(),
                        "lastValidBlockHeight": self.block_height + BLOCKHASH_LIFETIME,
                    },
                }))
            }
            "getBlockHeight" => ok(json!(self.block_height)),
            "getEpochInfo" => {
                ok(json!({"blockHeight": self.block_height, "absoluteSlot": self.slot}))
            }
            "getBalance" => ok(json!({"context": {"slot": self.slot}, "value": 2_000_000_000u64})),
            "getSignatureStatuses" => {
                self.status_polls.push(crate::worker::now_timestamp_ns());
                if self.fail_status_until_second_sweep && self.received.len() < 3 {
                    return json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32005,"message":"unavailable"}});
                }
                let mut slot = self.slot;
                if request["params"][1]["searchTransactionHistory"] == true {
                    self.history_reads += 1;
                    slot -= self.history_lag;
                }
                let statuses: Vec<Value> = request["params"][0]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(
                        |signature| match self.statuses.get(signature.as_str().unwrap()) {
                            Some((slot, err, commitment)) => json!({
                                "slot": slot,
                                "confirmations": (*commitment != "finalized").then_some(0),
                                "err": err,
                                "confirmationStatus": commitment,
                            }),
                            None => Value::Null,
                        },
                    )
                    .collect();
                ok(json!({"context": {"slot": slot}, "value": statuses}))
            }
            "getRecentPrioritizationFees" => {
                let entries: Vec<Value> = self
                    .recent_prioritization_fees
                    .iter()
                    .enumerate()
                    .map(
                        |(i, &fee)| json!({"slot": self.slot + i as u64, "prioritizationFee": fee}),
                    )
                    .collect();
                ok(json!(entries))
            }
            "sendTransaction" => {
                let tx = decode(request["params"][0].as_str().unwrap());
                // A transaction sent again is the same transaction.
                if self
                    .received
                    .iter()
                    .any(|seen| seen.signature == tx.signature)
                {
                    return ok(json!(tx.signature));
                }
                self.received.push(tx.clone());
                if let Some(mut error) = self.refuse_next.take() {
                    error["id"] = request["id"].clone();
                    return error;
                }
                if std::mem::take(&mut self.drop_next) {
                    return ok(json!(tx.signature));
                }
                if let Some(err) = self.processed_error_next.take() {
                    self.statuses.insert(
                        tx.signature.clone(),
                        (self.slot + 1, Some(err), "processed"),
                    );
                    return ok(json!(tx.signature));
                }
                self.apply(&tx);
                if tx.phoenix_ops() == vec![CANCEL_ALL]
                    && std::mem::take(&mut self.land_after_sweep)
                {
                    let late = self.received[0].clone();
                    assert_eq!(late.phoenix_ops(), vec![PLACE_LIMIT_ORDER]);
                    self.apply(&late);
                }
                ok(json!(tx.signature))
            }
            other => panic!("unexpected JSON-RPC method {other}"),
        }
    }
}

/// A SIMD-0385 v1 transaction, as `sendTransaction` takes it in base64.
fn decode(base64_tx: &str) -> DecodedTx {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(base64_tx)
        .unwrap();
    assert!(bytes.len() <= crate::solana::MAX_V1_TX_BYTES);
    assert_eq!(
        bytes[0],
        crate::solana::V1_PREFIX,
        "expected SIMD-0385 v1 tx"
    );
    let num_sigs = usize::from(bytes[1]);
    assert_eq!(num_sigs, 1, "one signer");
    let config_mask = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    assert_eq!(
        config_mask & 0b0111,
        0b0111,
        "v1 tx must carry priority_fee_lamports and compute_unit_limit"
    );
    let blockhash: [u8; 32] = bytes[8..40].try_into().unwrap();
    let ix_count = usize::from(bytes[40]);
    let addr_count = usize::from(bytes[41]);
    let mut at = 42;
    let keys: Vec<Pubkey> = (0..addr_count)
        .map(|_| {
            let key = Pubkey::from_bytes(bytes[at..at + 32].try_into().unwrap());
            at += 32;
            key
        })
        .collect();
    let priority_fee_lamports = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
    at += 8;
    // compute_unit_limit
    at += 4;
    if config_mask & 0b1000 != 0 {
        at += 4;
    }
    if config_mask & 0b1_0000 != 0 {
        at += 4;
    }
    let mut headers = Vec::with_capacity(ix_count);
    for _ in 0..ix_count {
        let program_idx = usize::from(bytes[at]);
        let acct_count = usize::from(bytes[at + 1]);
        let data_len = usize::from(u16::from_le_bytes(
            bytes[at + 2..at + 4].try_into().unwrap(),
        ));
        at += 4;
        headers.push((program_idx, acct_count, data_len));
    }
    let mut instructions = Vec::with_capacity(ix_count);
    for (program_idx, acct_count, data_len) in headers {
        let accounts = (0..acct_count)
            .map(|_| {
                let k = keys[usize::from(bytes[at])];
                at += 1;
                k
            })
            .collect();
        let data = bytes[at..at + data_len].to_vec();
        at += data_len;
        instructions.push(DecodedIx {
            program: keys[program_idx],
            accounts,
            data,
        });
    }
    let signature = Signature(bytes[at..at + 64].try_into().unwrap()).to_string();
    at += 64;
    assert_eq!(at, bytes.len(), "the whole v1 transaction decodes");
    DecodedTx {
        signature,
        blockhash,
        priority_fee_lamports,
        instructions,
    }
}

fn exchange_view(isolated_only: bool) -> Value {
    let program = ProgramAccounts::derive(program_id()).unwrap();
    let mut view = json!({
        "keys": {
            "programId": PROD_PROGRAM_ID,
            "globalConfig": program.global_config.to_string(),
            "perpAssetMap": key(3).to_string(),
            "globalTraderIndex": [key(4).to_string()],
            "activeTraderBuffer": [key(5).to_string()],
        },
        "markets": [{
            "symbol": SYMBOL,
            "assetId": 1,
            "marketStatus": "active",
            "marketPubkey": key(6).to_string(),
            "splinePubkey": spline_collection(&program_id(), &key(6)).unwrap().to_string(),
            "takerFee": TAKER_FEE_BPS / 10_000.0,
            "makerFee": MAKER_FEE_BPS / 10_000.0,
            "isolatedOnly": isolated_only,
            "tickSize": TICK_SIZE,
            "baseLotsDecimals": BASE_LOTS_DECIMALS,
        }],
    });
    let mut eth = view["markets"][0].clone();
    eth["symbol"] = json!("ETH");
    eth["assetId"] = json!(2);
    view["markets"].as_array_mut().unwrap().push(eth);
    view
}

struct FakePhoenix {
    http_url: String,
    ws_url: String,
    state: Arc<Mutex<Exchange>>,
    _stop: tokio::sync::oneshot::Sender<()>,
}

async fn read_request(stream: &mut TcpStream) -> Option<(String, String, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let length = head
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .map(|v| v.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    while buf.len() < header_end + length {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let mut first = head.lines().next()?.split_whitespace();
    let method = first.next()?.to_string();
    let path = first.next()?.to_string();
    Some((method, path, buf[header_end..header_end + length].to_vec()))
}

impl FakePhoenix {
    fn start(exchange: Exchange) -> Self {
        let state = Arc::new(Mutex::new(Exchange {
            block_height: 1_000,
            slot: 100,
            next_seq: 1,
            feed: Some(broadcast::channel(256).0),
            ..exchange
        }));
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel(1);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let shared = Arc::clone(&state);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx
                    .send((http.local_addr().unwrap(), ws.local_addr().unwrap()))
                    .unwrap();
                let http_state = Arc::clone(&shared);
                tokio::spawn(async move {
                    while let Ok((mut stream, _)) = http.accept().await {
                        let state = Arc::clone(&http_state);
                        tokio::spawn(async move {
                            let Some((method, path, body)) = read_request(&mut stream).await else {
                                return;
                            };
                            let mut pause = None;
                            let reply = {
                                let mut state = state.lock().unwrap();
                                if method == "POST" {
                                    let request: Value = serde_json::from_slice(&body).unwrap();
                                    if state.pause_rpc.as_ref().is_some_and(|(name, _)| request["method"] == *name) {
                                        pause = state.pause_rpc.take();
                                    }
                                    state.rpc(&request)
                                } else if path == "/v1/view/exchange" {
                                    exchange_view(state.isolated_only)
                                } else if path.starts_with(&format!(
                                    "/v1/trader/state/{}?traderPdaIndex=0",
                                    authority()
                                )) {
                                    state.account_reads += 1;
                                    let mut snapshot = state.snapshot_body();
                                    if let Some(lots) = state.rest_position {
                                        snapshot["subaccounts"][0]["positions"][0]["basePositionLots"] = json!(lots.to_string());
                                    }
                                    json!({"snapshot": snapshot})
                                } else {
                                    panic!("unexpected request {method} {path}");
                                }
                            }
                            .to_string();
                            if let Some((_, release)) = pause {
                                let _ = release.await;
                            }
                            let response = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                                 Content-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                                reply.len()
                            );
                            let _ = stream.write_all(response.as_bytes()).await;
                        });
                    }
                });
                let ws_state = Arc::clone(&shared);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = ws.accept().await {
                        let state = Arc::clone(&ws_state);
                        tokio::spawn(serve_stream(stream, state));
                    }
                });
                let _ = stopped.await;
            });
        });
        let (http, ws) = addr_rx.recv().unwrap();
        Self {
            http_url: format!("http://{http}"),
            ws_url: format!("ws://{ws}"),
            state,
            _stop: stop,
        }
    }

    fn config(&self) -> PhoenixLiveConfig {
        PhoenixLiveConfig {
            pending_markets: vec![],
            rpc_url: format!("{}/rpc", self.http_url),
            send_urls: Vec::new(),
            rest_url: self.http_url.clone(),
            ws_url: self.ws_url.clone(),
            signer: signer(),
            instrument: InstrumentId::from(INSTRUMENT),
            asset_id: None,
            program_id: program_id(),
            trader_pda_index: 0,
            subaccount_index: 0,
            compute_unit_limit: 400_000,
            priority_fee_lamports: None,
            max_priority_fee_lamports: 100_000,
            skip_preflight: false,
            commitment: Commitment::Confirmed,
            expected_tick_size: Some(0.01),
            maker_fee_bps: None,
            taker_fee_bps: None,
            shutdown_grace: Duration::from_secs(20),
        }
    }

    fn connect(&self) -> (WorkerVenue, PhoenixStartupInfo) {
        connect_with_limits(self.config(), RecoveryLimits::default()).unwrap()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Exchange> {
        self.state.lock().unwrap()
    }
}

/// One `traderState` subscriber: the snapshot on subscribe, then every
/// delta, numbered from the snapshot's 0.
async fn serve_stream(stream: TcpStream, state: Arc<Mutex<Exchange>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let Some(Ok(Message::Text(subscribe))) = ws.next().await else {
        return;
    };
    let subscribe: Value = serde_json::from_str(&subscribe).unwrap();
    assert_eq!(subscribe["subscription"]["channel"], "traderState");
    assert_eq!(subscribe["subscription"]["authority"], authority());
    let (snapshot, mut feed) = {
        let mut state = state.lock().unwrap();
        state.subscriptions += 1;
        let feed = state.feed.as_ref().unwrap().subscribe();
        (state.snapshot_message(), feed)
    };
    let mut sequence = 0;
    let subscribed = json!({"channel": "subscriptionStatus", "status": "subscribed"});
    if ws
        .send(Message::Text(subscribed.to_string().into()))
        .await
        .is_err()
        || ws.send(Message::Text(snapshot.into())).await.is_err()
    {
        return;
    }
    loop {
        tokio::select! {
            frame = ws.next() => match frame {
                Some(Ok(Message::Ping(data))) => { let _ = ws.send(Message::Pong(data)).await; }
                Some(Ok(_)) => {}
                _ => return,
            },
            message = feed.recv() => match message {
                Ok(message) if message == DISCONNECT => return,
                Ok(message) => {
                    let mut message: Value = serde_json::from_str(&message).unwrap();
                    if message["gap"].as_bool() == Some(true) {
                        sequence += 1;
                    }
                    for delta in message["deltas"].as_array_mut().unwrap() {
                        sequence += 1;
                        delta["sequence"] = json!(sequence);
                    }
                    let text = message.to_string();
                    if ws.send(Message::Text(text.into())).await.is_err() { return }
                }
                Err(_) => return,
            },
        }
    }
}

fn submit(id: &str, side: Side, price: f64, quantity: f64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from(INSTRUMENT),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only,
        reference_price: None,
    }
}

fn ioc(id: &str, side: Side, price: f64, quantity: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        ..submit(id, side, price, quantity, false)
    }
}

fn cancel(id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from(INSTRUMENT),
        side,
    }
}

/// Poll until `done` holds for the events seen so far, or fail.
fn wait_until(
    venue: &mut WorkerVenue,
    what: &str,
    done: impl Fn(&[OrderEvent]) -> bool,
) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut events = Vec::new();
    loop {
        events.extend(venue.poll());
        if done(&events) {
            return events;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {events:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn is_for(event: &OrderEvent, id: &str) -> bool {
    event.internal_order_id().as_str() == id
}

fn accepted(events: &[OrderEvent], id: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(e, OrderEvent::Accepted { .. }) && is_for(e, id))
}

fn cancel_accepted(events: &[OrderEvent], id: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(e, OrderEvent::CancelAccepted { .. }) && is_for(e, id))
}

/// The venue order ID an order was accepted with: `"<ticks>:<sequence>"`.
fn venue_order_id(events: &[OrderEvent], id: &str) -> String {
    events
        .iter()
        .find_map(|event| match event {
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } if internal_order_id.as_str() == id => Some(venue_order_id.to_string()),
            _ => None,
        })
        .unwrap()
}

#[test]
fn startup_cancels_resting_orders_and_reads_the_position() {
    let server = FakePhoenix::start(Exchange {
        orders: vec![Resting {
            seq: 41,
            bid: false,
            price_ticks: 15_500,
            remaining: 300,
            initial: 500,
        }],
        position: -2_500,
        rest_position: Some(0),
        sequence: 7,
        ..Exchange::default()
    });
    let (venue, info) = server.connect();
    assert_eq!(info.cancelled_at_startup, 1);
    assert_eq!(info.starting_position, -2.5);
    assert_eq!(info.authority, authority());
    let trader = trader_account(&program_id(), &signer().pubkey(), 0, 0).unwrap();
    assert_eq!(info.trader_account, trader.to_string());
    assert_eq!((info.maker_fee_bps, info.taker_fee_bps), (1.0, 5.0));
    assert_eq!(info.definition.instrument, INSTRUMENT);
    {
        let state = server.lock();
        assert!(state.orders.is_empty());
        assert_eq!(state.received.len(), 1);
        let cancel_all = &state.received[0];
        assert_eq!(cancel_all.phoenix_ops(), vec![CANCEL_ALL]);
        let ix = cancel_all
            .instructions
            .iter()
            .find(|ix| ix.program == program_id())
            .unwrap();
        // Signer, trader account, then the market's orderbook and spline.
        assert_eq!(ix.accounts[3], signer().pubkey());
        assert_eq!(ix.accounts[4], trader);
        assert_eq!(ix.accounts[ix.accounts.len() - 2], key(6));
    }
    drop(venue);
}

#[test]
fn startup_refuses_an_account_resting_orders_in_another_market() {
    let server = FakePhoenix::start(Exchange {
        foreign_orders: 1,
        ..Exchange::default()
    });
    let error = connect_with_limits(server.config(), RecoveryLimits::default())
        .err()
        .expect("startup refuses");
    assert!(error.to_string().contains("ETH"), "{error}");
    let mut config = server.config();
    config
        .pending_markets
        .push((InstrumentId::from("PHOENIX.ETHUSDCP"), Some(2)));
    let (venue, _) = connect_with_limits(config, RecoveryLimits::default()).unwrap();
    drop(venue);
    assert!(server.lock().received.is_empty());
}

/// Order entry trades the cross-margin subaccount, which an isolated-only
/// market refuses orders from: startup stops before it cancels or sends.
#[test]
fn startup_refuses_an_isolated_only_market() {
    let server = FakePhoenix::start(Exchange {
        isolated_only: true,
        ..Exchange::default()
    });
    let error = connect_with_limits(server.config(), RecoveryLimits::default())
        .err()
        .expect("startup refuses");
    assert!(
        error.to_string().contains("isolated-margin only"),
        "{error}"
    );
    assert!(server.lock().received.is_empty());
}

/// Config validation refuses it too; a config built in code meets this.
#[test]
fn startup_refuses_an_isolated_subaccount() {
    let server = FakePhoenix::start(Exchange::default());
    let config = PhoenixLiveConfig {
        subaccount_index: 1,
        ..server.config()
    };
    let error = connect_with_limits(config, RecoveryLimits::default())
        .err()
        .expect("startup refuses");
    assert!(
        error.to_string().contains("cross-margin subaccount 0 only"),
        "{error}"
    );
    assert!(server.lock().received.is_empty());
}

#[test]
fn a_resting_order_acks_from_its_row_and_fills_in_parts() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("bid-1", Side::Buy, 150.25, 0.5, true))
        .unwrap();
    let events = wait_until(&mut venue, "the ack", |e| accepted(e, "bid-1"));
    assert_eq!(venue_order_id(&events, "bid-1"), "15025:1");
    {
        let state = server.lock();
        let place = state.received.last().unwrap();
        assert_eq!(place.phoenix_ops(), vec![PLACE_LIMIT_ORDER]);
        assert_eq!(
            place.instructions.len(),
            1,
            "v1 carries compute budget in header, so only the order instruction"
        );
        let order = &state.orders[0];
        assert!(order.bid);
        assert_eq!((order.price_ticks, order.initial), (15_025, 500));
    }

    // A partial fill shows as a smaller row, the rest as a closed row that
    // still repeats the size that rested before it.
    server.lock().maker_fill(1, 200);
    let events = wait_until(&mut venue, "the partial fill", |e| {
        e.iter().any(|e| matches!(e, OrderEvent::Filled { .. }))
    });
    let OrderEvent::Filled {
        quantity,
        price,
        liquidity,
        left_book,
        fee_quote,
        ..
    } = events
        .iter()
        .find(|e| matches!(e, OrderEvent::Filled { .. }))
        .unwrap()
    else {
        unreachable!()
    };
    assert_eq!((*quantity, *price, *left_book), (0.2, 150.25, false));
    assert_eq!(*liquidity, FillLiquidity::Passive);
    assert!((fee_quote - 150.25 * 0.2 * 1.0 / 10_000.0).abs() < 1e-12);

    server.lock().maker_fill(1, 300);
    let events = wait_until(&mut venue, "the final fill", |e| {
        e.iter().any(|e| {
            matches!(
                e,
                OrderEvent::Filled {
                    left_book: true,
                    ..
                }
            )
        })
    });
    let fills: Vec<f64> = events
        .iter()
        .filter_map(|e| match e {
            OrderEvent::Filled { quantity, .. } => Some(*quantity),
            _ => None,
        })
        .collect();
    assert_eq!(
        fills,
        vec![0.3],
        "the closed row's stale size is not a second fill"
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, OrderEvent::Expired { .. }))
    );
    drop(venue);
}

#[test]
fn an_ioc_fills_from_its_taker_row() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(ioc("take-1", Side::Sell, 149.5, 1.25))
        .unwrap();
    let events = wait_until(&mut venue, "the taker fill", |e| {
        e.iter().any(|e| matches!(e, OrderEvent::Filled { .. }))
    });
    assert!(accepted(&events, "take-1"));
    let OrderEvent::Filled {
        quantity,
        price,
        liquidity,
        side,
        left_book,
        transaction_hash,
        fee_quote,
        ..
    } = events
        .iter()
        .find(|e| matches!(e, OrderEvent::Filled { .. }))
        .unwrap()
    else {
        unreachable!()
    };
    assert_eq!(
        (*quantity, *price, *side, *left_book),
        (1.25, 149.5, Side::Sell, true)
    );
    assert_eq!(*liquidity, FillLiquidity::Aggressive);
    assert!((fee_quote - 149.5 * 1.25 * 5.0 / 10_000.0).abs() < 1e-12);
    let state = server.lock();
    let tx = state.received.last().unwrap();
    assert_eq!(tx.phoenix_ops(), vec![PLACE_MARKET_ORDER]);
    assert_eq!(transaction_hash.as_deref(), Some(tx.signature.as_str()));
    assert_eq!(state.position, -1_250);
}

#[test]
fn a_cancel_before_the_ack_waits_for_the_row() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("ask-1", Side::Sell, 151.0, 1.0, true))
        .unwrap();
    venue.cancel(cancel("ask-1", Side::Sell)).unwrap();
    let events = wait_until(&mut venue, "the cancel", |e| cancel_accepted(e, "ask-1"));
    assert!(accepted(&events, "ask-1"));
    let state = server.lock();
    assert!(state.orders.is_empty());
    let ops: Vec<Vec<[u8; 8]>> = state.received.iter().map(DecodedTx::phoenix_ops).collect();
    assert_eq!(
        ops,
        vec![vec![PLACE_LIMIT_ORDER], vec![CANCEL_ORDERS_BY_ID]]
    );
}

/// A cancel of a filled order only logs on Phoenix, so a replace sent as one
/// transaction would rest the child after its parent filled.
#[test]
fn a_replace_is_refused_and_the_parent_keeps_resting() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("q-1", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "the ack", |e| accepted(e, "q-1"));
    let sent = server.lock().received.len();
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("q-1", Side::Buy),
            submit: submit("q-2", Side::Buy, 151.0, 1.0, true),
        })
        .unwrap();
    let events = wait_until(&mut venue, "the refusal", |e| {
        e.iter().any(|e| matches!(e, OrderEvent::Rejected { .. }))
    });
    assert!(events.iter().any(|e| matches!(
        e,
        OrderEvent::Rejected { reason: RejectReason::InvalidOrder(_), .. } if is_for(e, "q-2")
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        OrderEvent::CancelRejected { reason: RejectReason::BatchRolledBack, .. } if is_for(e, "q-1")
    )));
    let state = server.lock();
    assert_eq!(state.received.len(), sent, "nothing was sent");
    assert_eq!(state.orders.len(), 1);
}

#[test]
fn a_cancel_all_is_one_instruction_and_ends_every_order() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("b-1", Side::Buy, 149.0, 1.0, true))
        .unwrap();
    venue
        .submit(submit("a-1", Side::Sell, 152.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "both acks", |e| {
        accepted(e, "b-1") && accepted(e, "a-1")
    });
    venue
        .cancel_all(vec![cancel("b-1", Side::Buy), cancel("a-1", Side::Sell)])
        .unwrap();
    wait_until(&mut venue, "both cancels", |e| {
        cancel_accepted(e, "b-1") && cancel_accepted(e, "a-1")
    });
    let state = server.lock();
    assert!(state.orders.is_empty());
    assert_eq!(
        state.received.last().unwrap().phoenix_ops(),
        vec![CANCEL_ALL]
    );
}

#[test]
fn a_blockhash_the_node_does_not_know_is_refetched_for_the_next_send() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    server.lock().refuse_next = Some(json!({
        "jsonrpc": "2.0",
        "error": {
            "code": -32002,
            "message": "Transaction simulation failed: Blockhash not found",
            "data": {"err": "BlockhashNotFound", "logs": []},
        },
    }));
    venue
        .submit(submit("stale", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    let events = wait_until(&mut venue, "the refusal", |e| {
        e.iter().any(|e| matches!(e, OrderEvent::Rejected { .. }))
    });
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected {
            reason: RejectReason::NotSent(_),
            ..
        }
    ));
    venue
        .submit(submit("fresh", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "the ack", |e| accepted(e, "fresh"));
    let state = server.lock();
    let [.., stale, fresh] = state.received.as_slice() else {
        panic!("two sends");
    };
    assert_ne!(
        stale.blockhash, fresh.blockhash,
        "the refused blockhash was dropped"
    );
}

#[test]
fn a_send_that_never_lands_is_refused_once_its_blockhash_expires() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    server.lock().drop_next = true;
    venue
        .submit(submit("lost", Side::Sell, 151.0, 1.0, true))
        .unwrap();
    // The node took it, so it is only lost once the chain passes the
    // blockhash's last valid height.
    std::thread::sleep(Duration::from_millis(900));
    assert!(
        venue.poll().is_empty(),
        "nothing is decided before the blockhash expires"
    );
    server.lock().history_lag = 1;
    server.lock().block_height += BLOCKHASH_LIFETIME + 1;
    wait_for(&server, "stale history", |s| s.history_reads >= 2);
    assert!(venue.poll().is_empty());
    server.lock().history_lag = 0;
    let events = wait_until(&mut venue, "the expiry", |e| {
        e.iter().any(|e| matches!(e, OrderEvent::Rejected { .. }))
    });
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected { reason: RejectReason::NotSent(_), .. } if is_for(&events[0], "lost")
    ));
    assert_eq!(server.lock().received.len(), 1, "never signed again");

    venue
        .submit(submit("next", Side::Sell, 151.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "the ack", |e| accepted(e, "next"));
    let state = server.lock();
    assert_ne!(
        state.received[0].blockhash, state.received[1].blockhash,
        "the expired blockhash was dropped"
    );
}

#[test]
fn every_request_is_timed() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("off-grid", Side::Buy, 150.005, 1.0, true))
        .unwrap();
    venue
        .submit(submit("sent", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "both answers", |e| {
        accepted(e, "sent") && e.iter().any(|e| is_for(e, "off-grid"))
    });
    wait_for(&server, "the first status poll", |state| {
        !state.status_polls.is_empty()
    });
    let timings = venue.poll_action_lifecycle_timestamps();
    let timing = |id: &str| {
        timings
            .iter()
            .find(|t| t.internal_order_id.as_str() == id)
            .unwrap_or_else(|| panic!("{id} is timed"))
            .timing
    };
    assert!(timing("off-grid").send_start_ts.is_none());
    assert!(timing("off-grid").receipt_poll_start_ts.is_none());
    assert!(timing("off-grid").worker_receive_ts.is_none());
    assert!(timing("sent").send_start_ts.is_some());
    // `sendTransaction` returns only with the node's reply.
    assert!(timing("sent").send_done_ts.is_none());
    assert!(timing("sent").worker_receive_ts.unwrap() <= timing("sent").send_start_ts.unwrap());
}

#[test]
fn an_order_the_session_did_not_place_stops_the_venue() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    {
        let mut state = server.lock();
        let order = Resting {
            seq: 77,
            bid: true,
            price_ticks: 100,
            remaining: 1,
            initial: 1,
        };
        let row = state.row(&order, Some("updated"));
        state.orders.push(order);
        state.publish(vec![row], vec![], false);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let error: ExecutionError = loop {
        if let Err(error) = venue.check_health() {
            break error;
        }
        assert!(Instant::now() < deadline, "the venue kept running");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(error.to_string().contains("did not place"), "{error}");
    // The worker no longer knows what rests, so it cancels everything on the
    // way out, though it never placed an order.
    wait_for(&server, "the fatal cancel-all", |state| {
        state.orders.is_empty()
    });
    assert_eq!(
        server.lock().received.last().unwrap().phoenix_ops(),
        vec![CANCEL_ALL]
    );
}

/// Wait until `done` holds for the fake's state, or fail.
fn wait_for(server: &FakePhoenix, what: &str, done: impl Fn(&Exchange) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done(&server.lock()) {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn fills(events: &[OrderEvent], id: &str) -> Vec<(f64, bool)> {
    events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                internal_order_id,
                quantity,
                left_book,
                ..
            } if internal_order_id.as_str() == id => Some((*quantity, *left_book)),
            _ => None,
        })
        .collect()
}

fn expired(events: &[OrderEvent], id: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(e, OrderEvent::Expired { .. }) && is_for(e, id))
}

/// A new subscription numbers its messages from 0, so the session must not
/// read its deltas against the old connection's sequence.
#[test]
fn a_reconnect_starts_the_stream_sequence_over() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("bid", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "the ack", |e| accepted(e, "bid"));
    server.lock().maker_fill(1, 100);
    wait_until(&mut venue, "the first fill", |e| {
        !fills(e, "bid").is_empty()
    });

    // Sequence 2 on the old connection; the new one starts at 0, then 1.
    server.lock().disconnect();
    wait_for(&server, "the resubscribe", |state| state.subscriptions == 2);
    server.lock().maker_fill(1, 200);
    let events = wait_until(&mut venue, "the fill after the reconnect", |e| {
        !fills(e, "bid").is_empty()
    });
    assert_eq!(fills(&events, "bid"), vec![(0.2, false)]);
    assert!(venue.check_health().is_ok());
}

/// A skipped sequence resubscribes, and the fresh snapshot, sequence 0,
/// settles what the skipped delta held.
#[test]
fn a_skipped_sequence_resubscribes_and_the_snapshot_settles_the_fill() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("ask", Side::Sell, 151.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "the ack", |e| accepted(e, "ask"));
    {
        let mut state = server.lock();
        state.gap_next = true;
        state.maker_fill(1, 400);
    }
    let events = wait_until(&mut venue, "the fill from the snapshot", |e| {
        !fills(e, "ask").is_empty()
    });
    assert_eq!(fills(&events, "ask"), vec![(0.4, false)]);
    assert_eq!(server.lock().subscriptions, 2);
    // The new connection's deltas apply too.
    server.lock().maker_fill(1, 600);
    let events = wait_until(&mut venue, "the last fill", |e| !fills(e, "ask").is_empty());
    assert_eq!(fills(&events, "ask"), vec![(0.6, true)]);
}

/// A bid and an ask filled in one delta leave the position where it was:
/// only the maker rows say both filled.
#[test]
fn opposing_maker_fills_in_one_delta_fill_both_orders() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("bid", Side::Buy, 149.0, 1.0, true))
        .unwrap();
    venue
        .submit(submit("ask", Side::Sell, 151.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "both acks", |e| {
        accepted(e, "bid") && accepted(e, "ask")
    });
    server
        .lock()
        .maker_fills_in_one_delta(&[(1, 1_000), (2, 1_000)], false);
    let events = wait_until(&mut venue, "both fills", |e| {
        !fills(e, "bid").is_empty() && !fills(e, "ask").is_empty()
    });
    assert_eq!(fills(&events, "bid"), vec![(1.0, true)]);
    assert_eq!(fills(&events, "ask"), vec![(1.0, true)]);
    assert!(!expired(&events, "bid") && !expired(&events, "ask"));
    let fill = events
        .iter()
        .find(|e| matches!(e, OrderEvent::Filled { .. }) && is_for(e, "bid"))
        .unwrap();
    let OrderEvent::Filled {
        fill_id, fee_quote, ..
    } = fill
    else {
        unreachable!()
    };
    assert_eq!(fill_id, "maker-1-fill-0", "the row's fillId");
    assert!((fee_quote - 149.0 * 1.0 * MAKER_FEE_BPS / 10_000.0).abs() < 1e-12);
}

/// An order partly filled and then cancelled in one delta: its closed row
/// repeats the size before the fill, so only the maker row shows it.
#[test]
fn a_partial_fill_and_a_close_in_one_delta_fill_then_end_the_order() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("bid", Side::Buy, 149.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "the ack", |e| accepted(e, "bid"));
    server.lock().maker_fills_in_one_delta(&[(1, 400)], true);
    let events = wait_until(&mut venue, "the close", |e| expired(e, "bid"));
    assert_eq!(fills(&events, "bid"), vec![(0.4, false)]);
    // The fills add up to the position, so the venue keeps running.
    std::thread::sleep(Duration::from_millis(200));
    assert!(venue.check_health().is_ok());
}

/// Two cancel-alls under one cached blockhash would otherwise sign to one
/// signature, and the second would be the first, already landed.
#[test]
fn startup_and_shutdown_cancel_alls_are_distinct_transactions() {
    let server = FakePhoenix::start(Exchange {
        orders: vec![Resting {
            seq: 41,
            bid: true,
            price_ticks: 14_000,
            remaining: 100,
            initial: 100,
        }],
        ..Exchange::default()
    });
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("bid", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    wait_until(&mut venue, "the ack", |e| accepted(e, "bid"));
    drop(venue);
    let state = server.lock();
    let sweeps: Vec<&DecodedTx> = state
        .received
        .iter()
        .filter(|tx| tx.phoenix_ops() == vec![CANCEL_ALL])
        .collect();
    assert_eq!(sweeps.len(), 2, "a startup and a shutdown cancel-all");
    assert_ne!(sweeps[0].signature, sweeps[1].signature);
    assert!(state.orders.is_empty(), "the shutdown sweep landed");
}

/// A `processed` error may be a minority fork's: only a confirmed status
/// decides, and one that never confirms expires as not sent.
#[test]
fn a_processed_error_does_not_fail_the_order() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    server.lock().processed_error_next = Some(json!({"InstructionError": [1, {"Custom": 24577}]}));
    venue
        .submit(submit("forked", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    std::thread::sleep(Duration::from_millis(900));
    assert!(venue.poll().is_empty(), "a processed error decides nothing");
    server.lock().block_height += BLOCKHASH_LIFETIME + 1;
    wait_for(&server, "processed history", |s| s.history_reads >= 2);
    assert!(venue.poll().is_empty());
    server.lock().statuses.clear();
    let events = wait_until(&mut venue, "the expiry", |e| {
        e.iter().any(|e| matches!(e, OrderEvent::Rejected { .. }))
    });
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected { reason: RejectReason::NotSent(_), .. } if is_for(&events[0], "forked")
    ));
}

fn tracker() -> Tracker {
    let rules = MarketRules {
        symbol: SYMBOL.to_string(),
        instrument: InstrumentId::from(INSTRUMENT),
        price_tick: DecimalStep::parse("0.01", "Phoenix", "tick").unwrap(),
        quantity_step: DecimalStep::parse("0.001", "Phoenix", "lot").unwrap(),
        maker_fee_bps: MAKER_FEE_BPS,
        taker_fee_bps: TAKER_FEE_BPS,
        maker_fee_configured: false,
        taker_fee_configured: false,
    };
    Tracker::new(rules, 0, 0)
}

fn message(json: Value) -> TraderStateMessage {
    let ServerFrame::TraderState(message) = parse_frame(&json.to_string()).unwrap() else {
        panic!("not a traderState message");
    };
    message
}

fn snapshot(slot: u64, orders: Vec<Value>) -> TraderStateMessage {
    message(json!({
        "channel": "traderState", "authority": "A", "traderPdaIndex": 0, "slot": slot,
        "messageType": "snapshot",
        "subaccounts": [{"subaccountIndex": 0, "sequence": 0, "collateral": "0",
            "orders": [{"symbol": SYMBOL, "orders": orders}]}],
    }))
}

fn order_row(seq: u64, remaining: u64, initial: u64) -> Value {
    json!({"orderSequenceNumber": seq.to_string(), "side": "bid", "priceTicks": "15000",
        "sizeRemainingLots": remaining.to_string(), "initialSizeLots": initial.to_string()})
}

#[test]
fn startup_requires_a_post_sweep_snapshot_without_orders() {
    let start = |slot: u64, cancelled_at: Option<u64>, rows| {
        let message = snapshot(slot, rows);
        let super::wire::Payload::Snapshot(snapshot) = &message.payload else {
            unreachable!()
        };
        tracker().start(snapshot.subaccount(0).unwrap(), (slot, 0), cancelled_at)
    };
    assert!(start(9, Some(10), vec![]).is_err());
    assert!(start(10, Some(10), vec![]).is_ok());
    for (slot, cancel) in [(10, Some(10)), (11, Some(10)), (10, None)] {
        let error = start(slot, cancel, vec![order_row(7, 100, 100)]).unwrap_err();
        assert!(error.contains("did not cancel"), "{error}");
    }
}

fn started_tracker() -> Tracker {
    let mut tracker = tracker();
    let start = snapshot(5, vec![]);
    let super::wire::Payload::Snapshot(start) = &start.payload else {
        unreachable!()
    };
    tracker
        .start(start.subaccount(0).unwrap(), (5, 0), None)
        .unwrap();
    tracker
}

fn delta(slot: u64, sequence: u64, rows: Vec<Value>, trades: Vec<Value>) -> TraderStateMessage {
    message(json!({
        "channel": "traderState", "authority": "A", "traderPdaIndex": 0, "slot": slot,
        "messageType": "delta",
        "deltas": [{"subaccountIndex": 0, "sequence": sequence,
            "orders": [{"symbol": SYMBOL, "orders": rows}], "tradeHistory": trades}],
    }))
}

/// Two alike orders whose transactions land out of order: the row matches
/// the older one, "a", acknowledging it, before the node says "b"'s landed;
/// then "a"'s expires. Refusing "a" after its ack is a transition no order
/// manager takes, so "a" keeps the row and "b" is the order refused, and
/// "b" does not expire in the meantime as if the row were not its.
#[test]
fn an_acked_order_whose_transaction_expires_keeps_its_twins_row() {
    use monte_actors::OrderIntent;
    use monte_execution::{OrderManager, OrderRequest};
    let mut manager = OrderManager::new("s");
    let mut tracker = started_tracker();
    let (now, at) = (1, Instant::now());
    let mut ids = Vec::new();
    for (actor, signature) in [("Quoter:a", "tx-a"), ("Quoter:b", "tx-b")] {
        let intent = OrderIntent::SubmitLimit {
            actor_id: ActorId::from(actor),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
            price: 150.0,
            quantity: 0.1,
            post_only: true,
        };
        let OrderRequest::Submit(request) = manager.apply_intents([intent], now).unwrap().remove(0)
        else {
            panic!("not a submit");
        };
        let op = tracker.admit_submit(&request, now).unwrap();
        tracker.sent(SentTx::new(
            signature.to_string(),
            [0; 32],
            0,
            vec![op],
            1,
            false,
        ));
        ids.push(request.internal_order_id);
    }
    let (a, b) = (ids[0].clone(), ids[1].clone());
    let mut seen = Vec::new();
    let mut apply = |events: Vec<OrderEvent>, seen: &mut Vec<OrderEvent>| {
        for event in events {
            manager.apply_order_event(event.clone()).unwrap();
            seen.push(event);
        }
    };
    let venue = |events: Vec<crate::worker::VenueEvent>| -> Vec<OrderEvent> {
        events.into_iter().map(|e| e.event).collect()
    };
    let row = |remaining: u64| order_row(9, remaining, 100);
    let events = tracker.on_message(&delta(6, 1, vec![row(100)], vec![]), now, at);
    apply(venue(events.unwrap()), &mut seen);
    assert!(accepted(&seen, a.as_str()), "{seen:?}");
    tracker.landed("tx-b", 6, at);
    for after in [0, 2] {
        let events = tracker
            .on_tick(now, at + Duration::from_secs(after))
            .unwrap();
        apply(venue(events), &mut seen);
    }
    assert!(!expired(&seen, b.as_str()), "{seen:?}");
    let refused = tracker.not_landed("tx-a", RejectReason::NotSent("expired".to_string()), now);
    assert!(
        matches!(&refused[..], [OrderEvent::Rejected { internal_order_id, .. }] if *internal_order_id == b),
        "{refused:?}"
    );
    apply(refused, &mut seen);
    let events = tracker.on_tick(now, at + Duration::from_secs(4)).unwrap();
    apply(venue(events), &mut seen);
    // A partial fill of the row is "a"'s, under "b"'s transaction.
    let events = tracker.on_message(&delta(7, 2, vec![row(60)], vec![]), now, at);
    let events = venue(events.unwrap());
    assert!(
        matches!(
            &events[..],
            [OrderEvent::Filled { internal_order_id, transaction_hash: Some(hash), .. }]
                if *internal_order_id == a && hash == "tx-b"
        ),
        "{events:?}"
    );
    apply(events, &mut seen);
}

/// An acknowledged order whose transaction then fails, with no twin the
/// row could be, has lost track of the book: the tracker fails rather than
/// refuse an order it acknowledged.
#[test]
fn an_acked_order_without_a_twin_whose_transaction_fails_is_fatal() {
    let mut tracker = started_tracker();
    let (now, at) = (1, Instant::now());
    let op = tracker
        .admit_submit(&submit("a", Side::Buy, 150.0, 0.1, true), now)
        .unwrap();
    tracker.sent(SentTx::new(
        "tx-a".to_string(),
        [0; 32],
        0,
        vec![op],
        1,
        false,
    ));
    let row = order_row(9, 100, 100);
    tracker
        .on_message(&delta(6, 1, vec![row], vec![]), now, at)
        .unwrap();
    let refused = tracker.not_landed("tx-a", RejectReason::NotSent("expired".to_string()), now);
    assert!(refused.is_empty(), "{refused:?}");
    let error = tracker.on_tick(now, at).unwrap_err();
    assert!(error.contains("acknowledged"), "{error}");
}

/// A reconnect's snapshot carries no fills. A resting bid and ask of the
/// same size both gone leave the position where it was, whether both
/// filled or both were cancelled, so the tracker fails rather than guess.
#[test]
fn a_snapshot_with_two_orders_gone_is_fatal() {
    let mut tracker = started_tracker();
    let (now, at) = (1, Instant::now());
    for (id, side, signature) in [("bid", Side::Buy, "tx-bid"), ("ask", Side::Sell, "tx-ask")] {
        let op = tracker
            .admit_submit(&submit(id, side, 150.0, 0.1, true), now)
            .unwrap();
        tracker.sent(SentTx::new(
            signature.to_string(),
            [0; 32],
            0,
            vec![op],
            1,
            false,
        ));
    }
    let ask = json!({"orderSequenceNumber": "10", "side": "ask", "priceTicks": "15000",
        "sizeRemainingLots": "100", "initialSizeLots": "100"});
    let rows = vec![order_row(9, 100, 100), ask];
    let events = tracker
        .on_message(&delta(6, 1, rows, vec![]), now, at)
        .unwrap();
    assert_eq!(events.len(), 2, "{events:?}");
    tracker.sequence = None;
    match tracker.on_message(&snapshot(7, vec![]), now, at) {
        Err(super::adapter::Fault::Fatal(error)) => assert!(error.contains("gone"), "{error}"),
        other => panic!("not fatal: {other:?}"),
    }
}

/// A delta can show a resting order's size fall before the maker row of
/// the fill arrives, in a later delta: that row is the fill already read,
/// not one of another order at the price.
#[test]
fn a_maker_row_after_the_size_fell_is_not_a_second_fill() {
    let mut tracker = started_tracker();
    let (now, at) = (1, Instant::now());
    for (id, signature) in [("a", "tx-a"), ("b", "tx-b")] {
        let op = tracker
            .admit_submit(&submit(id, Side::Buy, 150.0, 0.1, true), now)
            .unwrap();
        tracker.sent(SentTx::new(
            signature.to_string(),
            [0; 32],
            0,
            vec![op],
            1,
            false,
        ));
    }
    let rows = vec![order_row(9, 100, 100), order_row(10, 100, 100)];
    tracker
        .on_message(&delta(6, 1, rows, vec![]), now, at)
        .unwrap();
    let events = tracker
        .on_message(&delta(7, 2, vec![order_row(9, 60, 100)], vec![]), now, at)
        .unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    let maker = json!({"signature": "m", "timestamp": 1, "instructionIndex": 0,
        "eventIndex": 0, "market": SYMBOL, "tradeType": "limit", "baseQtyBefore": "0",
        "baseQtyAfter": "0.04", "size": "0.04", "liquidity": "maker", "price": "150"});
    let events = tracker
        .on_message(&delta(8, 3, vec![], vec![maker]), now, at)
        .unwrap();
    assert!(events.is_empty(), "{events:?}");
}

#[test]
fn post_only_ladder_uses_place_multi_limit_order_and_coalesces_cancels() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    let bids = ["b1", "b2", "b3", "b4", "b5"];
    let asks = ["a1", "a2", "a3", "a4", "a5"];
    for (i, id) in bids.iter().enumerate() {
        venue
            .submit(submit(id, Side::Buy, 149.0 - i as f64 * 0.1, 0.05, true))
            .unwrap();
    }
    for (i, id) in asks.iter().enumerate() {
        venue
            .submit(submit(id, Side::Sell, 151.0 + i as f64 * 0.1, 0.05, true))
            .unwrap();
    }
    wait_until(&mut venue, "all 10 acks", |e| {
        bids.iter().chain(asks.iter()).all(|id| accepted(e, id))
    });
    assert!(
        server
            .lock()
            .received
            .iter()
            .any(|tx| tx.phoenix_ops() == vec![PLACE_MULTI_LIMIT_ORDER]),
        "post-only ladder should use PlaceMultiLimitOrder"
    );
    let sends_before_cancel = server.lock().received.len();
    for id in &bids {
        venue.cancel(cancel(id, Side::Buy)).unwrap();
    }
    for id in &asks {
        venue.cancel(cancel(id, Side::Sell)).unwrap();
    }
    wait_until(&mut venue, "all 10 cancel acks", |e| {
        bids.iter()
            .chain(asks.iter())
            .all(|id| cancel_accepted(e, id))
    });
    let state = server.lock();
    assert!(state.orders.is_empty());
    let cancel_txs: Vec<_> = state.received[sends_before_cancel..]
        .iter()
        .map(DecodedTx::phoenix_ops)
        .collect();
    assert!(
        cancel_txs
            .iter()
            .all(|ops| ops == &vec![CANCEL_ORDERS_BY_ID]),
        "cancels should coalesce into single CancelOrdersById instructions: {cancel_txs:?}"
    );
}

#[test]
fn skipped_multi_limit_post_only_order_settles_as_rejected() {
    let mut exchange = Exchange::default();
    // $150.00 -> 15_000 ticks; fake skips it inside PlaceMultiLimitOrder.
    exchange.skip_multi_limit_price = Some(15_000);
    let server = FakePhoenix::start(exchange);
    // Queue both commands before starting the worker. Two separate
    // submit calls on a running worker can become single-order packets,
    // which do not exercise the multi-limit skip path.
    let config = server.config();
    let (tx, commands) = tokio::sync::mpsc::channel(super::COMMAND_CAPACITY);
    for (id, price) in [("good-bid", 149.0), ("cross-bid", 150.0)] {
        tx.try_send(crate::worker::WorkerCommand::Submit(submit(
            id,
            Side::Buy,
            price,
            0.1,
            true,
        )))
        .unwrap();
    }
    let (mut venue, _) =
        super::connect_with_queue(config, RecoveryLimits::default(), (tx, commands)).unwrap();
    let events = wait_until(&mut venue, "ack + post-only reject", |e| {
        accepted(e, "good-bid")
            && e.iter().any(|ev| {
                matches!(
                    ev,
                    OrderEvent::Rejected {
                        reason: RejectReason::PostOnlyWouldCross(_),
                        ..
                    } if is_for(ev, "cross-bid")
                )
            })
    });
    assert!(
        !accepted(&events, "cross-bid"),
        "skipped post-only order must not emit Accepted: {events:?}"
    );
}

#[test]
fn polled_priority_fee_is_encoded_in_v1_header_and_clamped_to_ceiling() {
    let mut exchange = Exchange::default();
    // 500,000 micro-lamports/CU * 400,000 CU / 1e6 = 200,000 lamports, clamped to 50,000.
    exchange.recent_prioritization_fees = vec![0, 500_000, 500_000];
    let server = FakePhoenix::start(exchange);
    let mut cfg = server.config();
    cfg.max_priority_fee_lamports = 50_000;
    let (mut venue, _) = connect_with_limits(cfg, RecoveryLimits::default()).unwrap();
    venue
        .submit(submit("b-1", Side::Buy, 149.0, 0.1, true))
        .unwrap();
    wait_until(&mut venue, "ack", |e| accepted(e, "b-1"));
    let tx = server.lock().received.last().unwrap().clone();
    assert_eq!(tx.priority_fee_lamports, 50_000);
}

/// Two identical post-only orders in one `PlaceMultiLimitOrder` where one
/// rests and one is skipped must still settle (no `twin_holds_row` deadlock).
#[test]
fn identical_twin_skipped_in_multi_limit_order_settles_without_deadlock() {
    let mut tracker = started_tracker();
    let (now, at) = (1, Instant::now());
    let op_a = tracker
        .admit_submit(&submit("a", Side::Buy, 150.0, 0.1, true), now)
        .unwrap();
    let op_b = tracker
        .admit_submit(&submit("b", Side::Buy, 150.0, 0.1, true), now)
        .unwrap();
    tracker.sent(SentTx::new(
        "tx-multi".to_string(),
        [0; 32],
        0,
        vec![op_a, op_b],
        0,
        true,
    ));
    // Only one row rests on the book; the twin was silently skipped.
    tracker
        .on_message(&delta(6, 1, vec![order_row(9, 100, 100)], vec![]), now, at)
        .unwrap();
    tracker.landed("tx-multi", 6, at);
    let _ = tracker.on_tick(now, at).unwrap();
    let events = tracker
        .on_tick(now + 2_000_000_000, at + Duration::from_secs(2))
        .unwrap();
    assert!(
        events.iter().any(|ev| matches!(
            &ev.event,
            OrderEvent::Rejected {
                internal_order_id,
                reason: RejectReason::PostOnlyWouldCross(_),
                ..
            } if matches!(internal_order_id.as_str(), "a" | "b")
        )),
        "skipped twin should settle as PostOnlyWouldCross: {events:?}"
    );
}

fn sent_order(tracker: &mut Tracker, request: SubmitOrderRequest) {
    let op = tracker.admit_submit(&request, 1).unwrap();
    tracker.sent(SentTx::new(
        format!("tx-{}", request.internal_order_id),
        [0; 32],
        0,
        vec![op],
        0,
        false,
    ));
}

fn resting_bid() -> Tracker {
    let mut tracker = started_tracker();
    sent_order(&mut tracker, submit("a", Side::Buy, 150.0, 0.1, true));
    tracker
        .on_message(
            &delta(6, 1, vec![order_row(9, 100, 100)], vec![]),
            1,
            Instant::now(),
        )
        .unwrap();
    tracker
}

fn send_cancel(tracker: &mut Tracker, all: bool) {
    let request = cancel("a", Side::Buy);
    let op = if all {
        tracker.admit_cancel_all(&[request], 1).0.unwrap()
    } else {
        let super::adapter::CancelAdmit::Send(op) = tracker.admit_cancel(&request, 1) else {
            panic!("expected a cancel");
        };
        op
    };
    tracker.sent(SentTx::new("cancel".into(), [0; 32], 0, vec![op], 0, false));
}

fn closed_bid(seq: u64) -> Value {
    let mut row = order_row(seq, 100, 100);
    row["change"] = json!("closed");
    row
}

#[test]
fn a_close_cannot_take_an_unrowed_orders_maker_fill() {
    for resting in [true, false] {
        let mut tracker = resting_bid();
        let at = Instant::now();
        send_cancel(&mut tracker, false);
        sent_order(&mut tracker, submit("b", Side::Buy, 150.0, 0.1, true));
        if resting {
            tracker
                .on_message(&delta(7, 2, vec![order_row(10, 100, 100)], vec![]), 1, at)
                .unwrap();
        }
        let maker = Exchange::default().trade("maker", 0, true, 15000, 40, "maker");
        let frame = delta(
            8,
            if resting { 3 } else { 2 },
            vec![closed_bid(9)],
            vec![maker],
        );
        assert!(matches!(
            tracker.on_message(&frame, 1, at),
            Err(super::adapter::Fault::Fatal(error)) if error.contains("ambiguous")
        ));
        assert_eq!(
            tracker.orders[&InternalOrderId::from("a")]
                .ledger
                .fills
                .executed(),
            0
        );
    }
}

#[test]
fn a_delayed_close_preserves_the_twins_deferred_cancel() {
    let mut tracker = resting_bid();
    let at = Instant::now();
    // Fill the known resting order without its close, then prune it.
    let maker = Exchange::default().trade("maker", 0, true, 15000, 100, "maker");
    tracker
        .on_message(&delta(7, 2, vec![], vec![maker]), 1, at)
        .unwrap();
    tracker.landed("tx-a", 6, at);
    tracker.on_tick(1, at).unwrap();
    tracker.on_tick(2, at + Duration::from_secs(2)).unwrap();
    assert!(tracker.orders.is_empty());
    tracker.sequence = None;
    tracker
        .on_message(&snapshot_with_position(8, 100), 3, at)
        .unwrap();
    sent_order(&mut tracker, submit("b", Side::Buy, 150.0, 0.1, true));
    let request = cancel("b", Side::Buy);
    assert!(matches!(
        tracker.admit_cancel(&request, 4),
        super::adapter::CancelAdmit::Deferred
    ));
    let events = tracker
        .on_message(&delta(9, 1, vec![closed_bid(9)], vec![]), 5, at)
        .unwrap();
    assert!(events.is_empty());
    assert!(tracker.awaits_send(&request.internal_order_id));
    assert!(tracker.take_ready_cancels().is_empty());
    let events = tracker
        .on_message(&delta(10, 2, vec![order_row(11, 100, 100)], vec![]), 6, at)
        .unwrap();
    assert!(
        matches!(&events[0].event, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "b")
    );
    assert!(
        matches!(tracker.take_ready_cancels().as_slice(), [super::adapter::Op::Cancel { id, .. }] if id.order_sequence_number == 11)
    );
}

#[test]
fn a_flat_reconnect_cannot_expire_two_opposing_iocs() {
    let mut tracker = started_tracker();
    let at = Instant::now();
    for (id, side) in [("buy", Side::Buy), ("sell", Side::Sell)] {
        sent_order(&mut tracker, ioc(id, side, 150.0, 0.1));
        tracker.landed(&format!("tx-{id}"), 6, at);
    }
    tracker.sequence = None;
    assert!(matches!(
        tracker.on_message(&snapshot(7, vec![]), 1, at),
        Err(super::adapter::Fault::Fatal(error)) if error.contains("unresolved placements")
    ));
}

fn snapshot_with_position(slot: u64, lots: i64) -> TraderStateMessage {
    message(json!({
        "channel": "traderState", "authority": "A", "traderPdaIndex": 0, "slot": slot,
        "messageType": "snapshot", "subaccounts": [{
            "subaccountIndex": 0, "sequence": 0, "collateral": "0",
            "positions": [{"symbol": SYMBOL, "basePositionLots": lots.to_string()}],
        }],
    }))
}

#[test]
fn a_reconnect_books_a_partial_fill_before_the_cancel() {
    let mut tracker = resting_bid();
    send_cancel(&mut tracker, false);
    tracker.sequence = None;
    let events: Vec<_> = tracker
        .on_message(&snapshot_with_position(7, 40), 1, Instant::now())
        .unwrap()
        .into_iter()
        .map(|e| e.event)
        .collect();
    assert!(matches!(
        events.as_slice(),
        [
            OrderEvent::Filled {
                liquidity: FillLiquidity::Passive,
                ..
            },
            OrderEvent::CancelAccepted { .. }
        ]
    ));
    assert_eq!(fills(&events, "a"), vec![(0.04, false)]);
    assert!(cancel_accepted(&events, "a"));
    assert_eq!(tracker.expected_position, 40);
    assert!(tracker.drift_since.is_none());
}

#[test]
fn a_fill_and_a_failed_cancel_answer_once_in_either_order() {
    for all in [false, true] {
        for fill_first in [false, true] {
            for expired in [false, true] {
                let mut tracker = resting_bid();
                send_cancel(&mut tracker, all);
                let mut events = Vec::new();
                for fill in [fill_first, !fill_first] {
                    if fill {
                        let maker =
                            Exchange::default().trade("maker", 0, true, 15000, 100, "maker");
                        events.extend(
                            tracker
                                .on_message(
                                    &delta(7, 2, vec![closed_bid(9)], vec![maker]),
                                    1,
                                    Instant::now(),
                                )
                                .unwrap()
                                .into_iter()
                                .map(|e| e.event),
                        );
                    } else if expired {
                        events.extend(tracker.not_landed(
                            "cancel",
                            RejectReason::NotSent("expired".into()),
                            1,
                        ));
                    } else {
                        events.extend(tracker.failed("cancel", &json!("AccountInUse"), 1));
                    }
                }
                assert_eq!(fills(&events, "a"), vec![(0.1, true)]);
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| matches!(event, OrderEvent::CancelRejected { .. }))
                        .count(),
                    1,
                    "{events:?}"
                );
            }
        }
    }
}

#[test]
fn fee_overrides_apply_only_to_the_configured_liquidity() {
    let mut rules = tracker().rules;
    for maker in [true, false] {
        rules.maker_fee_configured = maker;
        rules.taker_fee_configured = !maker;
        let fee = |liquidity| rules.fee(100.0, 100.0, liquidity, Some(-0.25));
        assert_eq!(
            fee(FillLiquidity::Passive),
            if maker { MAKER_FEE_BPS } else { -0.25 }
        );
        assert_eq!(
            fee(FillLiquidity::Aggressive),
            if maker { -0.25 } else { TAKER_FEE_BPS }
        );
    }
}

/// `sendTransaction` returns only with the node's reply, so `send_done_ts`
/// stays empty; the stream's row still times the answer.
#[test]
fn an_rpc_send_leaves_send_done_ts_empty() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("timed", Side::Buy, 150.0, 1.0, true))
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Unmeasured,
    );
}

#[test]
fn action_timing_records_only_the_first_signature_poll() {
    let server = FakePhoenix::start(Exchange {
        drop_next: true,
        ..Exchange::default()
    });
    let (mut venue, _) = server.connect();
    venue.submit(ioc("timed", Side::Buy, 150.0, 0.1)).unwrap();
    wait_for(&server, "two status polls", |state| {
        state.status_polls.len() >= 2
    });
    let first = {
        let mut state = server.lock();
        state.block_height += BLOCKHASH_LIFETIME + 1;
        state.status_polls[0]
    };
    wait_until(&mut venue, "expiry", |events| {
        events
            .iter()
            .any(|e| matches!(e, OrderEvent::Rejected { .. }))
    });
    let timings = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), "timed");
    let timing = timings[0].timing;
    let poll = timing.receipt_poll_start_ts.unwrap();
    assert_eq!(timing.send_done_ts, None);
    assert!(timing.send_start_ts.unwrap() <= poll && poll <= first);
}

#[test]
fn shutdown_sweeps_again_after_a_late_placement_even_on_fatal_exit() {
    for fatal in [false, true] {
        let server = FakePhoenix::start(Exchange {
            drop_next: true,
            land_after_sweep: true,
            ..Exchange::default()
        });
        let config = PhoenixLiveConfig {
            shutdown_grace: Duration::from_millis(50),
            ..server.config()
        };
        let (mut venue, _) = connect_with_limits(config, RecoveryLimits::default()).unwrap();
        venue
            .submit(submit("late", Side::Buy, 150.0, 0.1, true))
            .unwrap();
        wait_for(&server, "placement", |state| !state.received.is_empty());
        if fatal {
            server
                .lock()
                .publish(vec![order_row(99, 100, 1000)], vec![], false);
            wait_for(&server, "fatal sweep", |state| state.received.len() >= 2);
        }
        assert_eq!(venue.verify_shutdown().is_err(), fatal);
        let state = server.lock();
        assert_eq!(state.received.len(), 3);
        assert_eq!(state.received[1].phoenix_ops(), vec![CANCEL_ALL]);
        assert_eq!(state.received[2].phoenix_ops(), vec![CANCEL_ALL]);
        assert!(state.orders.is_empty());
    }
}

#[test]
fn explicit_status_precedes_legacy_rooted_confirmations() {
    let confirmed = |value| super::worker::landed(&serde_json::from_value(value).unwrap());
    assert!(!confirmed(
        json!({"slot": 4, "err": null, "confirmationStatus": "processed"})
    ));
    assert!(!confirmed(
        json!({"slot": 4, "err": null, "confirmationStatus": "processed", "confirmations": null})
    ));
    assert!(!confirmed(json!({"slot": 4, "err": null})));
    assert!(confirmed(
        json!({"slot": 4, "err": null, "confirmations": null})
    ));
    assert!(confirmed(
        json!({"slot": 4, "err": null, "confirmationStatus": "confirmed"})
    ));
}

#[test]
fn reversed_placements_cannot_assign_a_maker_fill_by_send_order() {
    let mut tracker = started_tracker();
    let at = Instant::now();
    sent_order(&mut tracker, submit("a", Side::Buy, 150., 0.1, true));
    sent_order(&mut tracker, submit("b", Side::Buy, 150., 0.05, true));
    tracker.landed("tx-b", 6, at);
    let maker = Exchange::default().trade("maker", 0, true, 15000, 50, "maker");
    assert!(
        matches!(tracker.on_message(&delta(6, 1, vec![], vec![maker]), 1, at),
        Err(super::adapter::Fault::Fatal(error)) if error.contains("ambiguous"))
    );
    assert_eq!(
        tracker.orders[&InternalOrderId::from("a")]
            .ledger
            .fills
            .executed(),
        0
    );
}

#[test]
fn reconnect_cannot_price_an_aggressive_fill_from_the_resting_limit() {
    let mut tracker = started_tracker();
    sent_order(&mut tracker, submit("a", Side::Buy, 150., 0.1, false));
    tracker.sequence = None;
    let msg = message(json!({
        "channel":"traderState", "authority":"A", "traderPdaIndex":0, "slot":7,
        "messageType":"snapshot", "subaccounts":[{"subaccountIndex":0,
            "sequence":0, "collateral":"0", "positions":[{"symbol":SYMBOL,"basePositionLots":"40"}],
            "orders":[{"symbol":SYMBOL,"orders":[order_row(9,60,60)]}]}]
    }));
    assert!(matches!(tracker.on_message(&msg,1,Instant::now()),
        Err(super::adapter::Fault::Fatal(error)) if error.contains("partial limit")));
    assert_eq!(tracker.expected_position, 0);
}

#[test]
fn shutdown_sweeps_while_the_status_endpoint_is_unavailable() {
    let server = FakePhoenix::start(Exchange {
        drop_next: true,
        land_after_sweep: true,
        fail_status_until_second_sweep: true,
        ..Exchange::default()
    });
    let mut config = server.config();
    config.shutdown_grace = Duration::from_millis(50);
    let (mut venue, _) = connect_with_limits(config, RecoveryLimits::default()).unwrap();
    venue
        .submit(submit("late", Side::Buy, 150., 0.1, true))
        .unwrap();
    wait_for(&server, "placement", |s| !s.received.is_empty());
    venue.verify_shutdown().unwrap();
    let state = server.lock();
    assert!(state.orders.is_empty());
    assert!(state.received.len() >= 3);
}

#[test]
fn recovery_refuses_new_orders_until_the_rest_position_matches() {
    let server = FakePhoenix::start(Exchange::default());
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("resting", Side::Buy, 150., 0.1, true))
        .unwrap();
    wait_until(&mut venue, "ack", |events| accepted(events, "resting"));
    let before = {
        let mut state = server.lock();
        state.rest_position = Some(99);
        state.disconnect();
        state.account_reads
    };
    wait_for(&server, "recovery account check", |state| {
        state.account_reads > before
    });
    venue
        .submit(submit("during", Side::Buy, 149., 0.1, true))
        .unwrap();
    wait_until(&mut venue, "recovery refusal", |events| {
        events.iter().any(|e| {
            matches!(
                e,
                OrderEvent::Rejected {
                    reason: RejectReason::Reconnecting(_),
                    ..
                }
            ) && is_for(e, "during")
        })
    });
    assert_eq!(server.lock().received.len(), 1);
    server.lock().rest_position = None;
    wait_for(&server, "fresh position", |state| {
        state.account_reads > before + 1
    });
    // Seeing the HTTP request does not imply its response has reached
    // the worker. Retry only a command explicitly refused as reconnecting.
    for attempt in 0..20 {
        let id = format!("after-{attempt}");
        venue
            .submit(submit(&id, Side::Buy, 148., 0.1, true))
            .unwrap();
        let events = wait_until(&mut venue, "post-recovery response", |events| {
            events.iter().any(|event| is_for(event, &id))
        });
        if accepted(&events, &id) {
            return;
        }
        assert!(events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected {
                reason: RejectReason::Reconnecting(_),
                ..
            }
        )));
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("Phoenix did not resume after the REST account caught up");
}

#[test]
fn a_resting_row_cannot_take_another_placements_fill_in_the_same_delta() {
    let mut tracker = started_tracker();
    let at = Instant::now();
    sent_order(&mut tracker, submit("a", Side::Buy, 150.0, 0.1, true));
    sent_order(&mut tracker, submit("b", Side::Buy, 150.0, 0.05, true));
    tracker.landed("tx-b", 6, at);
    tracker.landed("tx-a", 7, at);
    // B filled completely before A rested. Only A has a row in this delta.
    let maker = Exchange::default().trade("maker", 0, true, 15000, 50, "maker");
    let frame = delta(7, 1, vec![order_row(9, 100, 100)], vec![maker]);
    let events: Vec<_> = tracker
        .on_message(&frame, 1, at)
        .unwrap()
        .into_iter()
        .map(|event| event.event)
        .collect();
    assert_eq!(fills(&events, "b"), vec![(0.05, true)]);
    assert!(fills(&events, "a").is_empty());
    assert_eq!(tracker.by_seq[&9], InternalOrderId::from("a"));
    assert_eq!(tracker.orders[&tracker.by_seq[&9]].unfilled(), 100);
    assert_eq!(tracker.expected_position, 50);
}

#[test]
fn shutdown_refuses_buffered_and_admitted_placements_before_broadcast() {
    use crate::worker::WorkerCommand;
    for method in ["getLatestBlockhash", "sendTransaction"] {
        let (release, pause) = tokio::sync::oneshot::channel();
        let server = FakePhoenix::start(Exchange {
            pause_rpc: Some((method, pause)),
            ..Exchange::default()
        });
        let (tx, commands) = tokio::sync::mpsc::channel(super::COMMAND_CAPACITY);
        let weak = tx.downgrade();
        // The worker admits both before starting the first transaction.
        tx.try_send(WorkerCommand::Submit(submit(
            "bid",
            Side::Buy,
            149.0,
            0.1,
            true,
        )))
        .unwrap();
        tx.try_send(WorkerCommand::Submit(ioc(
            "admitted",
            Side::Sell,
            149.0,
            0.1,
        )))
        .unwrap();
        let (mut venue, _) =
            super::connect_with_queue(server.config(), RecoveryLimits::default(), (tx, commands))
                .unwrap();
        wait_for(&server, "paused RPC", |state| state.pause_rpc.is_none());
        venue.submit(ioc("queued", Side::Sell, 149.0, 0.1)).unwrap();
        // Only let the worker continue once verify_shutdown has closed the queue.
        let unblock = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(3);
            while weak.strong_count() > 0 {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            release.send(()).unwrap();
        });
        venue.verify_shutdown().unwrap();
        unblock.join().unwrap();
        let state = server.lock();
        assert_eq!(state.position, 0, "{method}");
        assert!(state.orders.is_empty());
        let events = venue.poll();
        let timings = venue.poll_action_lifecycle_timestamps();
        let mut refused = vec!["admitted", "queued"];
        if method == "getLatestBlockhash" {
            assert!(state.received.is_empty());
            refused.push("bid");
        } else {
            assert_eq!(state.received[0].phoenix_ops(), vec![PLACE_LIMIT_ORDER]);
            assert_eq!(
                state.received.last().unwrap().phoenix_ops(),
                vec![CANCEL_ALL]
            );
        }
        for id in refused {
            assert_eq!(
                events
                    .iter()
                    .filter(|e| is_for(e, id)
                        && matches!(
                            e,
                            OrderEvent::Rejected {
                                reason: RejectReason::NotSent(_),
                                ..
                            }
                        ))
                    .count(),
                1,
                "{id}: {events:?}"
            );
            let times: Vec<_> = timings
                .iter()
                .filter(|t| t.internal_order_id.as_str() == id)
                .collect();
            assert_eq!(times.len(), 1);
            assert!(times[0].timing.send_start_ts.is_none());
        }
    }
}

#[test]
fn partial_taker_remainder_belongs_to_the_signature_that_filled() {
    for other_slot in [None, Some(7)] {
        let mut tracker = started_tracker();
        let at = Instant::now();
        sent_order(&mut tracker, submit("b", Side::Buy, 150., 0.06, true));
        sent_order(&mut tracker, submit("a", Side::Buy, 150., 0.1, false));
        if let Some(slot) = other_slot {
            tracker.landed("tx-b", slot, at);
        }
        let trade = Exchange::default().trade("tx-a", 0, true, 14900, 40, "taker");
        tracker
            .on_message(&delta(6, 1, vec![order_row(9, 60, 60)], vec![trade]), 1, at)
            .unwrap();
        assert_eq!(tracker.by_seq[&9], InternalOrderId::from("a"));
        assert_eq!(tracker.orders[&tracker.by_seq[&9]].unfilled(), 60);
        assert_eq!(tracker.expected_position, 40);
        tracker
            .on_message(&delta(7, 2, vec![order_row(10, 60, 60)], vec![]), 1, at)
            .unwrap();
        assert_eq!(tracker.by_seq[&10], InternalOrderId::from("b"));
    }
}

#[test]
fn snapshot_sequence_gap_cannot_price_a_new_limit_remainder() {
    let mut tracker = started_tracker();
    let at = Instant::now();
    tracker
        .on_message(&delta(6, 1, vec![], vec![]), 1, at)
        .unwrap();
    sent_order(&mut tracker, submit("a", Side::Buy, 150., 0.1, false));
    let msg = message(json!({
        "channel":"traderState", "authority":"A", "traderPdaIndex":0, "slot":7,
        "messageType":"snapshot", "subaccounts":[{"subaccountIndex":0,
            "sequence":3, "collateral":"0", "positions":[{"symbol":SYMBOL,"basePositionLots":"40"}],
            "orders":[{"symbol":SYMBOL,"orders":[order_row(9,60,60)]}]}]
    }));
    assert!(matches!(tracker.on_message(&msg,1,at),
        Err(super::adapter::Fault::Fatal(error)) if error.contains("partial limit")));
    assert_eq!(tracker.expected_position, 0);
    assert!(tracker.by_seq.is_empty());
}

#[test]
fn a_future_landing_cannot_own_an_earlier_row() {
    let mut tracker = started_tracker();
    let at = Instant::now();
    sent_order(&mut tracker, submit("future", Side::Buy, 150., 0.1, true));
    tracker.landed("tx-future", 7, at);
    let earlier = delta(6, 1, vec![order_row(9, 100, 100)], vec![]);
    assert!(matches!(
        tracker.on_message(&earlier, 1, at),
        Err(super::adapter::Fault::Fatal(_))
    ));
    assert!(tracker.by_seq.is_empty());
}

#[test]
fn shutdown_deadline_includes_a_stalled_sweep_broadcast() {
    let server = FakePhoenix::start(Exchange::default());
    let mut config = server.config();
    config.shutdown_grace = Duration::from_millis(150);
    let (mut venue, _) = connect_with_limits(config, RecoveryLimits::default()).unwrap();
    venue
        .submit(submit("a", Side::Buy, 150., 0.1, true))
        .unwrap();
    wait_until(&mut venue, "ack", |events| accepted(events, "a"));
    let (_release, pause) = tokio::sync::oneshot::channel();
    server.lock().pause_rpc = Some(("sendTransaction", pause));
    let start = Instant::now();
    let error = venue.verify_shutdown().unwrap_err();
    assert!(error.message().contains("timed out"), "{error}");
    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(server.lock().pause_rpc.is_none());
}

#[test]
fn shutdown_waits_for_an_interim_sweep_even_after_final_confirmation() {
    let server = FakePhoenix::start(Exchange {
        drop_next: true,
        ..Exchange::default()
    });
    let (mut venue, _) = server.connect();
    venue
        .submit(submit("late", Side::Buy, 150., 0.1, true))
        .unwrap();
    wait_for(&server, "placement", |s| !s.received.is_empty());
    server.lock().drop_next = true;
    let shutdown = std::thread::spawn(move || venue.verify_shutdown());
    wait_for(&server, "interim sweep", |s| s.received.len() >= 2);
    {
        let mut state = server.lock();
        let late = state.received[0].clone();
        state.apply(&late);
    }
    wait_for(&server, "final sweep", |s| s.received.len() >= 3);
    let polls = server.lock().status_polls.len();
    wait_for(&server, "outstanding sweep checks", |s| {
        s.status_polls.len() >= polls + 2
    });
    assert!(!shutdown.is_finished());
    server.lock().block_height += BLOCKHASH_LIFETIME + 1;
    shutdown.join().unwrap().unwrap();
    assert!(server.lock().history_reads > 0);
}
