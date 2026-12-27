//! REST order entry and reconciliation on a dedicated worker. A failed read or
//! ambiguous write stops trading and triggers a contract-scoped sweep.
use super::{
    Account, MarketDefinition, MarketId, definitions,
    rest::{Assets, Rest},
    signing::Signer,
};
use crate::{
    live_session::spawn_session_with,
    resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup},
    worker::{
        COMMAND_CAPACITY, UntimedRequests, VenueEvent, WorkerCommand, WorkerOutput, WorkerVenue,
        now_timestamp_ns,
    },
};
use monte_core::{InternalOrderId, Side, VenueOrderId};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::{
    runtime::Runtime,
    sync::mpsc,
    time::{MissedTickBehavior, interval},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page<T> {
    data_list: Vec<T>,
    next_page_offset_data: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Active {
    id: String,
    contract_id: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Created {
    order_id: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Status {
    id: String,
    contract_id: String,
    status: String,
    cancel_reason: Option<String>,
    cum_fill_size: String,
    updated_time: String,
    #[serde(default)]
    is_liquidate: bool,
    #[serde(default)]
    is_deleverage: bool,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fill {
    id: String,
    order_id: String,
    contract_id: String,
    order_side: String,
    fill_price: String,
    fill_size: String,
    fill_fee: String,
    direction: String,
    created_time: String,
    #[serde(default)]
    is_liquidate: bool,
    #[serde(default)]
    is_deleverage: bool,
}

struct Snapshot {
    statuses: Vec<(Status, u64)>,
    fills: Vec<Fill>,
    fill_observed: u64,
    position: f64,
}

impl Rest {
    // Read terminal statuses before history so all their fills should be visible.
    // Keep a single snapshot in flight, independent of outbound requests.
    async fn snapshot(&self, open: Vec<String>) -> Result<Snapshot, String> {
        let mut statuses = Vec::new();
        for ids in open.chunks(20) {
            let rows: Vec<Status> = self
                .get("order/getOrderById", &[("orderIdList", &ids.join(","))])
                .await?;
            let observed = now_timestamp_ns();
            if rows.len() != ids.len() || ids.iter().any(|id| !rows.iter().any(|row| row.id == *id))
            {
                return Err("incomplete EdgeX status response".into());
            }
            statuses.extend(rows.into_iter().map(|s| (s, observed)));
        }
        let fills = self.fills().await?;
        let fill_observed = now_timestamp_ns();
        let position = self.position().await?;
        Ok(Snapshot {
            statuses,
            fills,
            fill_observed,
            position,
        })
    }

    async fn active(&self) -> Result<RestingOrders<String>, String> {
        let mut own = Vec::new();
        let mut foreign = false;
        let mut cursors = HashSet::new();
        let mut cursor = None;
        loop {
            let mut params = vec![("size", "100")];
            if let Some(offset) = cursor.as_deref() {
                params.push(("offsetData", offset));
            }
            let page: Page<Active> = self.get("order/getActiveOrderPage", &params).await?;
            for order in page.data_list {
                if order.contract_id == self.contract {
                    own.push(order.id)
                } else {
                    foreign = true
                }
            }
            let Some(next) = page.next_page_offset_data.filter(|s| !s.is_empty()) else {
                break;
            };
            if !cursors.insert(next.clone()) || cursors.len() > 100 {
                return Err("EdgeX active orders pagination did not finish".into());
            }
            cursor = Some(next);
        }
        Ok(RestingOrders::with_other_market(
            own,
            foreign.then(|| ExecutionError::new("EdgeX foreign resting orders")),
        ))
    }
    async fn confirmed_terminal(&self, client: &str) -> Result<bool, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Outcome {
            client_order_id: String,
            contract_id: String,
            status: String,
        }
        let orders: Vec<Outcome> = self
            .get(
                "order/getOrderByClientOrderId",
                &[("clientOrderIdList", client)],
            )
            .await?;
        Ok(
            matches!(orders.as_slice(), [o] if o.client_order_id == client && o.contract_id == self.contract && matches!(o.status.as_str(),"CANCELED"|"CANCELLED"|"FILLED"|"EXPIRED"|"REJECTED")),
        )
    }
    // One budget across every page and attempt. Other venues may be
    // waiting for this worker to finish before they can sweep.
    pub(super) async fn verify_shutdown(
        &self,
        unresolved: Option<&str>,
        budget: Duration,
    ) -> Result<(), String> {
        tokio::time::timeout(budget, self.cleanup(unresolved))
            .await
            .map_err(|_| "EdgeX shutdown sweep timed out, cancellation unverified")?
    }

    async fn cleanup(&self, unresolved: Option<&str>) -> Result<(), String> {
        for _ in 0..3 {
            let result = self.sweep().await;
            tokio::time::sleep(Duration::from_millis(250)).await;
            if result.is_ok()
                && self
                    .active()
                    .await
                    .is_ok_and(|r| r.own.is_empty() && r.other_market.is_none())
            {
                // An empty active page can race a create still reaching the engine.
                if let Some(client) = unresolved {
                    if !self.confirmed_terminal(client).await.unwrap_or(false) {
                        continue;
                    }
                }
                return Ok(());
            }
        }
        if let Some(client) = unresolved {
            return Err(format!(
                "EdgeX could not verify shutdown after ambiguous submit {client}"
            ));
        }
        Err("EdgeX could not confirm shutdown cancel".into())
    }
    async fn sweep(&self) -> Result<(), String> {
        let reply = self.execute::<Box<RawValue>>(self.cancel(None)?).await?;
        if reply.code != "SUCCESS" {
            return Err(reply.code);
        }
        Ok(())
    }
    async fn position(&self) -> Result<f64, String> {
        self.get::<Assets>("account/getAccountAsset", &[])
            .await?
            .position(&self.contract)
    }
    async fn fills(&self) -> Result<Vec<Fill>, String> {
        let page: Page<Fill> = self
            .get(
                "order/getHistoryOrderFillTransactionPage",
                &[("size", "100")],
            )
            .await?;
        Ok(page.data_list)
    }
}
struct Startup<'a>(&'a Runtime, &'a Rest);
impl RestingAtStartup for Startup<'_> {
    type Order = String;
    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        self.0
            .block_on(self.1.active())
            .map_err(ExecutionError::new)
    }
    fn cancel(&mut self, _: &[String]) -> Result<(), ExecutionError> {
        self.0.block_on(self.1.sweep()).map_err(ExecutionError::new)
    }
}

pub fn connect(
    account: Account,
    key: String,
    tick: f64,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    start(Rest::new(account).map_err(ExecutionError::new)?, key, tick)
}
pub(super) fn start(
    rest: Rest,
    key: String,
    tick: f64,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (tx, rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        "EdgeX",
        "edgex-oe",
        tx,
        Duration::from_secs(60),
        move |rt, output| {
            let market = rt
                .block_on(definitions(
                    &rest.http,
                    &rest.base,
                    &[MarketId {
                        contract_id: rest.contract.clone(),
                    }],
                ))?
                .pop()
                .ok_or("missing contract")?;
            if !market.enable_trade
                || market.instrument != rest.account.instrument
                || market.tick_size.parse::<f64>() != Ok(tick)
            {
                return Err("EdgeX market disabled or instrument/tick mismatch".into());
            }
            let signer = Signer::new(&market, rest.account.account_id, &key)?;
            cancel_resting_at_startup(&mut Startup(rt, &rest), "EdgeX")
                .map_err(|e| e.to_string())?;
            let seen = rt
                .block_on(rest.fills())?
                .into_iter()
                .map(|f| f.id)
                .collect();
            let position = rt.block_on(rest.position())?;
            let state = Session {
                rest,
                signer,
                open: HashMap::new(),
                seen,
                position,
                step: market.size_step.parse().map_err(|_| "bad step")?,
                mismatches: 0,
                last_id: 0,
                unresolved: None,
            };
            Ok((market, state.run(rx, output)))
        },
    )
    .map(|(worker, info)| (worker.with_verified_shutdown(), info))
}

struct Order {
    internal: InternalOrderId,
    client: String,
    side: Side,
    filled: f64,
    size: f64,
    cancel_started: Option<tokio::time::Instant>,
}
struct Session {
    rest: Rest,
    signer: Signer,
    open: HashMap<String, Order>,
    seen: Vec<String>,
    position: f64,
    step: f64,
    mismatches: u8,
    last_id: u64,
    unresolved: Option<String>,
}

/// Classify by `code` alone. `msg` is free-form text that can name a size, a
/// price or a rate limit in any refusal, so it is only carried for logs.
fn reject(code: &str, msg: &str) -> RejectReason {
    use RejectReason::*;
    let text = format!("{code} {msg}");
    let upper = code.to_ascii_uppercase();
    if upper.contains("POST_ONLY") || upper.contains("POSTONLY") {
        PostOnlyWouldCross(text)
    } else if upper.contains("RATE_LIMIT") || upper.contains("TOO_MANY") {
        RateLimited(text)
    } else if upper.contains("NOTIONAL") || upper.contains("MIN_ORDER_VALUE") {
        BelowMinimumValue(text)
    } else if upper.contains("LEAD_TO")
        || upper.contains("OPEN_INTEREST")
        // A price band moves with the market, so the same price can pass later.
        || upper.starts_with("ORDER_LIMIT_PRICE_")
        || upper.starts_with("MARKET_CLOSED")
    {
        VenueError(text)
    } else if upper.contains("PRICE") || upper.contains("TICK") {
        InvalidPrice(text)
    } else if upper.contains("SIZE") || upper.contains("QUANTITY") {
        InvalidSize(text)
    } else if upper.contains("ALREADY_FILLED") {
        OrderAlreadyFilled
    } else if upper.contains("NOT_FOUND") || upper.contains("ALREADY_CANCEL") {
        OrderNotLive(text)
    } else if upper.contains("INVALID") || upper.contains("DUPLICATE") {
        InvalidOrder(text)
    } else {
        VenueError(text)
    }
}
fn time(raw: &str) -> Result<u64, String> {
    raw.parse::<u64>()
        .ok()
        .and_then(|v| v.checked_mul(1_000_000))
        .filter(|v| *v > 0)
        .ok_or("invalid EdgeX timestamp".into())
}
fn decimal(raw: &str) -> Result<f64, String> {
    raw.parse::<f64>()
        .ok()
        .filter(|x| x.is_finite())
        .ok_or("invalid EdgeX amount".into())
}

// Retain the in-flight read when a write starts or finishes. Capture the
// open IDs at the poll tick, including orders accepted since the last read.
struct Poller<'a> {
    reader: &'a Rest,
    tick: tokio::time::Interval,
    read: Option<futures_util::future::BoxFuture<'a, Result<Snapshot, String>>>,
}
impl Poller<'_> {
    async fn next(&mut self, open: &HashMap<String, Order>) -> Result<Snapshot, String> {
        if self.read.is_none() {
            self.tick.tick().await;
            self.read = Some(Box::pin(
                self.reader.snapshot(open.keys().cloned().collect()),
            ));
        }
        let result = self.read.as_mut().unwrap().await;
        self.read = None;
        result
    }
}

// The history API returns the latest fills first. New rows can push old
// rows off a full page, but the overlapping rows must stay in order.
fn new_fill_count(previous: &[String], current: &[String]) -> Result<usize, String> {
    let ids: HashSet<_> = current.iter().collect();
    let added = current
        .iter()
        .position(|id| Some(id) == previous.first())
        .unwrap_or(current.len());
    let overlap = &current[added..];
    if ids.len() != current.len()
        || !previous.starts_with(overlap)
        || (current.len() < 100 && overlap.len() != previous.len())
        || (current.len() >= 100 && overlap.is_empty())
        || current[..added].iter().any(|id| previous.contains(id))
    {
        return Err("EdgeX fill history gap".into());
    }
    Ok(added)
}

#[cfg(test)]
#[test]
fn full_history_rejects_regression_before_applying_fills() {
    let page = |start: u32| {
        (start..start + 100)
            .rev()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
    };
    let (old, new) = (page(0), page(1));
    assert_eq!(new_fill_count(&old, &new), Ok(1));
    assert!(new_fill_count(&new, &old).is_err());
    assert_eq!(new_fill_count(&new, &new), Ok(0));
    assert!(new_fill_count(&old, &page(100)).is_err());
}

impl Session {
    async fn run(mut self, mut rx: mpsc::Receiver<WorkerCommand>, mut out: WorkerOutput) {
        let mut tick = interval(Duration::from_millis(500));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let reader = self.rest.clone();
        let mut poll = Poller {
            reader: &reader,
            tick,
            read: None,
        };
        loop {
            let result = tokio::select! {
                cmd = rx.recv() => match cmd {
                    None => break,
                    Some(cmd) if rx.is_closed() => {
                        out.answered_locally(&cmd);
                        break;
                    }
                    Some(cmd) => self.command(cmd, &out, &mut poll).await,
                },
                result = poll.next(&self.open) => result.and_then(|s|self.reconcile(s,&out)),
            };
            if let Err(err) = result {
                out.stop(ExecutionError::new(err));
                break;
            }
        }
        drop(poll);
        rx.close();
        while let Some(cmd) = rx.recv().await {
            out.answered_locally(&cmd)
        }
        if let Err(e) = self
            .rest
            .verify_shutdown(self.unresolved.as_deref(), Duration::from_secs(10))
            .await
        {
            out.cleanup_failed(ExecutionError::new(e))
        }
    }
    async fn command(
        &mut self,
        cmd: WorkerCommand,
        out: &WorkerOutput,
        poll: &mut Poller<'_>,
    ) -> Result<(), String> {
        let mut timing = UntimedRequests::default();
        timing.take(&cmd);
        let mut deferred = None;
        let result = self.send(&cmd, out, &mut timing, poll, &mut deferred).await;
        timing.drain(out);
        // Even a failed cancel may already have produced a terminal snapshot
        // containing fills. Apply it before propagating the transport error.
        let reconciled = deferred.map_or(Ok(()), |snapshot| self.reconcile(snapshot, out));
        result.and(reconciled)
    }
    async fn send(
        &mut self,
        cmd: &WorkerCommand,
        out: &WorkerOutput,
        timing: &mut UntimedRequests,
        poll: &mut Poller<'_>,
        deferred: &mut Option<Snapshot>,
    ) -> Result<(), String> {
        let refuse = |reason| {
            out.emit_all(cmd.rejected(now_timestamp_ns(), reason));
            Ok(())
        };
        let request = match cmd {
            WorkerCommand::Submit(r) => {
                if r.instrument.as_str() != self.rest.account.instrument {
                    return refuse(RejectReason::InvalidOrder("wrong EdgeX instrument".into()));
                }
                self.last_id = now_timestamp_ns().max(self.last_id + 1);
                let fields = match self.signer.order(
                    r,
                    self.last_id.to_string(),
                    now_timestamp_ns() / 1_000_000,
                ) {
                    Ok(f) => f,
                    Err(e) => return refuse(e),
                };
                let request = self.rest.create(&fields)?;
                self.unresolved = Some(self.last_id.to_string());
                request
            }
            WorkerCommand::Cancel(r) => {
                let Some(order) = self
                    .open
                    .values()
                    .find(|o| o.internal == r.internal_order_id)
                else {
                    return refuse(RejectReason::OrderNotLive("unknown EdgeX order".into()));
                };
                self.rest.cancel(Some(&order.client))?
            }
            WorkerCommand::CancelAll(_) => self.rest.cancel(None)?,
            WorkerCommand::Replace(_) => {
                return refuse(RejectReason::InvalidOrder("EdgeX has no modify".into()));
            }
        };
        let start = now_timestamp_ns();
        let write = poll.reader.execute::<Box<RawValue>>(request);
        tokio::pin!(write);
        let result = loop {
            tokio::select! {
                result = &mut write => break result,
                snapshot = poll.next(&self.open) => {
                    let snapshot = match snapshot {
                        Ok(s) => s,
                        Err(err) => break Err(err),
                    };
                    // A new fill can precede its create acknowledgment. Likewise
                    // a cancel must be acknowledged before classifying its status.
                    let wait = match cmd {
                        WorkerCommand::Submit(_) => snapshot.fills.iter().any(|f|
                            !self.seen.contains(&f.id) && !self.open.contains_key(&f.order_id)),
                        _ => snapshot.statuses.iter().any(|(s,_)|matches!(s.status.as_str(),"CANCELED"|"CANCELLED")),
                    };
                    if wait {
                        *deferred = Some(snapshot);
                        break write.await;
                    }
                    if let Err(err) = self.reconcile(snapshot, out) {
                        break Err(err);
                    }
                }
            }
        };
        let observed = now_timestamp_ns();
        timing.sent(
            out,
            cmd.internal_order_ids(),
            start,
            result.is_ok().then_some(observed),
        );
        let reply = result?;
        if reply.code != "SUCCESS" {
            // Never infer a definitive create refusal from free-form error text.
            if self.unresolved.is_some()
                && !matches!(
                    reply.code.as_str(),
                    "POST_ONLY_WOULD_CROSS"
                        | "INVALID_PRICE"
                        | "INVALID_SIZE"
                        | "INVALID_QUANTITY"
                        | "INSUFFICIENT_MARGIN"
                        | "RATE_LIMITED"
                        | "MIN_ORDER_VALUE"
                        | "INVALID_PARAMETER"
                        | "INSUFFICIENT_BALANCE"
                        | "RATE_LIMIT_EXCEEDED"
                        | "CREATE_ORDER_RATE_LIMIT_EXCEED"
                        | "ORDER_AVAILABLE_AMOUNT_NOT_ENOUGH"
                        | "ORDER_MARGIN_AVAILABLE_AMOUNT_NOT_ENOUGH"
                        | "ORDER_POSSIBLE_LEAD_TO_ACCOUNT_LIQUIDATED"
                        | "ORDER_LEAD_TO_POSITION_EXCEED_MAX_SIZE"
                        | "ORDER_LEAD_TO_POSITION_EXCEED_MAX_SIZE_FOR_LEVERAGE"
                        | "ORDER_OPEN_INTEREST_LIMIT_EXCEED"
                        | "ORDER_MAX_ACTIVE_ORDER_COUNT_LIMIT_EXCEED"
                        | "ORDER_LIMIT_PRICE_EXCEED_MAX_BUY_PRICE"
                        | "ORDER_LIMIT_PRICE_BELOW_MIN_BUY_PRICE"
                        | "ORDER_LIMIT_PRICE_EXCEED_MAX_SELL_PRICE"
                        | "ORDER_LIMIT_PRICE_BELOW_MIN_SELL_PRICE"
                        | "ORDER_CONTRACT_NOT_ENABLE_TRADE"
                        | "ORDER_CONTRACT_NOT_ENABLE_OPEN_POSITION"
                        | "MARKET_CLOSED_PRICE_OUT_OF_RANGE"
                )
            {
                return Err(format!("ambiguous EdgeX create response {}", reply.code));
            }
            self.unresolved = None;
            return refuse(reject(
                &reply.code,
                reply.msg.as_deref().unwrap_or_default(),
            ));
        }
        match cmd {
            WorkerCommand::Submit(r) => {
                let created: Created =
                    serde_json::from_str(reply.data.ok_or("missing create response")?.get())
                        .map_err(|e| e.to_string())?;
                let id = created.order_id;
                if id.parse::<u64>().is_err() || self.open.contains_key(&id) {
                    return Err("invalid EdgeX order id".into());
                }
                self.open.insert(
                    id.clone(),
                    Order {
                        internal: r.internal_order_id.clone(),
                        client: self.unresolved.take().expect("create in flight"),
                        side: r.side,
                        size: r.quantity,
                        filled: 0.,
                        cancel_started: None,
                    },
                );
                out.emit_observed([(
                    VenueEvent::local(OrderEvent::Accepted {
                        timestamp: observed,
                        internal_order_id: r.internal_order_id.clone(),
                        venue_order_id: VenueOrderId::from(id),
                        transaction_hash: None,
                    }),
                    observed,
                )]);
            }
            WorkerCommand::Cancel(r) => {
                for o in self
                    .open
                    .values_mut()
                    .filter(|o| o.internal == r.internal_order_id)
                {
                    o.cancel_started = Some(tokio::time::Instant::now())
                }
            }
            WorkerCommand::CancelAll(_) => {
                for o in self.open.values_mut() {
                    o.cancel_started = Some(tokio::time::Instant::now())
                }
            }
            _ => unreachable!(),
        }
        Ok(())
    }
    fn reconcile(&mut self, snapshot: Snapshot, out: &WorkerOutput) -> Result<(), String> {
        let Snapshot {
            statuses,
            fills,
            fill_observed,
            position,
        } = snapshot;
        let current: Vec<_> = fills.iter().map(|f| f.id.clone()).collect();
        let added = new_fill_count(&self.seen, &current)?;
        for f in fills.into_iter().take(added).rev() {
            let event = self.fill(f)?;
            out.emit_observed([(VenueEvent::venue(event), fill_observed)]);
        }
        self.seen = current;
        for (row, observed) in statuses {
            if let Some(event) = self.status(row)? {
                out.emit_observed([(VenueEvent::venue(event), observed)])
            }
        }
        if (position - self.position).abs() > self.step * 0.1 {
            self.mismatches += 1;
            if self.mismatches >= 3 {
                return Err("EdgeX position not explained by fills".into());
            }
        } else {
            self.mismatches = 0
        }
        Ok(())
    }
    fn fill(&mut self, f: Fill) -> Result<OrderEvent, String> {
        let order = self.open.get_mut(&f.order_id).ok_or("unknown EdgeX fill")?;
        if f.is_liquidate
            || f.is_deleverage
            || f.contract_id != self.rest.contract
            || f.order_side
                != if order.side == Side::Buy {
                    "BUY"
                } else {
                    "SELL"
                }
        {
            return Err("foreign or forced EdgeX fill".into());
        }
        let price = decimal(&f.fill_price)?;
        let quantity = decimal(&f.fill_size)?;
        if price <= 0. || quantity <= 0. || order.filled + quantity > order.size + self.step * 0.1 {
            return Err("invalid EdgeX fill".into());
        }
        order.filled += quantity;
        self.position += if order.side == Side::Buy {
            quantity
        } else {
            -quantity
        };
        Ok(OrderEvent::Filled {
            timestamp: time(&f.created_time)?,
            internal_order_id: order.internal.clone(),
            fill_id: f.id,
            liquidity: match f.direction.as_str() {
                "MAKER" => FillLiquidity::Passive,
                "TAKER" => FillLiquidity::Aggressive,
                _ => FillLiquidity::Unknown,
            },
            side: order.side,
            price,
            quantity,
            fee_quote: decimal(&f.fill_fee)?,
            transaction_hash: None,
            left_book: false,
        })
    }
    fn status(&mut self, s: Status) -> Result<Option<OrderEvent>, String> {
        if s.contract_id != self.rest.contract || s.is_liquidate || s.is_deleverage {
            return Err("foreign or forced EdgeX order".into());
        }
        let order = self.open.get(&s.id).ok_or("unknown EdgeX order")?;
        // Status is sampled before history. Later fills can put history
        // ahead, but offsetting missing fills can evade the position check.
        let cumulative = decimal(&s.cum_fill_size)?;
        if cumulative < 0. || cumulative > order.filled + self.step * 0.1 {
            return Err("EdgeX fills missing from history".into());
        }
        match s.status.as_str() {
            "PENDING" | "OPEN" | "PARTIALLY_FILLED" | "NEW" | "PENDING_CANCEL" | "CANCELING"
            | "CANCELLING" => {
                if order
                    .cancel_started
                    .is_some_and(|t| t.elapsed() > Duration::from_secs(5))
                {
                    return Err("EdgeX cancel did not settle".into());
                }
                return Ok(None);
            }
            "CANCELED" | "CANCELLED" | "FILLED" | "EXPIRED" => {}
            _ => return Err(format!("unknown EdgeX status {}", s.status)),
        }
        if (order.filled - cumulative).abs() > self.step * 0.1 {
            return Err("EdgeX fill history disagrees with terminal order".into());
        }
        let order = self.open.remove(&s.id).unwrap();
        let timestamp = time(&s.updated_time)?;
        let internal_order_id = order.internal;
        if s.status == "FILLED" {
            if (order.filled - order.size).abs() > self.step * 0.1 {
                return Err("incomplete EdgeX fill".into());
            }
            return Ok(None);
        }
        if order.cancel_started.is_none()
            && let Some(reason) = s.cancel_reason
        {
            eprintln!("EdgeX order {} ended with {} ({reason})", s.id, s.status);
        }
        Ok(Some(if order.cancel_started.is_some() {
            OrderEvent::CancelAccepted {
                timestamp,
                internal_order_id,
                transaction_hash: None,
            }
        } else {
            OrderEvent::Expired {
                timestamp,
                internal_order_id,
                transaction_hash: None,
            }
        }))
    }
}
