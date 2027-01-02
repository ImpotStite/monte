//! Serialized REST requests with a private websocket. A lost stream or an
//! ambiguous HTTP outcome stops the worker and sweeps the instrument.
use super::{
    Account, MarketDefinition, MarketId, VENUE,
    account::{Reply, err},
    definitions,
};
use crate::{
    events::UncleanShutdown, live_session::*, resting_at_startup::*, units::DecimalStep, worker::*,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use monte_core::{
    ActionLifecycleTimestamps, InstrumentId, InternalOrderId, Side, TimeInForce, Timestamp,
};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue};
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    runtime::Runtime,
    sync::mpsc,
    time::{Instant, interval},
};

const ORDERS: &str = "/v1/perps/orders";
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Order {
    market: String,
    order_id: String,
    status: String,
    created_at: String,
    canceled_at: Option<String>,
    cancel_reason: Option<String>,
    filled_size: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fill {
    market: String,
    id: String,
    order_id: String,
    side: String,
    price: String,
    size: String,
    time: String,
    fee: String,
    fee_rebate: Option<String>,
    is_maker: bool,
    #[serde(default, rename = "isADL")]
    adl: bool,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Limit<'a> {
    market: &'a str,
    side: &'static str,
    price: String,
    size: String,
    r#type: &'static str,
    time_in_force: &'static str,
    post_only: bool,
    reject_after: u64,
}
struct Startup<'a>(&'a Runtime, &'a Account);
impl RestingAtStartup for Startup<'_> {
    type Order = String;
    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        let orders: Vec<Order> = self
            .0
            .block_on(self.1.open_orders())
            .map_err(ExecutionError::new)?;
        let mut resting = RestingOrders::own_only(vec![]);
        for o in orders {
            if o.market == self.1.market {
                resting.own.push(o.order_id)
            } else {
                resting.other_market = Some(ExecutionError::new("Ondo order in another market"))
            }
        }
        Ok(resting)
    }
    fn cancel(&mut self, _: &[String]) -> Result<(), ExecutionError> {
        self.0.block_on(sweep(self.1)).map_err(ExecutionError::new)
    }
}
async fn sweep(account: &Account) -> Result<(), String> {
    let reply: Reply<serde::de::IgnoredAny> = account
        .request(
            Method::DELETE,
            &format!("{ORDERS}?market={}", account.market),
            String::new(),
        )
        .send()
        .await
        .map_err(err)?
        .error_for_status()
        .map_err(err)?
        .json()
        .await
        .map_err(err)?;
    if !reply.success {
        return Err("Ondo cancel-all refused".into());
    }
    Ok(())
}
async fn subscribe(a: &Account, url: &str) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    let time = (now_timestamp_ns() / 1_000_000).to_string();
    let sign = a.sign(&format!("{time}ondo_perps_ws_login"));
    send_json(
        &mut socket,
        &json!({"op":"login","args":{"time":time,"key":a.key,"sign":sign}}),
    )
    .await?;
    if next_json(&mut socket, VENUE).await?["type"] != "loggedIn" {
        return Err("Ondo login failed".into());
    }
    for channel in ["fillsPerps", "ordersPerps", "liquidationPerps"] {
        send_json(&mut socket, &json!({"op":"subscribe","channel":channel})).await?;
        let ack = next_json(&mut socket, VENUE).await?;
        if ack["type"] != "subscribed" || ack["channel"] != channel {
            return Err(format!("Ondo {channel} subscription failed"));
        }
    }
    Ok(socket)
}
pub fn connect_venue(
    a: Account,
    instrument: InstrumentId,
    tick: f64,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    start(a, instrument, tick, "wss://api.ondoperps.xyz/ws".into())
}
fn start(
    a: Account,
    instrument: InstrumentId,
    tick: f64,
    ws: String,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (tx, rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "ondo-oe",
        tx,
        Duration::from_secs(60),
        move |rt, out| {
            let def = rt
                .block_on(definitions(
                    &a.http,
                    &a.rest,
                    &[MarketId {
                        market: a.market.clone(),
                    }],
                ))?
                .remove(0);
            let price = DecimalStep::parse(&def.tick_size, VENUE, "tick")?;
            let size = DecimalStep::parse(&def.quantity_step, VENUE, "size")?;
            if def.instrument != instrument.as_str()
                || price.value() != tick
                || def.trading_state != "TRADING"
            {
                return Err("Ondo instrument, trading state or tick mismatch".into());
            }
            rt.block_on(a.verify())?;
            cancel_resting_at_startup(&mut Startup(rt, &a), VENUE).map_err(err)?;
            rt.block_on(a.verify_no_triggers())?;
            let socket = rt.block_on(within(
                Duration::from_secs(15),
                "Ondo login",
                subscribe(&a, &ws),
            ))?;
            let position = rt.block_on(a.position())?;
            let state = Session {
                a,
                instrument,
                out,
                rx,
                price,
                size,
                position,
                orders: BTreeMap::new(),
                seq: BTreeMap::new(),
                early: None,
                cancels: Default::default(),
            };
            Ok((def, state.run(socket)))
        },
    )
    .map(|(venue, def)| (venue.with_verified_shutdown(), def))
}
struct Tracked {
    id: InternalOrderId,
    side: Side,
    filled: f64,
    terminal: Option<f64>,
    confirmed: bool,
    cancel_requested: bool,
    canceled: bool,
    pending_cancel: Option<(OrderEvent, u64)>,
    waiting_since: Option<Instant>,
}
impl Tracked {
    fn reconcile(&mut self, out: &WorkerOutput, tolerance: f64) -> Result<(), String> {
        let Some(expected) = self.terminal else {
            return Ok(());
        };
        if self.filled > expected + tolerance {
            return Err("Ondo fills exceed terminal quantity".into());
        }
        if self.filled + tolerance < expected {
            self.waiting_since.get_or_insert_with(Instant::now);
        } else {
            self.waiting_since = None;
            if let Some((event, observed)) = self.pending_cancel.take() {
                out.emit_observed([(VenueEvent::venue(event), observed)]);
            }
        }
        Ok(())
    }
}

enum Report {
    Order(Order),
    Fill(Fill),
}
struct Session {
    a: Account,
    instrument: InstrumentId,
    out: WorkerOutput,
    rx: mpsc::Receiver<WorkerCommand>,
    price: DecimalStep,
    size: DecimalStep,
    position: f64,
    orders: BTreeMap<String, Tracked>,
    seq: BTreeMap<String, u64>,
    // A new venue ID may appear on the private stream before POST returns it.
    early: Option<Vec<(Report, u64)>>,
    /// A cancel-all's cancels still to send, and when the worker took them.
    cancels: std::collections::VecDeque<(monte_execution::CancelOrderRequest, Timestamp)>,
}
fn timestamp(t: &str) -> Result<u64, String> {
    chrono::DateTime::parse_from_rfc3339(t)
        .map_err(err)?
        .timestamp_nanos_opt()
        .and_then(|n| n.try_into().ok())
        .ok_or_else(|| "invalid Ondo time".into())
}
fn amount(v: &str) -> Result<f64, String> {
    v.parse::<f64>()
        .ok()
        .filter(|n| n.is_finite())
        .ok_or_else(|| "invalid Ondo amount".into())
}
fn rejection(code: &str, message: &str) -> Result<RejectReason, String> {
    use RejectReason::*;
    let detail = format!("{code} {message}");
    Ok(match code {
        "account_in_liquidation" => return Err("Ondo account in liquidation".into()),
        "post_only_has_match" | "post_only_would_cross" => PostOnlyWouldCross(detail),
        "order_already_fully_filled" => OrderAlreadyFilled,
        "order_not_found" | "order_already_canceled" | "order_not_in_cancelable_state" => {
            OrderNotLive(detail)
        }
        "order_invalid_price" | "order_negative_price" => InvalidPrice(detail),
        "order_invalid_size" | "order_negative_size" => InvalidSize(detail),
        "rate_limit_exceeded" | "too_many_requests" => RateLimited(detail),
        _ => VenueError(detail),
    })
}

async fn send_order(
    cmd: WorkerCommand,
    req: reqwest::RequestBuilder,
) -> Result<(WorkerCommand, Reply<Order>, u64), String> {
    let response = req.send().await.map_err(err)?;
    if response.status().is_server_error() {
        return Err("ambiguous Ondo order response".into());
    }
    let bytes = response.bytes().await.map_err(err)?;
    let observed = now_timestamp_ns();
    Ok((cmd, serde_json::from_slice(&bytes).map_err(err)?, observed))
}

// A closed receiver still yields buffered commands. Once shutdown verification
// starts, leave both queues for local timing and go straight to the sweep.
/// The next command, and when the worker took it from the strategy.
async fn next_command(
    rx: &mut mpsc::Receiver<WorkerCommand>,
    cancels: &mut std::collections::VecDeque<(monte_execution::CancelOrderRequest, Timestamp)>,
) -> Option<(WorkerCommand, Timestamp)> {
    if rx.is_closed() {
        return None;
    }
    match cancels.pop_front() {
        Some((cancel, received)) => Some((WorkerCommand::Cancel(cancel), received)),
        None => rx.recv().await.map(|command| (command, now_timestamp_ns())),
    }
}

impl Session {
    fn prepare(&mut self, cmd: &WorkerCommand) -> Result<reqwest::RequestBuilder, RejectReason> {
        use RejectReason::*;
        match cmd {
            WorkerCommand::Submit(r) if r.instrument == self.instrument => {
                if r.post_only && r.time_in_force == TimeInForce::Ioc {
                    return Err(InvalidOrder("post-only IOC".into()));
                }
                let now = now_timestamp_ns() / 1_000_000;
                let reject_after = (r.timestamp / 1_000_000).min(now) + 2000;
                if now >= reject_after {
                    return Err(NotSent("Ondo submit expired in queue".into()));
                }
                let order = Limit {
                    market: &self.a.market,
                    side: r.side.as_str(),
                    price: self
                        .price
                        .format_positive(r.price, "price")
                        .map_err(InvalidPrice)?,
                    size: self
                        .size
                        .format_positive(r.quantity, "size")
                        .map_err(InvalidSize)?,
                    r#type: "limit",
                    time_in_force: if r.time_in_force == TimeInForce::Ioc {
                        "IOC"
                    } else {
                        "GTC"
                    },
                    post_only: r.post_only,
                    reject_after,
                };
                Ok(self.a.request(
                    Method::POST,
                    ORDERS,
                    serde_json::to_string(&order).map_err(|e| InvalidOrder(err(e)))?,
                ))
            }
            WorkerCommand::Cancel(r) if r.instrument == self.instrument => {
                let id = r
                    .venue_order_id
                    .as_ref()
                    .ok_or_else(|| OrderNotLive("missing Ondo order ID".into()))?
                    .as_str();
                let tracked = self
                    .orders
                    .get_mut(id)
                    .filter(|o| o.id == r.internal_order_id)
                    .ok_or_else(|| OrderNotLive("unknown Ondo order".into()))?;
                tracked.cancel_requested = true;
                Ok(self
                    .a
                    .request(Method::DELETE, &format!("{ORDERS}/{id}"), String::new()))
            }
            _ => Err(InvalidOrder(
                "unsupported Ondo request or instrument".into(),
            )),
        }
    }
    fn response(
        &mut self,
        cmd: WorkerCommand,
        reply: Reply<Order>,
        observed: u64,
    ) -> Result<(), String> {
        if !reply.success {
            let message = reply.error.as_deref().unwrap_or_default();
            let reason = rejection(reply.error_code.as_deref().unwrap_or(message), message)?;
            if let WorkerCommand::Cancel(r) = &cmd
                && let Some(id) = &r.venue_order_id
                && let Some(tracked) = self.orders.get_mut(id.as_str())
            {
                tracked.cancel_requested = false;
                if tracked.terminal.is_some() {
                    // A private terminal report already settled this cancel.
                    return Ok(());
                }
            }
            self.out.emit_observed(
                cmd.rejected(observed, reason)
                    .into_iter()
                    .map(|e| (VenueEvent::local(e), observed)),
            );
            return Ok(());
        }
        let o = reply.result.ok_or("missing order")?;
        if o.market != self.a.market || o.order_id.is_empty() {
            return Err("wrong Ondo order".into());
        }
        match cmd {
            WorkerCommand::Submit(r) => {
                let timestamp = timestamp(&o.created_at)?;
                if self
                    .orders
                    .insert(
                        o.order_id.clone(),
                        Tracked {
                            id: r.internal_order_id.clone(),
                            side: r.side,
                            filled: 0.,
                            terminal: None,
                            confirmed: false,
                            cancel_requested: false,
                            canceled: false,
                            pending_cancel: None,
                            waiting_since: None,
                        },
                    )
                    .is_some()
                {
                    return Err("duplicate Ondo order ID".into());
                }
                self.out.emit_observed([(
                    VenueEvent::venue(OrderEvent::Accepted {
                        timestamp,
                        internal_order_id: r.internal_order_id,
                        venue_order_id: o.order_id.clone().into(),
                        transaction_hash: None,
                    }),
                    observed,
                )]);
            }
            WorkerCommand::Cancel(r)
                if r.venue_order_id
                    .as_ref()
                    .is_some_and(|v| v.as_str() == o.order_id)
                    && o.status == "canceled" => {}
            _ => return Err("unexpected Ondo cancel response".into()),
        }
        self.order(o, observed)
    }
    fn order(&mut self, o: Order, observed: u64) -> Result<(), String> {
        if o.market != self.a.market || o.cancel_reason.as_deref() == Some("liquidation") {
            return Err("foreign order or liquidation".into());
        }
        let tracked = self
            .orders
            .get_mut(&o.order_id)
            .ok_or("unmanaged Ondo order")?;
        match o.status.as_str() {
            "canceled" | "fullyfilled" => {
                let total = amount(&o.filled_size)?;
                if total < 0. || tracked.terminal.is_some_and(|previous| previous != total) {
                    return Err("inconsistent Ondo terminal fill quantity".into());
                }
                tracked.terminal = Some(total);
                if o.status == "canceled" && !tracked.canceled {
                    let timestamp =
                        timestamp(o.canceled_at.as_deref().ok_or("missing cancel timestamp")?)?;
                    let internal_order_id = tracked.id.clone();
                    // An unsolicited removal can arrive while the order is resting.
                    let event = if !tracked.cancel_requested
                        || o.cancel_reason.as_deref() == Some("immediateOrCancel")
                    {
                        OrderEvent::Expired {
                            timestamp,
                            internal_order_id,
                            transaction_hash: None,
                        }
                    } else {
                        OrderEvent::CancelAccepted {
                            timestamp,
                            internal_order_id,
                            transaction_hash: None,
                        }
                    };
                    tracked.pending_cancel = Some((event, observed));
                    tracked.canceled = true;
                }
            }
            "pending" | "open" => {}
            _ => return Err("unexpected Ondo order state".into()),
        }
        tracked.reconcile(&self.out, self.size.value() * 0.01)
    }
    fn fill(&mut self, f: Fill, observed: u64) -> Result<(), String> {
        let tracked = self
            .orders
            .get_mut(&f.order_id)
            .ok_or("unmanaged Ondo fill")?;
        if f.adl || f.market != self.a.market || f.side != tracked.side.as_str() {
            return Err("forced or inconsistent Ondo fill".into());
        }
        let quantity = amount(&f.size)?;
        let price = amount(&f.price)?;
        if quantity <= 0. || price <= 0. {
            return Err("invalid Ondo fill".into());
        }
        let event = OrderEvent::Filled {
            timestamp: timestamp(&f.time)?,
            internal_order_id: tracked.id.clone(),
            fill_id: f.id,
            side: tracked.side,
            price,
            quantity,
            liquidity: if f.is_maker {
                FillLiquidity::Passive
            } else {
                FillLiquidity::Aggressive
            },
            fee_quote: amount(&f.fee)? - amount(f.fee_rebate.as_deref().unwrap_or("0"))?,
            transaction_hash: None,
            left_book: false,
        };
        tracked.filled += quantity;
        self.position += if tracked.side == Side::Buy {
            quantity
        } else {
            -quantity
        };
        self.out
            .emit_observed([(VenueEvent::venue(event), observed)]);
        tracked.reconcile(&self.out, self.size.value() * 0.01)
    }
    fn report(&mut self, report: Report, observed: u64, duplicate: bool) -> Result<(), String> {
        let id = match &report {
            Report::Order(o)
                if o.market == self.a.market
                    && o.cancel_reason.as_deref() != Some("liquidation") =>
            {
                &o.order_id
            }
            Report::Fill(f) if f.market == self.a.market && !f.adl => &f.order_id,
            _ => return Err("forced or foreign Ondo report".into()),
        };
        // Sequences are scoped by market. A foreign report can have the
        // same sequence as our last report and must still stop the session.
        if duplicate {
            return Ok(());
        }
        if !self.orders.contains_key(id)
            && let Some(early) = self.early.as_mut()
        {
            if early.len() >= COMMAND_CAPACITY {
                return Err("too many unmatched Ondo reports".into());
            }
            early.push((report, observed));
            return Ok(());
        }
        match report {
            Report::Order(o) => {
                let terminal = matches!(o.status.as_str(), "canceled" | "fullyfilled");
                let id = o.order_id.clone();
                self.order(o, observed)?;
                if let Some(t) = self.orders.get_mut(&id) {
                    t.confirmed |= terminal;
                }
                Ok(())
            }
            Report::Fill(f) => self.fill(f, observed),
        }
    }
    fn update(&mut self, text: &str, observed: u64) -> Result<(), String> {
        #[derive(Deserialize)]
        struct Frame<'a> {
            r#type: &'a str,
            channel: Option<&'a str>,
            sequence: Option<u64>,
            #[serde(borrow)]
            data: Option<&'a RawValue>,
        }
        let f: Frame = serde_json::from_str(text).map_err(err)?;
        if f.r#type == "pong" {
            return Ok(());
        }
        if f.r#type != "update" {
            return Err("unexpected Ondo private message".into());
        }
        let c = f.channel.ok_or("missing channel")?;
        let seq = f.sequence.ok_or("missing private sequence")?;
        let duplicate = match self.seq.get_mut(c) {
            Some(last) if *last == seq => true,
            Some(last) if last.checked_add(1) == Some(seq) => {
                *last = seq;
                false
            }
            Some(_) => return Err("Ondo private sequence gap".into()),
            None => {
                self.seq.insert(c.into(), seq);
                false
            }
        };
        let data = f.data.ok_or("missing private data")?.get();
        match c {
            "ordersPerps" => {
                for o in serde_json::from_str::<Vec<Order>>(data).map_err(err)? {
                    self.report(Report::Order(o), observed, duplicate)?;
                }
            }
            "fillsPerps" => {
                for f in serde_json::from_str::<Vec<Fill>>(data).map_err(err)? {
                    self.report(Report::Fill(f), observed, duplicate)?
                }
            }
            _ => return Err("Ondo liquidation or unexpected private channel".into()),
        }
        Ok(())
    }
    async fn listen(&mut self, mut socket: Socket) -> Result<(), String> {
        let mut heartbeat = interval(Duration::from_secs(10));
        // Startup just read the position and finished the private handshake.
        heartbeat.reset();
        let mut last = Instant::now();
        let mut mismatch = false;
        // Each set holds at most one request. Poll both alongside the socket,
        // including while reading HTTP response bodies.
        let mut requests = FuturesUnordered::new();
        let mut positions = FuturesUnordered::new();
        loop {
            if requests.is_empty() {
                self.orders
                    .retain(|_, o| !o.confirmed || o.waiting_since.is_some());
            }
            tokio::select! {
                biased;
                _ = heartbeat.tick() => {
                    if last.elapsed() > Duration::from_secs(30) {
                        return Err("Ondo private stream timed out".into());
                    }
                    if self.orders.values().any(|o| o.waiting_since.is_some_and(|t| t.elapsed() >= Duration::from_secs(10))) {
                        return Err("missing terminal Ondo fills".into());
                    }
                    send_json(&mut socket, &json!({"op":"ping"})).await?;
                    if positions.is_empty() {
                        let a = self.a.clone();
                        let before = self.position;
                        positions.push(async move { (before, a.position().await) });
                    }
                }
                frame = socket.next() => {
                    let observed = now_timestamp_ns();
                    if let Some(text) = read_frame(&mut socket, frame, VENUE).await? {
                        self.update(&text, observed)?;
                        last = Instant::now();
                    }
                }
                Some((before, position)) = positions.next(), if !positions.is_empty() => {
                    let different = (position? - self.position).abs() > self.size.value() * 0.01;
                    if before == self.position {
                        if different && mismatch {
                            return Err("Ondo position inconsistent with fills".into());
                        }
                        mismatch = different;
                    }
                }
                Some(result) = requests.next(), if !requests.is_empty() => {
                    let (cmd, reply, observed) = result?;
                    self.response(cmd, reply, observed)?;
                    for (report, time) in self.early.take().unwrap_or_default() {
                        self.report(report, time, false)?;
                    }
                }
                cmd = next_command(&mut self.rx, &mut self.cancels), if requests.is_empty() => {
                    let Some((cmd, received)) = cmd else { return Ok(()) };
                    // The sender can close while recv() is waiting.
                    if self.rx.is_closed() {
                        self.out.answered_locally(&cmd);
                        return Ok(());
                    }
                    if let WorkerCommand::CancelAll(cancels) = cmd {
                        self.cancels = cancels.into_iter().map(|cancel| (cancel, received)).collect();
                        continue;
                    }
                    let req = match self.prepare(&cmd) {
                        Ok(req) => req,
                        Err(reason) => {
                            self.out.answered_locally(&cmd);
                            self.out.emit_all(cmd.rejected(now_timestamp_ns(), reason));
                            continue;
                        }
                    };
                    if matches!(cmd, WorkerCommand::Submit(_)) {
                        self.early = Some(vec![]);
                    }
                    // reqwest does not expose socket write completion.
                    self.out.time(cmd.internal_order_ids()[0].clone(), ActionLifecycleTimestamps {
                        worker_receive_ts: Some(received),
                        send_start_ts: Some(now_timestamp_ns()),
                        ..Default::default()
                    });
                    requests.push(send_order(cmd, req));
                }
            }
        }
    }
    async fn shutdown(&mut self) -> Result<(), UncleanShutdown> {
        sweep(&self.a).await?;
        // After an ambiguous send the order can still enter matching until
        // rejectAfter. Sweep again if it arrived after the first cancellation.
        if self.out.is_stopped() {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        for attempt in 0..3 {
            let open: Vec<Order> = self.a.open_orders().await?;
            if !open.iter().any(|o| o.market == self.a.market) {
                self.a.verify_no_triggers().await?;
                return self.confirm_fills().await;
            }
            if attempt < 2 {
                sweep(&self.a).await?;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        Err("Ondo orders remain after shutdown".to_owned().into())
    }
    /// With no orders listed as open, check that every fill was counted.
    async fn confirm_fills(&self) -> Result<(), UncleanShutdown> {
        let unconfirmed = UncleanShutdown::FillsUnconfirmed;
        // Opposite missed fills can net to zero. Check each unresolved
        // order as well as the net position after the sweep.
        for (id, tracked) in &self.orders {
            if tracked.terminal.is_none() {
                let order: Order = self
                    .a
                    .read(&format!("{ORDERS}/{id}"))
                    .await
                    .map_err(unconfirmed)?;
                let error = format!("unreconciled Ondo order {id} at shutdown");
                if !matches!(order.status.as_str(), "fullyfilled" | "canceled") {
                    return Err(UncleanShutdown::OrdersResting(error));
                }
                let filled = amount(&order.filled_size).map_err(unconfirmed)?;
                if order.order_id != *id
                    || order.market != self.a.market
                    || (filled - tracked.filled).abs() > self.size.value() * 0.01
                {
                    return Err(unconfirmed(error));
                }
            }
        }
        let position = self.a.position().await.map_err(unconfirmed)?;
        if (position - self.position).abs() > self.size.value() * 0.01
            || self.orders.values().any(|o| o.waiting_since.is_some())
        {
            return Err(unconfirmed("unreconciled Ondo fills at shutdown".into()));
        }
        Ok(())
    }
    async fn run(mut self, socket: Socket) {
        if let Err(e) = self.listen(socket).await {
            self.out.stop(ExecutionError::new(e))
        }
        let unsent = self.cancels.drain(..).map(|(cancel, _)| cancel).collect();
        self.out.answered_locally(&WorkerCommand::CancelAll(unsent));
        if let Err(e) = self.shutdown().await {
            e.log(VENUE);
            self.out.cleanup_failed(ExecutionError::new(e.to_string()))
        }
        drain_commands_after_fatal(&mut self.rx, &self.out).await;
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
