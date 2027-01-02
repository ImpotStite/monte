//! Recovering a lost Coinbase `user` WebSocket connection or an ambiguous REST
//! send: reconnect, cancel resting orders on the product, settle every locally
//! open order from REST, and confirm the account's base balance matches the
//! fills counted.

use super::super::orders::{CoinbaseOrders, RestOrder};
use super::rest::Rest;
use super::{VENUE, open_user_socket, parse_rfc3339_ns};
use crate::events::Attempt;
use crate::live_session::{
    Interrupt, RecoveryLimits, Socket, drain_commands_during_recovery, read_frame,
    reject_command_during_recovery, retry_until_or_shutdown,
};
use crate::recovery::native::{Book, Recovery};
use crate::worker::{Stamp, WorkerCommand, WorkerOutput, now_timestamp_ns};
use futures_util::StreamExt;
use monte_execution::ExecutionError;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};

/// Lookback subtracted from the oldest unacknowledged open order's submit time
/// when setting `start_date` on `GET /api/v3/brokerage/orders/historical/batch`
/// to tolerate clock skew between this host and Coinbase.
const HISTORY_CLOCK_SKEW_SECS: i64 = 5;

/// Reconnect and reconcile order state + base balance, or fail with a fatal
/// error. Returns `Ok(None)` if the strategy dropped the venue during recovery.
pub(super) async fn recover(
    websocket_url: &str,
    rest: &Rest,
    signer: &super::super::signing::CoinbaseSigner,
    orders: &mut CoinbaseOrders,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &mut WorkerOutput,
    limits: RecoveryLimits,
    cause: &str,
) -> Result<Option<(Socket, Option<u64>)>, ExecutionError> {
    crate::events::connection_dropped(VENUE, cause);
    if drain_commands_during_recovery(commands, output, VENUE) {
        return Ok(None);
    }

    let reconnect_deadline = Instant::now() + limits.reconnect;
    let product_id = orders.product_id().to_owned();

    loop {
        let (mut socket, mut expected_seq) = match retry_until_or_shutdown(
            reconnect_deadline,
            Attempt::Reconnect("Coinbase"),
            commands,
            output,
            VENUE,
            || async { open_user_socket(websocket_url, &product_id, signer).await },
        )
        .await
        {
            Some(Ok(pair)) => pair,
            Some(Err(e)) => {
                return Err(ExecutionError::new(format!(
                    "{VENUE} recovery reconnect failed: {e}"
                )));
            }
            None => return Ok(None),
        };

        match settle_and_confirm(
            &mut socket,
            &mut expected_seq,
            rest,
            orders,
            commands,
            output,
            limits,
        )
        .await
        {
            Ok(recovery) => {
                // Drain any commands that arrived during the final balance read
                // so stale-price orders do not execute after recovery.
                if drain_commands_during_recovery(commands, output, VENUE) {
                    return Ok(None);
                }
                recovery.drained()?;
                return Ok(Some((socket, expected_seq)));
            }
            Err(Interrupt::Shutdown) => return Ok(None),
            Err(Interrupt::Failed(error)) => return Err(error),
            Err(Interrupt::Lost(reason)) => {
                if Instant::now() >= reconnect_deadline {
                    return Err(ExecutionError::new(format!(
                        "{VENUE} recovery lost connection ({reason}) after reconnect deadline"
                    )));
                }
                crate::events::connection_reconnect_failed(VENUE, &reason);
            }
        }
    }
}

fn rest_order_fill_stamp(order: &RestOrder, now: u64) -> Stamp {
    parse_rfc3339_ns(order.last_fill_time.as_deref()).map_or(Stamp::Local(now), Stamp::Venue)
}

async fn settle_and_confirm(
    socket: &mut Socket,
    expected_seq: &mut Option<u64>,
    rest: &Rest,
    orders: &mut CoinbaseOrders,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &mut WorkerOutput,
    limits: RecoveryLimits,
) -> Result<Recovery, Interrupt> {
    let deadline = Instant::now() + limits.settle;
    let mut recovery = Recovery::new(VENUE, deadline, false).map_err(Interrupt::Failed)?;

    let product_id = orders.product_id().to_owned();
    let base_currency = orders.units().base_currency.clone();
    let balance_tol = (orders.units().base_increment * 0.5).max(1e-9);

    loop {
        if drain_commands_during_recovery(commands, output, VENUE) {
            return Err(Interrupt::Shutdown);
        }

        // 1. Cancel any open/pending/queued orders on our product.
        let listing = rest.list_open_orders_for(Some(&product_id)).await;
        if let Ok(open) = &listing {
            let ids: Vec<_> = open.iter().map(|order| order.order_id.clone()).collect();
            for chunk in ids.chunks(50) {
                if let Err(error) = rest.batch_cancel(chunk).await {
                    crate::events::connection_recovery_failed(
                        VENUE,
                        "cancel",
                        format_args!("{error:?}"),
                    );
                }
            }
        }

        // 2. Settle all locally open orders from REST.
        //    - Acknowledged orders (which already have a venue `order_id`) are
        //      queried directly via `get_order`, so a long-resting order on a
        //      busy product never hits `list_orders_filtered`'s page cap.
        //    - Unacknowledged orders (always recent) are looked up by
        //      `client_order_id` via `list_orders_filtered` bounded by
        //      `oldest_unacknowledged_created_at_secs - 5s`.
        if orders.has_open_orders() {
            let open_snapshot = orders.open_orders();
            let mut unacknowledged = Vec::new();
            for (_internal_id, client_id, venue_id) in open_snapshot {
                match venue_id {
                    Some(id) => match rest.get_order(&id).await {
                        Ok(Some(rest_order)) => {
                            let now = now_timestamp_ns();
                            let fill_stamp = rest_order_fill_stamp(&rest_order, now);
                            let events = orders
                                .apply_order_update_with_fill_stamp(
                                    &rest_order.as_ws_order(),
                                    Stamp::Local(now),
                                    fill_stamp,
                                )
                                .map_err(Interrupt::Failed)?;
                            output.emit_all(events);
                        }
                        Ok(None) => {
                            crate::events::connection_recovery_failed(
                                VENUE,
                                "order query",
                                format_args!("{id}: 404"),
                            );
                        }
                        Err(error) => {
                            crate::events::connection_recovery_failed(
                                VENUE,
                                "order query",
                                format_args!("{id}: {error}"),
                            );
                        }
                    },
                    None => unacknowledged.push(client_id),
                }
            }

            if !unacknowledged.is_empty() {
                let start_date = orders
                    .oldest_unacknowledged_created_at_secs()
                    .and_then(|secs| {
                        chrono::DateTime::from_timestamp(
                            secs.saturating_sub(HISTORY_CLOCK_SKEW_SECS),
                            0,
                        )
                        .map(|dt| dt.to_rfc3339())
                    });
                match rest
                    .list_orders_filtered(Some(&product_id), &[], start_date.as_deref())
                    .await
                {
                    Ok(recent) => {
                        let by_client: HashMap<String, RestOrder> = recent
                            .iter()
                            .filter(|o| !o.client_order_id.is_empty())
                            .map(|o| (o.client_order_id.clone(), o.clone()))
                            .collect();
                        for client_id in unacknowledged {
                            if let Some(rest_order) = by_client.get(&client_id) {
                                let now = now_timestamp_ns();
                                let fill_stamp = rest_order_fill_stamp(rest_order, now);
                                let events = orders
                                    .apply_order_update_with_fill_stamp(
                                        &rest_order.as_ws_order(),
                                        Stamp::Local(now),
                                        fill_stamp,
                                    )
                                    .map_err(Interrupt::Failed)?;
                                output.emit_all(events);
                            }
                        }
                    }
                    Err(error) => {
                        crate::events::connection_recovery_failed(VENUE, "order history", &error);
                    }
                }
            }
        }

        let past_deadline = Instant::now() >= deadline;

        if !recovery
            .live_orders_ready(&orders.ledger)
            .map_err(Interrupt::Failed)?
        {
            idle(socket, expected_seq, commands, output, limits.poll).await?;
            continue;
        }

        // Check immediately after a cancel. An idle poll can service pings
        // while commands are still being refused.
        let empty = listing.is_ok_and(|open| open.is_empty())
            || rest
                .list_open_orders_for(Some(&product_id))
                .await
                .is_ok_and(|open| open.is_empty());
        let book = Book::swept(!empty);
        // 3. Confirm base balance matches initial_base_balance + net_filled_base.
        let read = rest.currency_balance(&base_currency).await;
        let expected = orders.expected_base_balance();
        if recovery
            .balance(
                book,
                &base_currency,
                read,
                expected,
                balance_tol,
                past_deadline,
            )
            .map_err(Interrupt::Failed)?
        {
            return Ok(recovery);
        }
        idle(socket, expected_seq, commands, output, limits.poll).await?;
    }
}

/// Wait up to `duration` between recovery polls while keeping the reconnected
/// WebSocket alive (answering pings, advancing `expected_seq` across frames
/// received while idling, detecting disconnects/gaps) and immediately
/// rejecting any queued strategy commands.
async fn idle(
    socket: &mut Socket,
    expected_seq: &mut Option<u64>,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
    duration: std::time::Duration,
) -> Result<(), Interrupt> {
    let until = Instant::now() + duration;
    loop {
        tokio::select! {
            biased;
            command = commands.recv() => {
                match command {
                    Some(command) => reject_command_during_recovery(command, output, VENUE),
                    None => return Err(Interrupt::Shutdown),
                }
            }
            frame = socket.next() => {
                match read_frame(socket, frame, VENUE).await {
                    Ok(Some(text)) => advance_seq_during_recovery(&text, expected_seq)?,
                    Ok(None) => {}
                    Err(reason) => return Err(Interrupt::Lost(reason)),
                }
            }
            _ = sleep_until(until) => return Ok(()),
        }
    }
}

fn advance_seq_during_recovery(
    text: &str,
    expected_seq: &mut Option<u64>,
) -> Result<(), Interrupt> {
    let msg: Value = serde_json::from_str(text).map_err(|error| {
        Interrupt::Lost(format!(
            "{VENUE} sent invalid JSON during recovery ({error}): {text}"
        ))
    })?;
    if msg["type"].as_str() == Some("error") {
        let reason = msg["message"]
            .as_str()
            .or_else(|| msg["reason"].as_str())
            .unwrap_or("unknown websocket error");
        return Err(Interrupt::Failed(ExecutionError::new(format!(
            "{VENUE} user WebSocket error during recovery: {reason}"
        ))));
    }
    if let Some(seq) = msg["sequence_num"].as_u64() {
        if let Some(expected) = *expected_seq
            && seq != expected
        {
            return Err(Interrupt::Lost(format!(
                "{VENUE} user WebSocket sequence gap during recovery: expected {expected}, got {seq}"
            )));
        }
        *expected_seq = Some(seq + 1);
    }
    Ok(())
}
