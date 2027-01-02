use super::{
    RECONCILE_RETRY_DELAY, REST_SETTLE_DELAY, SessionState, WorkerOutput, now_timestamp_ns,
};
use monte_execution::ExecutionError;

/// Cancel known IDs immediately even if the resting-order endpoint is down.
/// Then resolve lost replies by client ID and verify the book after each pass.
pub(super) async fn cancel_all_open_orders(state: &mut SessionState, output: &mut WorkerOutput) {
    if !state.tracker.has_open_orders() {
        return;
    }
    let config = &state.config;
    let mut pending = state.tracker.open_venue_orders();
    let mut failure = String::new();
    for attempt in 0..=3 {
        for (internal_id, vid) in pending.drain(..) {
            match state
                .rest
                .cancel_order(
                    config.category,
                    &vid,
                    &config.ticker,
                    state.tracker.rules().exchange_index,
                    config.subaccount,
                )
                .await
            {
                Ok(resp) => {
                    match state
                        .tracker
                        .on_cancel_accepted(&internal_id, &resp, now_timestamp_ns())
                    {
                        Ok(events) => output.emit_all(events),
                        Err(error) => crate::events::order_cancel_failed(
                            Some(crate::kalshi::VENUE),
                            Some(&vid),
                            &error,
                        ),
                    }
                }
                Err(e) => crate::events::order_cancel_failed(
                    Some(crate::kalshi::VENUE),
                    Some(&vid),
                    e.summary(),
                ),
            }
        }
        // A lost create or amend reply can leave two quick listings equally stale.
        // Give REST time to catch up before accepting an empty retry.
        if attempt == 1 && state.tracker.has_open_orders() {
            tokio::time::sleep(REST_SETTLE_DELAY).await;
        } else if attempt > 0 {
            tokio::time::sleep(RECONCILE_RETRY_DELAY).await;
        }
        match state
            .rest
            .list_open_orders(config.category, Some(&config.ticker), config.subaccount)
            .await
        {
            Ok(resting) => {
                pending.extend(resting.into_iter().filter_map(|order| {
                    let id = state.tracker.cleanup_order_id(&order)?;
                    Some((id, order.order_id))
                }));
                if pending.is_empty() && (attempt > 0 || !state.tracker.has_open_orders()) {
                    return;
                }
                failure = format!("{} tracked orders still resting", pending.len());
            }
            Err(err) => {
                failure = err.summary();
                pending = state.tracker.open_venue_orders();
            }
        }
    }
    let message = format!(
        "Kalshi shutdown could not verify cleanup on {}: {failure}",
        config.ticker
    );
    crate::events::order_left_resting(crate::kalshi::VENUE, &message);
    output.stop(ExecutionError::new(message));
}
