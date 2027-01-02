//! Sweep a symbol and reconcile through a venue's native order tracker.
//! The tracker owns in-place modifies and fill attribution. The manager
//! requires a projection, an independent account read and an empty book.
use super::RestOrderStatus;
use crate::live_session::Interrupt;
use crate::recovery::{Action, Reply, Step, driver::RecoveryDriver};
use monte_core::InternalOrderId;
use monte_execution::ExecutionError;
use std::collections::HashMap;
use tokio::time::timeout_at;

pub(crate) trait SweepSession {
    const VENUE: &'static str;
    async fn cancel_symbol(&self) -> Result<(), String>;
    fn open_orders(&mut self) -> Vec<(InternalOrderId, String, Option<u64>)>;
    async fn query(&self, client: &str) -> Result<Option<RestOrderStatus>, String>;
    fn resolve(
        &mut self,
        id: &InternalOrderId,
        status: &RestOrderStatus,
    ) -> Result<InternalOrderId, Interrupt>;
    fn trade_cursor(&self) -> Option<u64>;
    async fn replay_trades(&mut self, from: Option<u64>) -> Result<bool, Interrupt>;
    fn settle_order(&mut self, id: &InternalOrderId, status: &RestOrderStatus);
    fn projection(&self) -> Option<Reply>;
    async fn account(&self) -> Result<Reply, String>;
    async fn rearm(&self) -> Result<(), String>;
    async fn wait(&mut self) -> Result<(), Interrupt>;
    fn drain(&mut self) -> Result<(), Interrupt>;
}

async fn read<S: SweepSession>(
    session: &mut S,
    from: Option<u64>,
    totals: &mut HashMap<u64, u64>,
) -> Result<Reply, Interrupt> {
    if let Err(error) = session.cancel_symbol().await {
        crate::events::connection_recovery_failed(S::VENUE, "cancel", &error);
        return Ok(Reply::Failed);
    }
    // A modify can transfer a venue ID to its child. Resolve every ID
    // before applying trades, then publish closures only after the fills.
    let mut reports = Vec::new();
    for (id, client, known) in session.open_orders() {
        match session.query(&client).await {
            Ok(Some(report)) if known.is_none_or(|oid| oid == report.order_id) => {
                // An older replica can lag behind a previous query. A modify
                // retains the venue ID and its cumulative executions.
                let previous = totals.entry(report.order_id).or_default();
                if report.executed < *previous {
                    return Ok(Reply::Failed);
                }
                *previous = report.executed;
                let owner = session.resolve(&id, &report)?;
                reports.push((owner, report));
            }
            // An absent row can race an ambiguous placement. Neither absence
            // nor a different order under the same client ID proves rejection.
            Ok(_) => return Ok(Reply::Failed),
            Err(error) => {
                crate::events::connection_recovery_failed(S::VENUE, "order query", &error);
                return Ok(Reply::Failed);
            }
        }
    }
    // REST may have exposed a gap below the original cursor. Rewind in
    // that case, but never advance past a trade during the sweep.
    let from = from.filter(|_| session.trade_cursor().is_some());
    if !session.replay_trades(from).await? {
        return Ok(Reply::Failed);
    }
    for (id, report) in reports {
        session.settle_order(&id, &report);
    }
    Ok(session.projection().unwrap_or(Reply::Failed))
}

pub(crate) async fn settle<S: SweepSession>(
    session: &mut S,
    mut episode: RecoveryDriver,
) -> Result<(), Interrupt> {
    // These workers have one hard settlement budget, including account
    // verification and re-arm, even when an individual REST request hangs.
    let mut actions = episode.reply(Reply::Connected).map_err(Interrupt::Failed)?;
    let deadline = episode.deadline();
    let run = async {
        // Keep the cursor fixed. A later trade can be visible before a
        // missing earlier one. Both trackers deduplicate by trade ID.
        let from = session.trade_cursor();
        let mut totals = HashMap::new();
        while let Some(step) = episode.step {
            session.drain()?;
            let reply = match step {
                Step::Read => {
                    if actions != [Action::CancelMarket] {
                        return Err(Interrupt::Failed(ExecutionError::new(
                            "missing recovery sweep",
                        )));
                    }
                    read(session, from, &mut totals).await?
                }
                Step::Position => match session.account().await {
                    Ok(reply) => reply,
                    Err(error) => {
                        crate::events::connection_recovery_failed(S::VENUE, "position", &error);
                        Reply::Failed
                    }
                },
                Step::Arm => match session.rearm().await {
                    Ok(()) => Reply::Armed,
                    Err(error) => {
                        crate::events::connection_recovery_failed(
                            S::VENUE,
                            "dead-man switch",
                            &error,
                        );
                        Reply::Failed
                    }
                },
                // drain() above is synchronous and follows the last network wait.
                Step::Drain => Reply::Drained,
                Step::Connect => unreachable!("already connected"),
            };
            actions = episode.reply(reply).map_err(Interrupt::Failed)?;
            if episode.step == Some(Step::Read) {
                session.wait().await?;
            }
        }
        Ok(())
    };
    timeout_at(deadline, run).await.map_err(|_| {
        Interrupt::Failed(ExecutionError::new(format!(
            "{} recovery deadline exceeded",
            S::VENUE
        )))
    })?
}

#[cfg(test)]
pub(crate) fn replay(
    schedule: &crate::recovery::generated::Schedule,
    venue: &'static str,
    rearm: bool,
    mut apply: impl FnMut(
        &[super::RestTrade],
        Option<&RestOrderStatus>,
    ) -> (Vec<monte_execution::OrderEvent>, Option<i128>),
) {
    use crate::live_session::RecoveryLimits;
    let mut episode = RecoveryDriver::symbol(venue, RecoveryLimits::default(), rearm).unwrap();
    episode.reply(Reply::Connected).unwrap();
    let mut canceled = false;
    schedule.replay("p1", 0.001, true, |page| {
        page.interrupt(&mut episode);
        canceled |= page.cancellations().next().is_some();
        let trades = page
            .trades()
            .map(|trade_id| super::RestTrade {
                trade_id,
                order_id: 500,
                price: 48000.,
                qty_str: "0.001".into(),
                commission: 0.,
                commission_asset: Some("USDT".into()),
                is_maker: true,
                time_ms: 100 + trade_id,
            })
            .collect::<Vec<_>>();
        let status = RestOrderStatus {
            order_id: 500,
            status: "CANCELED".into(),
            executed: 2,
            orig_qty: Some("0.010".into()),
            price: None,
            update_time_ms: Some(103),
        };
        let (events, projection) = apply(&trades, canceled.then_some(&status));
        episode
            .reply(projection.map_or(Reply::Failed, Reply::Projection))
            .unwrap();
        if episode.step == Some(Step::Position) {
            episode
                .reply(Reply::Account {
                    position: Some(2),
                    book_empty: true,
                })
                .unwrap();
        }
        if episode.step == Some(Step::Arm) {
            episode.reply(Reply::Armed).unwrap();
        }
        if episode.step == Some(Step::Drain) {
            episode.reply(Reply::Drained).unwrap();
        }
        (events, episode.step.is_none())
    });
}
