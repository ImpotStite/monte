//! One episode spans replacement sockets. Keep every observed account
//! change until the ledger has incorporated it, even if the next query fails.
use super::*;
use crate::events::Attempt;
use crate::qfex::recovery::Recovery;
use crate::recovery::{Reply, Step};
use tokio::time::timeout_at;

fn expired() -> Interrupt {
    Interrupt::Failed(ExecutionError::new("QFEX recovery deadline exceeded"))
}

impl QfexSession {
    pub(super) async fn recover(&mut self) -> Result<(), Interrupt> {
        let mut recovery =
            Recovery::start(&self.tracker, self.recovery_limits).map_err(Interrupt::Failed)?;
        let mut frames = Vec::new();
        let mut cursor = self.session_start_unix_ts;
        while let Some(step) = recovery.episode.step {
            let deadline = recovery.episode.deadline();
            if Instant::now() >= deadline {
                return Err(expired());
            }
            if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE_NAME) {
                return Err(Interrupt::Shutdown);
            }
            let result = timeout_at(
                deadline,
                self.recovery_step(&mut recovery, step, &mut frames, &mut cursor),
            )
            .await
            .map_err(|_| expired())?;
            match result {
                Err(Interrupt::Lost(reason)) => {
                    crate::events::connection_reconnect_failed(crate::qfex::VENUE, &reason);
                    self.socket = None;
                    recovery.episode.lost().map_err(Interrupt::Failed)?;
                }
                Err(err) => return Err(err),
                Ok(()) => {}
            }
            if matches!(
                (step, recovery.episode.step),
                (Step::Read, Some(Step::Read))
                    | (Step::Position, Some(Step::Read | Step::Position))
            ) {
                timeout_at(
                    deadline,
                    wait_poll_commands(
                        self.recovery_limits.poll,
                        &mut self.commands,
                        &self.output,
                        VENUE_NAME,
                    ),
                )
                .await
                .map_err(|_| expired())??;
            }
        }
        self.session_start_unix_ts = self.session_start_unix_ts.max(cursor.saturating_sub(60));
        Ok(())
    }

    async fn recovery_step(
        &mut self,
        recovery: &mut Recovery,
        step: Step,
        frames: &mut Vec<String>,
        cursor: &mut u64,
    ) -> Result<(), Interrupt> {
        match step {
            Step::Connect => {
                let result = retry_until_or_shutdown(
                    recovery.episode.deadline(),
                    Attempt::Reconnect(VENUE_NAME),
                    &mut self.commands,
                    &self.output,
                    VENUE_NAME,
                    async || {
                        // Only transport errors should trigger another connection attempt.
                        match open_authenticated_socket(&self.config, LiveFrames::Recovery(frames))
                            .await
                        {
                            Ok(socket) => Ok(Ok(socket)),
                            Err(SocketError::Retry(reason)) => Err(reason),
                            Err(SocketError::Liquidation(reason)) => Ok(Err(reason)),
                        }
                    },
                )
                .await;
                self.socket = Some(
                    result
                        .ok_or(Interrupt::Shutdown)?
                        .map_err(Interrupt::Lost)?
                        .map_err(|reason| Interrupt::Failed(ExecutionError::new(reason)))?,
                );
                recovery
                    .episode
                    .reply(Reply::Connected)
                    .map_err(Interrupt::Failed)?;
            }
            Step::Read => {
                let socket = self.socket.as_mut().expect("connected QFEX session");
                let active = query_user_orders(
                    socket,
                    Some(&self.config.venue_symbol),
                    LiveFrames::Recovery(frames),
                )
                .await;
                let trades = if active.is_ok() {
                    query_user_trades(
                        socket,
                        self.session_start_unix_ts,
                        LiveFrames::Recovery(frames),
                    )
                    .await
                } else {
                    Ok(vec![])
                };
                if let Ok(rows) = &trades {
                    for trade in rows {
                        if let Some(ts) = trade.timestamp.filter(|ts| ts.is_finite() && *ts > 0.0) {
                            *cursor = (*cursor).max(ts as u64);
                        }
                    }
                }
                let lost = match active.as_ref().err().or(trades.as_ref().err()) {
                    Some(SocketError::Liquidation(reason)) => {
                        return Err(Interrupt::Failed(ExecutionError::new(*reason)));
                    }
                    Some(SocketError::Retry(reason)) => Some(reason.clone()),
                    None => None,
                };
                let trades = if active.is_ok() { trades.ok() } else { None };
                let events = recovery
                    .reconcile(
                        &mut self.tracker,
                        active.ok(),
                        trades,
                        std::mem::take(frames),
                        now_timestamp_ns(),
                    )
                    .map_err(Interrupt::Failed)?;
                self.output.emit_all(events);
                if let Some(reason) = lost {
                    return Err(Interrupt::Lost(reason));
                }
            }
            Step::Position | Step::Drain => {
                let position = if step == Step::Position {
                    Some(self.rest.fetch_user_positions().await.and_then(|resp| {
                        self.tracker
                            .rules()
                            .signed_position_to_lots(resp.position_for(&self.config.venue_symbol))
                    }))
                } else {
                    None
                };
                // A terminal update may follow the last query response in
                // the same socket read. It supersedes either success token.
                let socket = self.socket.as_mut().expect("connected QFEX session");
                while let Some(text) = crate::live_session::next_ready_text(
                    socket,
                    VENUE_NAME,
                    recovery.episode.deadline(),
                )
                .await?
                {
                    let msg = serde_json::from_str(&text).map_err(|e| {
                        Interrupt::Failed(ExecutionError::new(format!("invalid QFEX frame: {e}")))
                    })?;
                    LiveFrames::Recovery(frames)
                        .observe(&msg)
                        .map_err(|err| Interrupt::Failed(ExecutionError::new(err.message())))?;
                }
                if !frames.is_empty() {
                    recovery.episode.invalidate().map_err(Interrupt::Failed)?;
                } else if let Some(read) = position {
                    recovery
                        .episode
                        .reply(read.map_or(Reply::Failed, Reply::Position))
                        .map_err(Interrupt::Failed)?;
                } else {
                    if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE_NAME)
                    {
                        return Err(Interrupt::Shutdown);
                    }
                    let events = recovery
                        .drain(&mut self.tracker, now_timestamp_ns())
                        .map_err(Interrupt::Failed)?;
                    self.output.emit_all(events);
                }
            }
            Step::Arm => {
                return Err(Interrupt::Failed(ExecutionError::new(
                    "unexpected QFEX re-arm",
                )));
            }
        }
        Ok(())
    }
}
