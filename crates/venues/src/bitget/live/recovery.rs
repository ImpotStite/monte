//! Recovering a lost private websocket, and the sweeps that end a session.
//!
//! Recovery, refusing strategy requests throughout, reconnects, cancels
//! everything on the contract until Bitget lists nothing open, and settles every
//! tracked order from `order-info` and its `fills`, cancelling again one that
//! reached the book after the sweep. It then confirms that the position matches
//! the fills and arms the dead-man switch again. What cannot be cleared or
//! settled in time is fatal, the switch staying armed.

use super::rest::{CATEGORY, name, with_backoff};
use super::{DEAD_MAN_SWITCH_SECS, Rotation, Session, VENUE, open_session};
use crate::events::Attempt;
use crate::live_session::{
    SessionEnd, drain_commands_during_recovery, fatal, reject_command_during_recovery,
    retry_until_or_shutdown,
};
use crate::recovery::native::{Book, Recovery};
use futures_util::stream::FuturesUnordered;
use monte_execution::ExecutionError;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout, timeout_at};

/// How long a shutdown gives its websocket cancels before sweeping.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(2);

fn give_up(message: String) -> SessionEnd {
    fatal(ExecutionError::new(format!("{VENUE} {message}")))
}

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_dropped(VENUE, &reason);
        // What the new connection reports while this runs asks for another.
        self.orders.needs_recovery = None;
        self.rotation = Rotation::Waiting(Instant::now());
        self.reads = FuturesUnordered::new();
        self.finish_refresh().await;
        self.orders.clear_on_disconnect(self.now()).map_err(fatal)?;
        self.report(Ok(()))?;
        self.untimed.drain(&self.output);

        let (config, limit) = (self.config.clone(), self.timing.handshake);
        let opened = retry_until_or_shutdown(
            Instant::now() + self.limits.reconnect,
            Attempt::Reconnect(VENUE),
            &mut self.commands,
            &self.output,
            VENUE,
            async || open_session(config.clone(), limit).await,
        );
        let opened = opened.await.ok_or(SessionEnd::Shutdown)?;
        let (live, backlog) =
            opened.map_err(|error| give_up(format!("reconnect failed: {error}")))?;
        self.live = live;
        self.on_texts(backlog)?;
        self.reject_ready_commands()?;

        let deadline = Instant::now() + self.limits.settle;
        timeout_at(deadline, self.reconcile(deadline))
            .await
            .map_err(|_| give_up("recovery deadline exceeded".to_owned()))??;
        crate::events::connection_restored(VENUE);
        Ok(())
    }

    async fn reconcile(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        self.sweep(deadline).await.map_err(give_up)?;

        let mut recovery =
            Recovery::new(VENUE, deadline, self.config.dead_man_switch).map_err(fatal)?;

        recovery
            .run(
                self,
                |s| &s.orders.ledger,
                async |s| s.read_orders(deadline).await,
                Self::read_account,
                Self::wait_poll,
                fatal,
            )
            .await?;

        if self.config.dead_man_switch {
            let rest = self.rest.clone();
            let arm = async || rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS).await;
            let armed = with_backoff(deadline, true, arm).await;
            armed.map_err(|error| give_up(format!("dead-man switch: {}", error.text)))?;
            recovery.armed().map_err(fatal)?;
        }
        self.reject_ready_commands()?;
        recovery.drained().map_err(fatal)
    }

    fn reject_ready_commands(&mut self) -> Result<(), SessionEnd> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
            return Err(SessionEnd::Shutdown);
        }
        Ok(())
    }

    /// Wait between recovery reads, still reading the websocket.
    async fn wait_poll(&mut self) -> Result<(), SessionEnd> {
        let wake = sleep(self.limits.poll);
        tokio::pin!(wake);
        loop {
            tokio::select! {
                biased;
                _ = &mut wake => return Ok(()),
                command = self.commands.recv() => {
                    let command = command.ok_or(SessionEnd::Shutdown)?;
                    reject_command_during_recovery(command, &self.output, VENUE);
                }
                text = self.live.next() => self.on_live(text)?,
            }
        }
    }

    /// Cancel every order resting on the contract over REST and confirm Bitget
    /// lists none; `Err` if some remain at `deadline`.
    pub(super) async fn sweep(&self, deadline: Instant) -> Result<(), String> {
        let symbol = &self.orders.units.symbol;
        let all = async || self.rest.cancel_symbol_orders(symbol).await;
        match with_backoff(deadline, false, all).await {
            Ok(refused) if refused.is_empty() => {}
            Ok(refused) => crate::events::order_cancel_failed(
                Some(VENUE),
                None,
                format_args!("refused {refused:?}"),
            ),
            Err(error) => crate::events::order_cancel_failed(Some(VENUE), None, &error.text),
        }
        loop {
            let list = async || self.rest.open_orders(CATEGORY, Some(symbol)).await;
            let problem = match with_backoff(deadline, false, list).await {
                Ok(open) if open.is_empty() => return Ok(()),
                Ok(open) => match self.rest.cancel_orders(&open, deadline).await {
                    Ok(()) => format!("{} orders rested", open.len()),
                    Err(error) => error,
                },
                Err(error) => error.text,
            };
            if Instant::now() >= deadline {
                return Err(problem);
            }
            crate::events::order_cancel_failed(Some(VENUE), None, &problem);
            sleep(self.limits.poll).await;
        }
    }

    async fn read_orders(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        self.reject_ready_commands()?;
        let mut still_open = Vec::new();
        let open = self.orders.open_orders().map(|(cloid, _)| cloid.clone());
        for client_oid in open.collect::<Vec<_>>() {
            let read = self.rest.read_order(&client_oid).await;
            let open = self.orders.on_read(&client_oid, &read, true, self.now());
            let open = self.report(open)?;
            match read {
                Ok((info, _)) if open => {
                    still_open.extend(info.iter().map(|row| name(CATEGORY, row)));
                }
                Ok(_) => {}
                Err(error) => {
                    crate::events::connection_recovery_failed(VENUE, "order query", &error)
                }
            }
        }
        if !still_open.is_empty()
            && let Err(error) = self.rest.cancel_orders(&still_open, deadline).await
        {
            crate::events::connection_recovery_failed(VENUE, "cancel", &error);
        }
        Ok(())
    }

    async fn read_account(&mut self, recovery: &mut Recovery) -> Result<bool, SessionEnd> {
        let units = self.orders.units.clone();
        let deadline = recovery.deadline();
        self.reject_ready_commands()?;
        let book = Book::after_sweep(
            VENUE,
            self.orders.has_open_orders(),
            self.rest
                .open_orders(CATEGORY, Some(&units.symbol))
                .await
                .map_err(|error| error.text),
            async |open| self.rest.cancel_orders(&open, deadline).await,
        )
        .await;
        let read = self.rest.position_steps(&units).await;
        let late = Instant::now() + self.limits.poll >= deadline;
        let expected = self.orders.position_steps;
        let text = |steps| units.steps_to_base(steps).to_string();
        recovery
            .position(book, read, expected, late, text)
            .map_err(fatal)
    }

    pub(super) async fn cancel_at_shutdown(&mut self) {
        let _ = timeout(SHUTDOWN_WAIT, async {
            for frame in self.orders.cancel_all_frames(self.now()) {
                self.send(frame).await?;
            }
            while self.orders.has_open_orders() {
                let text = self.live.next().await;
                self.on_live(text)?;
            }
            Ok::<_, SessionEnd>(())
        })
        .await;
    }
}
