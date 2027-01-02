//! Phoenix owns sequence and transaction attribution. The shared manager
//! verifies the orders outstanding at disconnect against published events,
//! the surviving book and an independent trader account read.
use super::super::{
    adapter::{Cancel, State},
    reconcile::{fetch_snapshot, subaccount},
    wire::{SubaccountSnapshot, parse_u64},
};
use super::*;
use crate::events::Attempt;
use crate::live_session::{drain_commands_during_recovery, next_ready_text, wait_poll_commands};
use crate::recovery::{
    Exposure,
    native::{Book, Recovery},
};

/// During settlement keep the same read in flight while rejecting new
/// commands. Dropping a read leaves unresolved signatures in the tracker.
pub(super) async fn read<T>(
    deadline: Option<Instant>,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
    request: impl Future<Output = T>,
) -> Result<T, SessionEnd> {
    let Some(deadline) = deadline else {
        return Ok(request.await);
    };
    tokio::select! {
        biased;
        result = wait_poll_commands(deadline.saturating_duration_since(Instant::now()), commands, output, VENUE) => {
            match result {
                Err(_) => Err(SessionEnd::Shutdown),
                Ok(()) => Err(disconnected("Phoenix recovery read timed out".into())),
            }
        }
        value = request => Ok(value),
    }
}

impl Tracker {
    fn exposure(&self) -> Result<Exposure, ExecutionError> {
        let mut exposure = Exposure::default();
        for (id, order) in &self.orders {
            if order.state != State::Done {
                let mut claim = order.ledger.tracked(self.rules.quantity(1));
                claim.cancel_pending = order.cancel != Cancel::None;
                exposure.track(id, claim)?;
            }
        }
        Ok(exposure)
    }

    fn recovery_book(&self) -> Result<Book, ExecutionError> {
        let mut book = Book::default();
        if self.pending_placements() != 0 {
            book.pending();
        }
        for (id, order) in &self.orders {
            match order.state {
                State::Done => continue,
                State::Placing => book.pending(),
                State::Resting(_) => {
                    if order.cancel != Cancel::None {
                        book.pending();
                    }
                    book.resting(
                        id,
                        order.ledger.venue().map(|venue| venue.as_str()),
                        order.ledger.side,
                        order.ledger.quantity,
                        order.ledger.fills.executed(),
                        order.ledger.ioc,
                    )?;
                }
            }
        }
        Ok(book)
    }

    fn account_position(&self, sub: &SubaccountSnapshot) -> Result<i128, String> {
        let symbol = &self.rules.symbol;
        let mut seen = std::collections::HashSet::new();
        for row in sub.orders_in(symbol) {
            let seq = parse_u64(&row.order_sequence_number, "orderSequenceNumber")?;
            let remaining = parse_u64(&row.size_remaining_lots, "sizeRemainingLots")?;
            if !seen.insert(seq)
                || self
                    .by_seq
                    .get(&seq)
                    .is_none_or(|id| self.orders[id].unfilled() != remaining)
            {
                return Err("Phoenix REST book disagrees with traderState".into());
            }
        }
        let actual = sub.position_lots(symbol)?;
        if seen.len() != self.by_seq.len() || actual != self.venue_position {
            return Err("Phoenix REST account disagrees with traderState".into());
        }
        Ok(actual.into())
    }
}

fn interrupt(end: SessionEnd) -> Interrupt {
    match end {
        SessionEnd::Fatal { error, .. } => Interrupt::Failed(error),
        SessionEnd::Disconnected(reason) => Interrupt::Lost(reason),
        SessionEnd::Shutdown => Interrupt::Shutdown,
    }
}

impl Session {
    pub(super) async fn reconnect(&mut self) -> Result<(), Interrupt> {
        let deadline = Instant::now() + self.limits.reconnect;
        let ws_url = self.ws_url.clone();
        let authority = self.authority.clone();
        let index = self.trader_pda_index;
        let seen = self.tracker.cursor();
        let opened = retry_until_or_shutdown(
            deadline,
            Attempt::Reconnect("Phoenix"),
            &mut self.commands,
            &self.output,
            VENUE,
            async || {
                let (socket, snapshot) = open_socket(&ws_url, &authority, index).await?;
                // A new subscription's sequence starts over, so only the slot
                // and its index say whether its snapshot is older than what
                // was applied.
                if snapshot.cursor() < seen {
                    return Err(format!(
                        "the Phoenix snapshot is at slot (and index) {:?}, behind {seen:?} \
                         already applied",
                        snapshot.cursor()
                    ));
                }
                Ok((socket, snapshot))
            },
        )
        .await
        .ok_or(Interrupt::Shutdown)?;
        let (socket, snapshot) = opened.map_err(Interrupt::Lost)?;
        self.socket = Some(socket);
        self.verify_reconnect(&snapshot).await
    }

    async fn drain_reports(&mut self, deadline: Instant) -> Result<(), Interrupt> {
        let lost = || Interrupt::Lost("Phoenix recovery socket closed".into());
        while let Some(text) =
            next_ready_text(self.socket.as_mut().ok_or_else(lost)?, VENUE, deadline).await?
        {
            self.on_frame(&text).await.map_err(interrupt)?;
        }
        Ok(())
    }

    async fn verify_reconnect(&mut self, snapshot: &TraderStateMessage) -> Result<(), Interrupt> {
        let deadline = Instant::now() + self.limits.settle;
        let mut recovery = Recovery::new(VENUE, deadline, false).map_err(Interrupt::Failed)?;
        recovery.watch(
            &mut self.output,
            self.tracker.exposure().map_err(Interrupt::Failed)?,
        );
        self.tracker.sequence = None;
        self.apply(snapshot).map_err(interrupt)?;
        loop {
            if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
                return Err(Interrupt::Shutdown);
            }
            self.drain_reports(deadline).await?;
            tokio::time::timeout_at(deadline, self.poll(Some(deadline)))
                .await
                .map_err(|_| Interrupt::Lost("Phoenix recovery poll timed out".into()))?
                .map_err(interrupt)?;
            let account = read(
                Some(deadline),
                &mut self.commands,
                &self.output,
                fetch_snapshot(
                    &self.http,
                    &self.rest_url,
                    &self.authority,
                    self.trader_pda_index,
                ),
            )
            .await
            .map_err(interrupt)?;
            // A fill can arrive while the REST replica is answering.
            // Compare that reply to the latest projection before resuming.
            self.drain_reports(deadline).await?;
            let read = account.and_then(|state| {
                self.tracker
                    .account_position(subaccount(&state, self.tracker.subaccount)?)
            });
            if recovery
                .position(
                    self.tracker.recovery_book().map_err(Interrupt::Failed)?,
                    read,
                    self.tracker.expected_position.into(),
                    Instant::now() >= deadline,
                    |lots| lots.to_string(),
                )
                .map_err(Interrupt::Failed)?
            {
                if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
                    return Err(Interrupt::Shutdown);
                }
                return recovery.drained().map_err(Interrupt::Failed);
            }
            wait_poll_commands(
                self.limits
                    .poll
                    .min(deadline.saturating_duration_since(Instant::now())),
                &mut self.commands,
                &self.output,
                VENUE,
            )
            .await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stalled_recovery_read_observes_shutdown_and_settlement_deadline() {
        let (output, _) = WorkerOutput::capture_events();
        let (tx, mut commands) = mpsc::channel(1);
        let stalled = std::future::pending::<()>;
        let deadline = Instant::now() + Duration::from_millis(20);
        assert!(
            matches!(read(Some(deadline), &mut commands, &output, stalled()).await,
            Err(SessionEnd::Disconnected(error)) if error.contains("timed out"))
        );
        drop(tx);
        let deadline = Instant::now() + Duration::from_secs(1);
        assert!(matches!(
            read(Some(deadline), &mut commands, &output, stalled()).await,
            Err(SessionEnd::Shutdown)
        ));
    }
}
