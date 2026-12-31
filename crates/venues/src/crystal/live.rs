//! Crystal order entry off the strategy thread, on the shared on-chain worker
//! (see [`crate::evm::live`]).

use super::{ChainTransport, CrystalExecutionVenue};
use crate::evm::gas_spent::GasSpent;
use crate::evm::live::{PolledVenue, spawn_live_venue};
use crate::evm::transport::SendWaker;
use crate::worker::{VenueEvent, WorkerVenue};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{ExecutionError, TimedActionLifecycle};

pub use crate::evm::live::LiveSettings as CrystalLiveSettings;

/// A Crystal venue whose RPC runs on its own thread.
pub type CrystalLiveVenue = WorkerVenue;

/// Start `venue` on a worker thread.
pub fn spawn_crystal_live_venue<T>(
    venue: CrystalExecutionVenue<T>,
    settings: CrystalLiveSettings,
) -> Result<CrystalLiveVenue, ExecutionError>
where
    T: ChainTransport + Send + 'static,
{
    spawn_live_venue("Crystal", "crystal-oe", venue, settings)
}

impl<T: ChainTransport> PolledVenue for CrystalExecutionVenue<T> {
    /// Every event is a receipt's, on its block's time.
    fn try_poll(&mut self) -> Result<Vec<VenueEvent>, ExecutionError> {
        Ok(CrystalExecutionVenue::try_poll(self)?
            .into_iter()
            .map(VenueEvent::venue)
            .collect())
    }

    fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
        CrystalExecutionVenue::take_action_timings(self)
    }

    fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
        self.transport_mut().take_answer_times()
    }

    fn has_left_book(&self, id: &InternalOrderId) -> bool {
        CrystalExecutionVenue::has_left_book(self, id)
    }

    fn behind(&self) -> bool {
        self.transport().behind()
    }

    fn poll_waiting(&self) -> bool {
        self.transport().poll_waiting()
    }

    fn on_send_done(&mut self, waker: SendWaker) {
        self.transport_mut().on_send_done(waker);
    }

    fn read_off_thread(&mut self) -> Result<(), ExecutionError> {
        self.transport_mut().read_off_thread()
    }

    fn gas_spent(&self) -> GasSpent {
        self.transport().gas_spent()
    }

    fn sweep_after_fatal(&mut self) -> Result<Option<usize>, ExecutionError> {
        CrystalExecutionVenue::sweep_after_fatal(self)
    }
}

#[cfg(test)]
mod tests;
