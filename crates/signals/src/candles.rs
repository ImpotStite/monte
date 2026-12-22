use super::{BuildError, SignalGraph, SignalNotification, SignalUpdate};
use monte_core::{Candle, InstrumentId};

impl SignalGraph {
    /// Extension signals can subscribe to candles under any registered name.
    pub fn validate_tick_inputs(&self) -> Result<(), BuildError> {
        if let Some(&index) = self.candle_subscribers.first() {
            return Err(BuildError::InvalidField {
                signal: Some(self.order[index].clone()),
                field: "subscription".to_owned(),
                message: "candle subscriptions require historical candle replay".to_owned(),
            });
        }
        Ok(())
    }

    /// A candle and its clock pulse share a packet. Propagate both resets
    /// together so Hold cannot see the new PreviousPacket with the old pulse,
    /// and clock cleanup cannot overwrite the previous row's captured values.
    pub fn on_after_candle(&mut self) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.finish_packet(true, &mut notifications);
        notifications
    }

    /// A single historical series cannot supply tick callbacks, other
    /// instruments or clocks between closes. Reject them before the first row.
    pub fn validate_candle_inputs(
        &self,
        instrument: &InstrumentId,
        interval_ns: u64,
    ) -> Result<(), BuildError> {
        for signal in &self.signals {
            if !signal.book_update_subscriptions().is_empty()
                || !signal.trade_update_subscriptions().is_empty()
                || !signal.market_data_update_subscriptions().is_empty()
                || !signal.scalar_update_subscriptions().is_empty()
                || !signal.own_resting_order_subscriptions().is_empty()
                || signal
                    .candle_instrument()
                    .is_some_and(|id| id != instrument)
                || signal
                    .time_clock_interval_ns()
                    .is_some_and(|ns| ns != interval_ns)
            {
                return Err(BuildError::InvalidField {
                    signal: Some(signal.id().clone()),
                    field: "subscription".to_owned(),
                    message: format!("unavailable from {instrument} candles at {interval_ns} ns"),
                });
            }
        }
        Ok(())
    }

    /// Publish every field together, before propagating dependencies.
    pub fn on_candle(
        &mut self,
        instrument: &InstrumentId,
        candle: &Candle,
    ) -> Vec<SignalNotification> {
        self.process_subscriber_callbacks(
            |graph| &graph.candle_subscribers,
            |signal, ctx| {
                if signal.candle_instrument() == Some(instrument) {
                    signal.on_candle(ctx, candle)
                } else {
                    SignalUpdate::none()
                }
            },
        )
    }
}
