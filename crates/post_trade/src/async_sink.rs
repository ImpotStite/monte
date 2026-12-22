use crate::{BboRecord, FillRecord, PostTradeRecord, PostTradeSink};
use monte_core::ResponseLifecycleTimestamps;
use monte_execution::OrderEvent;
use std::convert::Infallible;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::thread::{self, JoinHandle};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AsyncPostTradeMetrics {
    pub enqueued: u64,
    pub dropped_full: u64,
    pub dropped_disconnected: u64,
    pub write_errors: u64,
}

#[derive(Default)]
struct AsyncPostTradeCounters {
    enqueued: AtomicU64,
    dropped_full: AtomicU64,
    dropped_disconnected: AtomicU64,
    write_errors: AtomicU64,
}

pub struct AsyncPostTradeSink<S> {
    sender: Option<SyncSender<PostTradeWriteCommand>>,
    worker: Option<JoinHandle<()>>,
    counters: Arc<AsyncPostTradeCounters>,
    _sink: std::marker::PhantomData<S>,
}

impl<S> AsyncPostTradeSink<S>
where
    S: PostTradeSink + Send + 'static,
    S::Error: fmt::Debug,
{
    pub fn new(sink: S, capacity: usize) -> Self {
        Self::try_new(sink, capacity).expect("failed to spawn post-trade writer thread")
    }

    pub fn try_new(sink: S, capacity: usize) -> io::Result<Self> {
        let (sender, receiver) = sync_channel(capacity);
        let counters = Arc::new(AsyncPostTradeCounters::default());
        let worker_counters = Arc::clone(&counters);
        let worker = thread::Builder::new()
            .name("post-trade-writer".to_owned())
            .spawn(move || run_writer(sink, receiver, worker_counters))?;
        Ok(Self {
            sender: Some(sender),
            worker: Some(worker),
            counters,
            _sink: std::marker::PhantomData,
        })
    }

    /// Drops and counts every record, with no writer thread.
    pub fn disconnected() -> Self {
        Self {
            sender: None,
            worker: None,
            counters: Arc::default(),
            _sink: std::marker::PhantomData,
        }
    }

    pub fn metrics(&self) -> AsyncPostTradeMetrics {
        AsyncPostTradeMetrics {
            enqueued: self.counters.enqueued.load(Ordering::Relaxed),
            dropped_full: self.counters.dropped_full.load(Ordering::Relaxed),
            dropped_disconnected: self.counters.dropped_disconnected.load(Ordering::Relaxed),
            write_errors: self.counters.write_errors.load(Ordering::Relaxed),
        }
    }

    fn enqueue(&mut self, command: PostTradeWriteCommand) {
        let Some(sender) = self.sender.as_ref() else {
            self.counters
                .dropped_disconnected
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        match sender.try_send(command) {
            Ok(()) => {
                self.counters.enqueued.fetch_add(1, Ordering::Relaxed);
            }
            Err(TrySendError::Full(_)) => {
                self.counters.dropped_full.fetch_add(1, Ordering::Relaxed);
            }
            Err(TrySendError::Disconnected(_)) => {
                self.counters
                    .dropped_disconnected
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl<S> PostTradeSink for AsyncPostTradeSink<S>
where
    S: PostTradeSink + Send + 'static,
    S::Error: fmt::Debug,
{
    type Error = Infallible;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        self.enqueue(PostTradeWriteCommand::Record(record));
        Ok(())
    }

    fn write_order_response(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
    ) -> Result<(), Self::Error> {
        self.enqueue(PostTradeWriteCommand::OrderResponse {
            event: event.clone(),
            fill_record: fill_record.cloned(),
            prod_strategy_id,
            bbo: None,
            timing: ResponseLifecycleTimestamps::default(),
        });
        Ok(())
    }

    fn write_order_response_with_bbo(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
    ) -> Result<(), Self::Error> {
        self.enqueue(PostTradeWriteCommand::OrderResponse {
            event: event.clone(),
            fill_record: fill_record.cloned(),
            prod_strategy_id,
            bbo,
            timing: ResponseLifecycleTimestamps::default(),
        });
        Ok(())
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        self.enqueue(PostTradeWriteCommand::OrderResponse {
            event: event.clone(),
            fill_record: fill_record.cloned(),
            prod_strategy_id,
            bbo,
            timing,
        });
        Ok(())
    }
}

impl<S> Drop for AsyncPostTradeSink<S> {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

enum PostTradeWriteCommand {
    Record(PostTradeRecord),
    OrderResponse {
        event: OrderEvent,
        fill_record: Option<FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
}

fn run_writer<S>(
    mut sink: S,
    receiver: Receiver<PostTradeWriteCommand>,
    counters: Arc<AsyncPostTradeCounters>,
) where
    S: PostTradeSink,
    S::Error: fmt::Debug,
{
    for command in receiver {
        let result = match command {
            PostTradeWriteCommand::Record(record) => sink.write_record(record),
            PostTradeWriteCommand::OrderResponse {
                event,
                fill_record,
                prod_strategy_id,
                bbo,
                timing,
            } => sink.write_order_response_with_timing(
                &event,
                fill_record.as_ref(),
                prod_strategy_id,
                bbo,
                timing,
            ),
        };
        if let Err(error) = result {
            counters.write_errors.fetch_add(1, Ordering::Relaxed);
            eprintln!("post-trade writer failed: {error:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ActionRecord, ActionTriggerType, ActionType, BboRecord, RecordStrategyMode};
    use monte_core::{
        ActionLifecycleTimestamps, ActorId, InstrumentId, InternalOrderId, OrderType, Side,
        SignalId, StrategyId, TimeInForce,
    };
    use std::sync::{Arc, Condvar, Mutex};

    #[test]
    fn async_sink_enqueues_without_writing_on_caller_thread() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let sink = RecordingSink {
            records: Arc::clone(&records),
        };
        let mut async_sink = AsyncPostTradeSink::new(sink, 8);

        async_sink
            .write_action(ActionRecord {
                timestamp: 100,
                lifecycle_timestamps: ActionLifecycleTimestamps::default(),
                strategy_id: StrategyId::from("Strategy:s"),
                prod_strategy_id: 42,
                actor_id: ActorId::from("Quoter:q"),
                actor_type: "Quoter".to_owned(),
                strategy_mode: RecordStrategyMode::Normal,
                action_type: ActionType::Submit,
                trigger_type: ActionTriggerType::MarketData,
                market_data_trigger: None,
                internal_order_id: Some(InternalOrderId::from("Strategy:s|Quoter:q|buy|1")),
                venue_order_id: None,
                parent_internal_order_id: None,
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: Some(99.98),
                quantity: Some(1000.0),
                order_type: Some(OrderType::Limit),
                time_in_force: Some(TimeInForce::Gtc),
                post_only: Some(false),
                position_instr: 0.0,
                fair_value_signal_id: SignalId::from("Midpoint:fair"),
                fair_value: 100.0,
                fair_value_is_valid: true,
                bbo: BboRecord {
                    best_bid_price: Some(99.0),
                    best_bid_quantity: Some(10.0),
                    best_ask_price: Some(101.0),
                    best_ask_quantity: Some(20.0),
                },
                top_level_signals: Vec::new(),
            })
            .unwrap();

        assert_eq!(async_sink.metrics().enqueued, 1);
        drop(async_sink);
        assert_eq!(records.lock().unwrap().len(), 1);
    }

    #[test]
    fn async_sink_drops_when_queue_is_full() {
        let gate = Arc::new(BlockingGate::default());
        let mut async_sink = AsyncPostTradeSink::new(
            BlockingSink {
                gate: Arc::clone(&gate),
            },
            1,
        );
        async_sink
            .write_record(PostTradeRecord::Action(action()))
            .unwrap();
        gate.wait_until_blocked();
        async_sink
            .write_record(PostTradeRecord::Action(action()))
            .unwrap();
        async_sink
            .write_record(PostTradeRecord::Action(action()))
            .unwrap();

        let metrics = async_sink.metrics();
        assert_eq!(metrics.enqueued, 2);
        assert_eq!(metrics.dropped_full, 1);
        gate.release();
    }

    struct RecordingSink {
        records: Arc<Mutex<Vec<PostTradeRecord>>>,
    }

    impl PostTradeSink for RecordingSink {
        type Error = Infallible;

        fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
            self.records.lock().unwrap().push(record);
            Ok(())
        }
    }

    #[derive(Default)]
    struct BlockingGate {
        state: Mutex<BlockingState>,
        condition: Condvar,
    }

    #[derive(Default)]
    struct BlockingState {
        blocked: bool,
        released: bool,
    }

    impl BlockingGate {
        fn wait_until_blocked(&self) {
            let mut state = self.state.lock().unwrap();
            while !state.blocked {
                state = self.condition.wait(state).unwrap();
            }
        }

        fn release(&self) {
            let mut state = self.state.lock().unwrap();
            state.released = true;
            self.condition.notify_all();
        }
    }

    struct BlockingSink {
        gate: Arc<BlockingGate>,
    }

    impl PostTradeSink for BlockingSink {
        type Error = Infallible;

        fn write_record(&mut self, _record: PostTradeRecord) -> Result<(), Self::Error> {
            let mut state = self.gate.state.lock().unwrap();
            state.blocked = true;
            self.gate.condition.notify_all();
            while !state.released {
                state = self.gate.condition.wait(state).unwrap();
            }
            Ok(())
        }
    }

    fn action() -> ActionRecord {
        ActionRecord {
            timestamp: 100,
            lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            strategy_id: StrategyId::from("Strategy:s"),
            prod_strategy_id: 42,
            actor_id: ActorId::from("Quoter:q"),
            actor_type: "Quoter".to_owned(),
            strategy_mode: RecordStrategyMode::Normal,
            action_type: ActionType::Submit,
            trigger_type: ActionTriggerType::MarketData,
            market_data_trigger: None,
            internal_order_id: Some(InternalOrderId::from("Strategy:s|Quoter:q|buy|1")),
            venue_order_id: None,
            parent_internal_order_id: None,
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            price: Some(99.98),
            quantity: Some(1000.0),
            order_type: Some(OrderType::Limit),
            time_in_force: Some(TimeInForce::Gtc),
            post_only: Some(false),
            position_instr: 0.0,
            fair_value_signal_id: SignalId::from("Midpoint:fair"),
            fair_value: 100.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: Some(99.0),
                best_bid_quantity: Some(10.0),
                best_ask_price: Some(101.0),
                best_ask_quantity: Some(20.0),
            },
            top_level_signals: Vec::new(),
        }
    }
}
