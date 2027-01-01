mod async_sink;
mod csv;
mod csv_writer;
mod simulation_csv;

pub use async_sink::{AsyncPostTradeMetrics, AsyncPostTradeSink};
pub use csv::{
    CsvPostTradeWriter, PostTradeLogWriter, PostTradeResponseRecord, write_post_trade_csv_logs,
};
pub use csv_writer::{CsvFile, CsvRow, write_csv_field};
pub use simulation_csv::SimulationCsvWriter;

use monte_actors::StrategyMode;
use monte_core::{
    ActionLifecycleTimestamps, ActorId, BookEvent, InstrumentId, InternalOrderId, OrderType,
    ResponseLifecycleTimestamps, Side, SignalId, StrategyId, TimeInForce, Timestamp, VenueOrderId,
};
use monte_execution::{FillLiquidity, LiveOrder, OrderEvent, OrderRequest};
use monte_signals::SignalSnapshot;
use serde::{Deserialize, Serialize};
use std::io::{self, Write};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordStrategyMode {
    Normal,
    ReducePosition,
    NormalPaused,
    ReducePositionPaused,
    NormalOutsideTradingHours,
    ReducePositionOutsideTradingHours,
    Stopped,
}

impl RecordStrategyMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::ReducePosition => "reduce_position",
            Self::NormalPaused => "normal_paused",
            Self::ReducePositionPaused => "reduce_position_paused",
            Self::NormalOutsideTradingHours => "normal_outside_trading_hours",
            Self::ReducePositionOutsideTradingHours => "reduce_position_outside_trading_hours",
            Self::Stopped => "stopped",
        }
    }
}

impl From<StrategyMode> for RecordStrategyMode {
    fn from(mode: StrategyMode) -> Self {
        match mode {
            StrategyMode::Normal => Self::Normal,
            StrategyMode::ReducePosition => Self::ReducePosition,
            StrategyMode::NormalPaused => Self::NormalPaused,
            StrategyMode::ReducePositionPaused => Self::ReducePositionPaused,
            StrategyMode::NormalOutsideTradingHours => Self::NormalOutsideTradingHours,
            StrategyMode::ReducePositionOutsideTradingHours => {
                Self::ReducePositionOutsideTradingHours
            }
            StrategyMode::Stopped => Self::Stopped,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionType {
    Submit,
    Cancel,
    IocSubmit,
    Modify,
}

impl ActionType {
    /// Returns `(submits, cancels)` represented by this action.
    /// A modify cancels its parent and submits a new order.
    pub const fn submit_and_cancel_counts(self) -> (usize, usize) {
        match self {
            Self::Submit | Self::IocSubmit => (1, 0),
            Self::Cancel => (0, 1),
            Self::Modify => (1, 1),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionTriggerType {
    MarketData,
    EndOfPacket,
    TimeClock,
    ManualControl,
    Shutdown,
    /// Live only: a feed's data arrived too old to price against, so every
    /// open order was cancelled.
    StaleFeed,
    /// A feed's book crossed (best bid above best ask), so every open order
    /// was cancelled.
    CrossedBook,
    /// A feed whose book the strategy needs lost it after having one, as
    /// after an empty snapshot, so every open order was cancelled.
    UnseededFeed,
    /// Live only: a feed lost messages on the way here, so its book may be
    /// wrong and every open order was cancelled.
    FeedGap,
    /// A paused strategy's PnL marks stayed valid for the resume delay, so it
    /// resumed at that deadline with nothing else to run a cycle.
    PnlMarkResume,
    Funding,
    /// Simulation only: a Pendle yield token paid interest or a Pendle
    /// instrument matured.
    Yield,
    /// The strategy's trading hours opened or closed, so it ran a cycle at
    /// that boundary with nothing else to run one.
    TradingHours,
    /// Live only: a feed's hold for lost messages ran out, so the strategy
    /// priced again with nothing else to run a cycle.
    FeedHoldReleased,
    /// Live only: a rate-limit backoff wait ended, so the strategy priced
    /// again, or sent the cancels it held back, with nothing else to run a
    /// cycle.
    RateLimitBackoff,
    /// A submit-reject side block ended, so the strategy priced again with
    /// nothing else to run a cycle.
    SubmitRejectCooldown,
    Accepted,
    Rejected,
    CancelAccepted,
    CancelRejected,
    Fill,
    /// Live only: the venue cancelled a trade it had reported as a fill.
    FillReversed,
    Expired,
}

impl ActionTriggerType {
    pub fn from_order_event(event: &OrderEvent) -> Self {
        match event {
            OrderEvent::Accepted { .. } => Self::Accepted,
            OrderEvent::Rejected { .. } => Self::Rejected,
            OrderEvent::CancelAccepted { .. } => Self::CancelAccepted,
            OrderEvent::CancelRejected { .. } => Self::CancelRejected,
            OrderEvent::GroupFill { .. } | OrderEvent::Filled { .. } => Self::Fill,
            OrderEvent::FillReversed { .. } => Self::FillReversed,
            OrderEvent::Expired { .. } => Self::Expired,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BboRecord {
    pub best_bid_price: Option<f64>,
    pub best_bid_quantity: Option<f64>,
    pub best_ask_price: Option<f64>,
    pub best_ask_quantity: Option<f64>,
}

impl BboRecord {
    pub fn from_book(book: &BookEvent) -> Self {
        let best_bid = book.best_bid();
        let best_ask = book.best_ask();
        Self {
            best_bid_price: best_bid.map(|level| level.price),
            best_bid_quantity: best_bid.map(|level| level.quantity),
            best_ask_price: best_ask.map(|level| level.price),
            best_ask_quantity: best_ask.map(|level| level.quantity),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SignalRecord {
    pub signal_id: SignalId,
    pub value: f64,
    pub is_valid: bool,
}

impl SignalRecord {
    pub fn from_snapshot(signal_id: impl Into<SignalId>, snapshot: &SignalSnapshot) -> Self {
        Self {
            signal_id: signal_id.into(),
            value: snapshot.value.as_f64().unwrap_or(0.0),
            is_valid: snapshot.is_valid,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DecisionContextRecord {
    pub strategy_id: StrategyId,
    pub prod_strategy_id: u64,
    pub actor_type: String,
    pub strategy_mode: RecordStrategyMode,
    pub position_instr: f64,
    pub fair_value_signal_id: SignalId,
    pub fair_value: f64,
    pub fair_value_is_valid: bool,
    pub bbo: BboRecord,
    pub top_level_signals: Vec<SignalRecord>,
}

impl DecisionContextRecord {
    /// `book` is `None` for a feed holding no levels, as after a lost diff's
    /// empty book snapshot: its cancels and fills still happen, so their
    /// records carry an empty BBO rather than being dropped.
    pub fn new(
        strategy_id: impl Into<StrategyId>,
        prod_strategy_id: u64,
        actor_type: impl Into<String>,
        strategy_mode: StrategyMode,
        position_instr: f64,
        fair_value_signal_id: impl Into<SignalId>,
        fair_value: &SignalSnapshot,
        book: Option<&BookEvent>,
    ) -> Self {
        Self {
            strategy_id: strategy_id.into(),
            prod_strategy_id,
            actor_type: actor_type.into(),
            strategy_mode: strategy_mode.into(),
            position_instr,
            fair_value_signal_id: fair_value_signal_id.into(),
            fair_value: fair_value.value.as_f64().unwrap_or(0.0),
            fair_value_is_valid: fair_value.is_valid,
            bbo: book.map(BboRecord::from_book).unwrap_or_default(),
            top_level_signals: Vec::new(),
        }
    }

    pub fn with_top_level_signals(mut self, top_level_signals: Vec<SignalRecord>) -> Self {
        self.top_level_signals = top_level_signals;
        self
    }
}

pub use monte_core::MarketDataTrigger;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionRecord {
    pub timestamp: Timestamp,
    #[serde(default)]
    pub lifecycle_timestamps: ActionLifecycleTimestamps,
    pub strategy_id: StrategyId,
    pub prod_strategy_id: u64,
    pub actor_id: ActorId,
    pub actor_type: String,
    pub strategy_mode: RecordStrategyMode,
    pub action_type: ActionType,
    pub trigger_type: ActionTriggerType,
    /// Envelope that drove this packet cycle, shared by all actions in the cycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_data_trigger: Option<std::sync::Arc<MarketDataTrigger>>,
    pub internal_order_id: Option<InternalOrderId>,
    pub venue_order_id: Option<VenueOrderId>,
    /// For a modify, the order it replaces; `internal_order_id` is the new order
    /// and `venue_order_id` the parent's.
    #[serde(default)]
    pub parent_internal_order_id: Option<InternalOrderId>,
    pub instrument: InstrumentId,
    pub side: Side,
    pub price: Option<f64>,
    pub quantity: Option<f64>,
    pub order_type: Option<OrderType>,
    pub time_in_force: Option<TimeInForce>,
    /// Requested on submit or replacement, or copied from the live order on cancel.
    #[serde(default)]
    pub post_only: Option<bool>,
    pub position_instr: f64,
    pub fair_value_signal_id: SignalId,
    pub fair_value: f64,
    pub fair_value_is_valid: bool,
    pub bbo: BboRecord,
    pub top_level_signals: Vec<SignalRecord>,
}

impl ActionRecord {
    pub fn from_order_request(request: &OrderRequest, context: DecisionContextRecord) -> Self {
        Self::from_order_request_with_live_order(request, context, None)
    }

    pub fn from_order_request_with_live_order(
        request: &OrderRequest,
        context: DecisionContextRecord,
        live_order: Option<&LiveOrder>,
    ) -> Self {
        Self::from_order_request_with_live_order_and_trigger(
            request,
            context,
            live_order,
            ActionTriggerType::MarketData,
        )
    }

    pub fn from_order_request_with_live_order_and_trigger(
        request: &OrderRequest,
        context: DecisionContextRecord,
        live_order: Option<&LiveOrder>,
        trigger_type: ActionTriggerType,
    ) -> Self {
        match request {
            OrderRequest::Submit(request) => Self {
                timestamp: request.timestamp,
                lifecycle_timestamps: ActionLifecycleTimestamps::default(),
                strategy_id: context.strategy_id,
                prod_strategy_id: context.prod_strategy_id,
                actor_id: request.actor_id.clone(),
                actor_type: context.actor_type,
                strategy_mode: context.strategy_mode,
                action_type: if request.time_in_force == TimeInForce::Ioc {
                    ActionType::IocSubmit
                } else {
                    ActionType::Submit
                },
                trigger_type,
                market_data_trigger: None,
                internal_order_id: Some(request.internal_order_id.clone()),
                venue_order_id: None,
                parent_internal_order_id: None,
                instrument: request.instrument.clone(),
                side: request.side,
                price: Some(request.price),
                quantity: Some(request.quantity),
                order_type: Some(request.order_type),
                time_in_force: Some(request.time_in_force),
                post_only: Some(request.post_only),
                position_instr: context.position_instr,
                fair_value_signal_id: context.fair_value_signal_id,
                fair_value: context.fair_value,
                fair_value_is_valid: context.fair_value_is_valid,
                bbo: context.bbo,
                top_level_signals: context.top_level_signals,
            },
            OrderRequest::Cancel(request) => {
                let order_price = live_order.map(|order| order.price);
                let order_quantity = live_order.map(|order| order.remaining_quantity);
                let order_type = live_order.map(|order| order.order_type);
                let time_in_force = live_order.map(|order| order.time_in_force);
                Self {
                    timestamp: request.timestamp,
                    lifecycle_timestamps: ActionLifecycleTimestamps::default(),
                    strategy_id: context.strategy_id,
                    prod_strategy_id: context.prod_strategy_id,
                    actor_id: request.actor_id.clone(),
                    actor_type: context.actor_type,
                    strategy_mode: context.strategy_mode,
                    action_type: ActionType::Cancel,
                    trigger_type,
                    market_data_trigger: None,
                    internal_order_id: Some(request.internal_order_id.clone()),
                    venue_order_id: request.venue_order_id.clone(),
                    parent_internal_order_id: None,
                    instrument: request.instrument.clone(),
                    side: request.side,
                    price: order_price,
                    quantity: order_quantity,
                    order_type,
                    time_in_force,
                    post_only: live_order.map(|order| order.post_only),
                    position_instr: context.position_instr,
                    fair_value_signal_id: context.fair_value_signal_id,
                    fair_value: context.fair_value,
                    fair_value_is_valid: context.fair_value_is_valid,
                    bbo: context.bbo,
                    top_level_signals: context.top_level_signals,
                }
            }
            OrderRequest::Replace(request) => Self {
                timestamp: request.submit.timestamp,
                lifecycle_timestamps: ActionLifecycleTimestamps::default(),
                strategy_id: context.strategy_id,
                prod_strategy_id: context.prod_strategy_id,
                actor_id: request.submit.actor_id.clone(),
                actor_type: context.actor_type,
                strategy_mode: context.strategy_mode,
                action_type: ActionType::Modify,
                trigger_type,
                market_data_trigger: None,
                internal_order_id: Some(request.submit.internal_order_id.clone()),
                venue_order_id: request.cancel.venue_order_id.clone(),
                parent_internal_order_id: Some(request.cancel.internal_order_id.clone()),
                instrument: request.submit.instrument.clone(),
                side: request.submit.side,
                price: Some(request.submit.price),
                quantity: Some(request.submit.quantity),
                order_type: Some(request.submit.order_type),
                time_in_force: Some(request.submit.time_in_force),
                post_only: Some(request.submit.post_only),
                position_instr: context.position_instr,
                fair_value_signal_id: context.fair_value_signal_id,
                fair_value: context.fair_value,
                fair_value_is_valid: context.fair_value_is_valid,
                bbo: context.bbo,
                top_level_signals: context.top_level_signals,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FillRecord {
    pub timestamp: Timestamp,
    #[serde(default)]
    pub response_lifecycle_timestamps: ResponseLifecycleTimestamps,
    pub strategy_id: StrategyId,
    pub prod_strategy_id: u64,
    pub actor_id: ActorId,
    pub actor_type: String,
    pub internal_order_id: InternalOrderId,
    /// The venue's id for the order, if it had given one by this fill.
    #[serde(default)]
    pub venue_order_id: Option<VenueOrderId>,
    /// The venue order is known but the individual modify is ambiguous.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_venue_order_id: Option<VenueOrderId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_members: Option<Box<[InternalOrderId]>>,
    /// The venue's own id for this fill, unique within the venue.
    pub fill_id: String,
    /// The transaction the fill happened in, on an on-chain venue. One
    /// transaction can carry several fills, so this does not identify one.
    pub transaction_hash: Option<String>,
    pub liquidity: FillLiquidity,
    /// Whether the fill reached us after we sent a cancel, or a modify, for
    /// its order. `None`, like the two below, in a log from an older build.
    #[serde(default)]
    pub while_canceling: Option<bool>,
    #[serde(default)]
    pub time_in_force: Option<TimeInForce>,
    #[serde(default)]
    pub post_only: Option<bool>,
    pub instrument: InstrumentId,
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
    pub remaining_quantity: f64,
    pub fee_quote: f64,
    pub position_instr_after_fill: f64,
    pub fair_value_signal_id: SignalId,
    pub fair_value: f64,
    pub fair_value_is_valid: bool,
    pub fill_edge_bps: Option<f64>,
    pub bbo: BboRecord,
    pub top_level_signals: Vec<SignalRecord>,
}

impl FillRecord {
    pub fn from_order_event(
        event: &OrderEvent,
        order: &LiveOrder,
        context: DecisionContextRecord,
    ) -> Option<Self> {
        let OrderEvent::Filled {
            timestamp,
            internal_order_id,
            fill_id,
            liquidity,
            side,
            price,
            quantity,
            fee_quote,
            transaction_hash,
            left_book: _,
        } = event
        else {
            return None;
        };

        Some(Self {
            timestamp: *timestamp,
            response_lifecycle_timestamps: ResponseLifecycleTimestamps::default(),
            strategy_id: context.strategy_id,
            prod_strategy_id: context.prod_strategy_id,
            actor_id: order.actor_id.clone(),
            actor_type: context.actor_type,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: order.venue_order_id.clone(),
            group_venue_order_id: order
                .group_members
                .as_ref()
                .and(order.venue_order_id.clone()),
            group_members: order.group_members.clone(),
            fill_id: fill_id.clone(),
            transaction_hash: transaction_hash.clone(),
            liquidity: *liquidity,
            while_canceling: Some(order.filled_while_canceling),
            time_in_force: Some(order.time_in_force),
            post_only: Some(order.post_only),
            instrument: order.instrument.clone(),
            side: *side,
            price: *price,
            quantity: *quantity,
            remaining_quantity: order.remaining_quantity,
            fee_quote: *fee_quote,
            position_instr_after_fill: context.position_instr,
            fair_value_signal_id: context.fair_value_signal_id,
            fair_value: context.fair_value,
            fair_value_is_valid: context.fair_value_is_valid,
            fill_edge_bps: fill_edge_bps(
                *side,
                context.fair_value,
                context.fair_value_is_valid,
                *price,
            ),
            bbo: context.bbo,
            top_level_signals: context.top_level_signals,
        })
    }
}

pub fn fill_edge_bps(
    side: Side,
    fair_value: f64,
    fair_value_is_valid: bool,
    fill_price: f64,
) -> Option<f64> {
    if !fair_value_is_valid || fair_value <= 0.0 || fill_price <= 0.0 {
        return None;
    }

    Some(match side {
        Side::Buy => (fair_value / fill_price - 1.0) * 10_000.0,
        Side::Sell => (fill_price / fair_value - 1.0) * 10_000.0,
    })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "record_type", content = "record", rename_all = "snake_case")]
pub enum PostTradeRecord {
    Action(ActionRecord),
    Fill(FillRecord),
}

pub trait PostTradeSink {
    type Error;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error>;

    fn write_action(&mut self, record: ActionRecord) -> Result<(), Self::Error> {
        self.write_record(PostTradeRecord::Action(record))
    }

    fn write_fill(&mut self, record: FillRecord) -> Result<(), Self::Error> {
        self.write_record(PostTradeRecord::Fill(record))
    }

    fn write_order_response(
        &mut self,
        _event: &OrderEvent,
        _fill_record: Option<&FillRecord>,
        _prod_strategy_id: u64,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn write_order_response_with_bbo(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        _bbo: Option<BboRecord>,
    ) -> Result<(), Self::Error> {
        self.write_order_response(event, fill_record, prod_strategy_id)
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        _timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        self.write_order_response_with_bbo(event, fill_record, prod_strategy_id, bbo)
    }
}

#[derive(Default)]
pub struct InMemoryPostTradeSink {
    records: Vec<PostTradeRecord>,
}

impl InMemoryPostTradeSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn records(&self) -> &[PostTradeRecord] {
        &self.records
    }

    pub fn into_records(self) -> Vec<PostTradeRecord> {
        self.records
    }
}

impl PostTradeSink for InMemoryPostTradeSink {
    type Error = std::convert::Infallible;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        self.records.push(record);
        Ok(())
    }
}

pub struct JsonlPostTradeWriter<W> {
    writer: W,
}

impl<W: Write> JsonlPostTradeWriter<W> {
    pub fn new(writer: W) -> Self {
        Self { writer }
    }

    pub fn into_inner(self) -> W {
        self.writer
    }
}

impl<W: Write> PostTradeSink for JsonlPostTradeWriter<W> {
    type Error = io::Error;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        serde_json::to_writer(&mut self.writer, &record)?;
        self.writer.write_all(b"\n")?;
        self.writer.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_actors::OrderIntent;
    use monte_core::{BookLevel, VenueOrderId};
    use monte_execution::OrderManager;
    use monte_signals::SignalValue;

    #[test]
    fn action_type_submit_and_cancel_counts() {
        assert_eq!(ActionType::Submit.submit_and_cancel_counts(), (1, 0));
        assert_eq!(ActionType::IocSubmit.submit_and_cancel_counts(), (1, 0));
        assert_eq!(ActionType::Cancel.submit_and_cancel_counts(), (0, 1));
        assert_eq!(ActionType::Modify.submit_and_cancel_counts(), (1, 1));
    }

    #[test]
    fn action_record_captures_submit_request_context() {
        let request = OrderRequest::Submit(monte_execution::SubmitOrderRequest {
            timestamp: 100,
            internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.98,
            quantity: 1000.0,
            post_only: false,
            reference_price: None,
        });
        let context = context();

        let record = ActionRecord::from_order_request(&request, context);

        assert_eq!(record.action_type, ActionType::Submit);
        assert_eq!(record.post_only, Some(false));
        let mut legacy = serde_json::to_value(&record).unwrap();
        assert_eq!(
            legacy.as_object_mut().unwrap().remove("post_only"),
            Some(false.into())
        );
        assert_eq!(
            serde_json::from_value::<ActionRecord>(legacy)
                .unwrap()
                .post_only,
            None
        );
        assert_eq!(record.trigger_type, ActionTriggerType::MarketData);
        assert_eq!(record.prod_strategy_id, 42);
        assert_eq!(record.price, Some(99.98));
        assert_eq!(record.quantity, Some(1000.0));
        assert_eq!(record.position_instr, 50.0);
        assert_eq!(record.fair_value, 100.0);
        assert_eq!(record.bbo.best_bid_price, Some(99.0));
        assert_eq!(record.bbo.best_ask_price, Some(101.0));
    }

    #[test]
    fn fill_record_captures_fill_context_and_edge() {
        let order = live_order(Side::Buy, 900.0);
        let event = OrderEvent::Filled {
            timestamp: 200,
            internal_order_id: order.internal_order_id.clone(),
            fill_id: "tx-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 99.0,
            quantity: 100.0,
            fee_quote: 0.10,
            transaction_hash: Some("0xabc".to_owned()),
            left_book: false,
        };

        let record = FillRecord::from_order_event(&event, &order, context()).unwrap();

        // The fill id names the fill; the hash names the transaction that
        // carried it, which may have carried other fills too.
        assert_eq!(record.fill_id, "tx-1");
        assert_eq!(record.transaction_hash.as_deref(), Some("0xabc"));
        assert_eq!(record.liquidity, FillLiquidity::Passive);
        assert_eq!(record.venue_order_id, Some("venue-1".into()));
        assert_eq!(record.while_canceling, Some(false));
        assert_eq!(record.time_in_force, Some(TimeInForce::Gtc));
        assert_eq!(record.post_only, Some(false));
        let mut legacy = serde_json::to_value(&record).unwrap();
        for field in [
            "venue_order_id",
            "while_canceling",
            "time_in_force",
            "post_only",
        ] {
            legacy.as_object_mut().unwrap().remove(field).unwrap();
        }
        let legacy: FillRecord = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy.while_canceling, None);
        assert_eq!(record.prod_strategy_id, 42);
        assert_eq!(record.remaining_quantity, 900.0);
        assert_eq!(record.position_instr_after_fill, 50.0);
        assert_close(
            record.fill_edge_bps.unwrap(),
            (100.0 / 99.0 - 1.0) * 10_000.0,
        );
    }

    #[test]
    fn cancel_action_record_captures_live_order_details() {
        let live_order = live_order(Side::Buy, 900.0);
        let request = OrderRequest::Cancel(monte_execution::CancelOrderRequest {
            timestamp: 300,
            internal_order_id: live_order.internal_order_id.clone(),
            venue_order_id: live_order.venue_order_id.clone(),
            actor_id: live_order.actor_id.clone(),
            instrument: live_order.instrument.clone(),
            side: live_order.side,
        });

        let record = ActionRecord::from_order_request_with_live_order(
            &request,
            context(),
            Some(&live_order),
        );

        assert_eq!(record.action_type, ActionType::Cancel);
        assert_eq!(record.post_only, Some(live_order.post_only));
        assert_eq!(record.trigger_type, ActionTriggerType::MarketData);
        assert_eq!(record.price, Some(99.0));
        assert_eq!(record.quantity, Some(900.0));
        assert_eq!(record.order_type, Some(OrderType::Limit));
        assert_eq!(record.time_in_force, Some(TimeInForce::Gtc));
    }

    #[test]
    fn modify_action_record_names_the_new_order_and_its_parent() {
        let live_order = live_order(Side::Buy, 900.0);
        let child = InternalOrderId::from("Strategy:s|Quoter:q|buy|2");
        let request = OrderRequest::Replace(monte_execution::ReplaceOrderRequest {
            cancel: monte_execution::CancelOrderRequest {
                timestamp: 320,
                internal_order_id: live_order.internal_order_id.clone(),
                venue_order_id: live_order.venue_order_id.clone(),
                actor_id: live_order.actor_id.clone(),
                instrument: live_order.instrument.clone(),
                side: live_order.side,
            },
            submit: monte_execution::SubmitOrderRequest {
                timestamp: 320,
                internal_order_id: child.clone(),
                actor_id: live_order.actor_id.clone(),
                instrument: live_order.instrument.clone(),
                side: live_order.side,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 98.75,
                quantity: 500.0,
                post_only: true,
                reference_price: None,
            },
        });

        let record = ActionRecord::from_order_request_with_live_order(
            &request,
            context(),
            Some(&live_order),
        );

        assert_eq!(record.action_type, ActionType::Modify);
        assert_eq!(record.post_only, Some(true));
        assert_eq!(record.trigger_type, ActionTriggerType::MarketData);
        assert_eq!(record.internal_order_id, Some(child));
        assert_eq!(
            record.parent_internal_order_id,
            Some(live_order.internal_order_id.clone())
        );
        assert_eq!(record.venue_order_id, live_order.venue_order_id);
        assert_eq!(record.price, Some(98.75));
        assert_eq!(record.quantity, Some(500.0));
        assert_eq!(record.order_type, Some(OrderType::Limit));
        assert_eq!(record.time_in_force, Some(TimeInForce::Gtc));
    }

    #[test]
    fn fill_edge_uses_sell_sign_convention() {
        assert_close(
            fill_edge_bps(Side::Sell, 100.0, true, 101.0).unwrap(),
            (101.0 / 100.0 - 1.0) * 10_000.0,
        );
        assert_eq!(fill_edge_bps(Side::Buy, 100.0, false, 99.0), None);
    }

    #[test]
    fn jsonl_writer_writes_one_serialized_record_per_line() {
        let action = ActionRecord::from_order_request(
            &OrderRequest::Cancel(monte_execution::CancelOrderRequest {
                timestamp: 300,
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
                venue_order_id: Some(monte_core::VenueOrderId::from("11560335")),
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }),
            context(),
        );
        let mut writer = JsonlPostTradeWriter::new(Vec::new());

        assert_eq!(action.post_only, None);
        writer.write_action(action).unwrap();
        let output = String::from_utf8(writer.into_inner()).unwrap();

        assert!(output.ends_with('\n'));
        assert!(output.contains("\"record_type\":\"action\""));
        assert!(output.contains("\"action_type\":\"cancel\""));
        assert!(output.contains("\"trigger_type\":\"market_data\""));
    }

    #[test]
    fn jsonl_writer_flushes_after_each_record() {
        let action = ActionRecord::from_order_request(
            &OrderRequest::Cancel(monte_execution::CancelOrderRequest {
                timestamp: 300,
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
                venue_order_id: Some(monte_core::VenueOrderId::from("11560335")),
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }),
            context(),
        );
        let mut writer = JsonlPostTradeWriter::new(FlushCountingWriter::default());

        writer.write_action(action).unwrap();
        let writer = writer.into_inner();

        assert_eq!(writer.flushes, 1);
        assert!(String::from_utf8(writer.bytes).unwrap().ends_with('\n'));
    }

    #[derive(Default)]
    struct FlushCountingWriter {
        bytes: Vec<u8>,
        flushes: usize,
    }

    impl std::io::Write for FlushCountingWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.bytes.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            self.flushes += 1;
            Ok(())
        }
    }

    fn context() -> DecisionContextRecord {
        DecisionContextRecord::new(
            "Strategy:s",
            42,
            "Quoter",
            StrategyMode::Normal,
            50.0,
            "Midpoint:fair",
            &SignalSnapshot {
                value: SignalValue::Number(100.0),
                is_valid: true,
            },
            Some(&BookEvent::new(
                "KURU1.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 2000.0)],
            )),
        )
        .with_top_level_signals(vec![SignalRecord {
            signal_id: SignalId::from("Midpoint:fair"),
            value: 100.0,
            is_valid: true,
        }])
    }

    fn live_order(side: Side, remaining_quantity: f64) -> LiveOrder {
        let mut manager = OrderManager::new("Strategy:s");
        let requests = manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side,
                    price: 99.0,
                    quantity: 1000.0,
                    post_only: false,
                }],
                100,
            )
            .unwrap();
        let internal_order_id = requests[0].internal_order_id().clone();
        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 101,
                internal_order_id: internal_order_id.clone(),
                venue_order_id: VenueOrderId::from("venue-1"),
                transaction_hash: None,
            })
            .unwrap();
        manager
            .apply_order_event(OrderEvent::Filled {
                timestamp: 200,
                internal_order_id: internal_order_id.clone(),
                fill_id: "prior-fill".to_owned(),
                liquidity: FillLiquidity::Unknown,
                side,
                price: 99.0,
                quantity: 1000.0 - remaining_quantity,
                fee_quote: 0.10,
                transaction_hash: None,
                left_book: false,
            })
            .unwrap();
        manager.live_order(&internal_order_id).unwrap().clone()
    }

    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-9,
            "expected {expected}, got {actual}"
        );
    }
}
