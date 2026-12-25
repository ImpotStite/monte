use monte_core::{InstrumentId, SignalId, Timestamp};
pub(crate) use monte_core::strategy_telemetry::{
    StrategyFeedSnapshot, StrategyOrderSnapshot, StrategyPositionSnapshot,
};
use monte_execution::{LiveOrder, OrderStatus};
use monte_signals::{SignalSnapshot, SignalValue};
use monte_strategy::{StrategyEngine, StrategyMetrics, StrategyMode};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;

use crate::markouts::{FillMarkouts, StrategyMarkoutSnapshot};

#[derive(Clone, Debug)]
pub(crate) struct StrategyStatusContext {
    pub(crate) strategy_id: String,
    pub(crate) prod_strategy_id: u64,
    pub(crate) session_id: String,
    pub(crate) status_subject: String,
    pub(crate) control_subject: String,
    /// One per venue, in config order.
    pub(crate) wallet_monitors: Vec<crate::wallet_telemetry::WalletMonitor>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct StrategyActionDiagnostics {
    pub(crate) submit_actions_sent: u64,
    pub(crate) cancel_actions_sent: u64,
    pub(crate) fills: u64,
    /// Orders the venue rejected, replacement orders included; refused
    /// cancels are not counted.
    pub(crate) rejects: u64,
    /// Cancels the venue refused, mostly orders that filled first. Cancels
    /// of a rolled-back cancel/replace batch are not counted.
    pub(crate) cancel_rejects: u64,
    /// Quote amount filled, `price * quantity` summed over every fill.
    pub(crate) fill_volume_quote: f64,
    /// MON this run's transactions have paid for gas, read from the venue
    /// when the status is built.
    pub(crate) gas_spent_mon: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct StrategyStatusSnapshot {
    pub(crate) schema_version: u64,
    pub(crate) message_type: String,
    pub(crate) strategy_id: String,
    pub(crate) prod_strategy_id: u64,
    pub(crate) session_id: String,
    pub(crate) status_subject: String,
    pub(crate) control_subject: String,
    pub(crate) timestamp_ns: Timestamp,
    pub(crate) sequence: u64,
    /// The first venue's wallet: what a viewer that knows one wallet shows.
    #[serde(default)]
    pub(crate) wallet: Option<crate::wallet_telemetry::WalletSnapshot>,
    /// Every venue's wallet, in config order.
    #[serde(default)]
    pub(crate) wallets: Vec<crate::wallet_telemetry::WalletSnapshot>,
    pub(crate) mode: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) active_holds: Vec<String>,
    pub(crate) positions: Vec<StrategyPositionSnapshot>,
    pub(crate) pnl: Option<f64>,
    pub(crate) high_water_mark: f64,
    pub(crate) drawdown: Option<f64>,
    pub(crate) drawdown_reduce: f64,
    pub(crate) drawdown_shutdown: f64,
    pub(crate) pnl_mark_valid: bool,
    pub(crate) fair_value: Option<f64>,
    pub(crate) submit_actions_sent: u64,
    pub(crate) cancel_actions_sent: u64,
    pub(crate) fills: u64,
    pub(crate) rejects: u64,
    #[serde(default)]
    pub(crate) cancel_rejects: u64,
    pub(crate) fill_volume_quote: f64,
    pub(crate) gas_spent_mon: f64,
    /// One per horizon in `MARKOUT_HORIZONS_SECONDS`, shortest first.
    #[serde(default)]
    pub(crate) markouts: Vec<StrategyMarkoutSnapshot>,
    /// What each instrument's positions and markouts are marked to.
    #[serde(default)]
    pub(crate) pnl_mark_signals: BTreeMap<InstrumentId, SignalId>,
    /// False while a feed is still waiting for its first snapshot, which is
    /// also why the strategy is submitting nothing.
    pub(crate) feeds_valid: bool,
    pub(crate) feeds: Vec<StrategyFeedSnapshot>,
    pub(crate) actors: Vec<StrategyActorSnapshot>,
    pub(crate) active_orders: Vec<StrategyOrderSnapshot>,
    #[serde(default)]
    pub(crate) recently_filled_orders: Vec<StrategyOrderSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct StrategyActorSnapshot {
    pub(crate) actor_id: String,
    pub(crate) actor_type: String,
    pub(crate) instrument: String,
    pub(crate) valuation: String,
    pub(crate) fair_value: Option<JsonValue>,
    pub(crate) fair_value_number: Option<f64>,
    pub(crate) fair_value_is_valid: bool,
}

pub(crate) fn build_status_snapshot(
    engine: &StrategyEngine,
    context: &StrategyStatusContext,
    sequence: u64,
    timestamp_ns: Timestamp,
    last_metrics: Option<StrategyMetrics>,
    action_diagnostics: StrategyActionDiagnostics,
    markouts: &FillMarkouts,
) -> StrategyStatusSnapshot {
    let drawdown_params = engine.strategy.state.drawdown_params;
    let wallets: Vec<_> = context
        .wallet_monitors
        .iter()
        .map(|monitor| monitor.snapshot(engine))
        .collect();
    let mut active_orders = Vec::new();
    let mut recently_filled_orders = Vec::new();
    for order in engine.order_manager.ordered_values() {
        if order.is_open() {
            active_orders.push(order_snapshot(order));
        } else if order.status == OrderStatus::Filled
            && timestamp_ns.saturating_sub(order.updated_timestamp) < 3_000_000_000
        {
            recently_filled_orders.push(order_snapshot(order));
        }
    }
    StrategyStatusSnapshot {
        schema_version: 1,
        message_type: "strategy_status".to_owned(),
        strategy_id: context.strategy_id.clone(),
        prod_strategy_id: context.prod_strategy_id,
        session_id: context.session_id.clone(),
        status_subject: context.status_subject.clone(),
        control_subject: context.control_subject.clone(),
        timestamp_ns,
        sequence,
        wallet: wallets.first().cloned(),
        wallets,
        mode: strategy_mode_text(engine.strategy.effective_mode()).to_owned(),
        active_holds: engine.strategy.active_holds().map(str::to_owned).collect(),
        positions: positions(engine),
        pnl: last_metrics.map(|metrics| metrics.pnl),
        high_water_mark: engine.strategy.state.high_water_mark,
        drawdown: last_metrics.map(|metrics| metrics.drawdown),
        drawdown_reduce: drawdown_params.drawdown_reduce,
        drawdown_shutdown: drawdown_params.drawdown_shutdown,
        pnl_mark_valid: last_metrics.is_some(),
        fair_value: last_metrics.map(|metrics| metrics.fair_value),
        submit_actions_sent: action_diagnostics.submit_actions_sent,
        cancel_actions_sent: action_diagnostics.cancel_actions_sent,
        fills: action_diagnostics.fills,
        rejects: action_diagnostics.rejects,
        cancel_rejects: action_diagnostics.cancel_rejects,
        fill_volume_quote: action_diagnostics.fill_volume_quote,
        gas_spent_mon: action_diagnostics.gas_spent_mon,
        markouts: markouts.snapshots(),
        pnl_mark_signals: engine.pnl_mark_signals.clone(),
        feeds_valid: engine.feeds_valid(),
        feeds: feed_snapshots(engine),
        actors: actor_snapshots(engine),
        active_orders,
        recently_filled_orders,
    }
}

fn positions(engine: &StrategyEngine) -> Vec<StrategyPositionSnapshot> {
    engine
        .strategy
        .traded_instruments()
        .into_iter()
        .map(|instrument| StrategyPositionSnapshot {
            starting_position: engine
                .strategy
                .starting_positions_by_instrument()
                .get(&instrument)
                .copied()
                .unwrap_or(0.0),
            position: engine.strategy.position_for_instrument(&instrument),
            instrument: instrument.to_string(),
        })
        .collect()
}

fn feed_snapshots(engine: &StrategyEngine) -> Vec<StrategyFeedSnapshot> {
    engine
        .market_data
        .feeds
        .keys()
        .map(|instrument| StrategyFeedSnapshot {
            instrument: instrument.to_string(),
            requires_book: engine.feed_requires_book(instrument),
            valid: engine.market_data.feed_is_valid(instrument),
            stale: engine.market_data.feed_is_stale(instrument),
            crossed: engine.market_data.feed_is_crossed(instrument),
            gapped: engine.market_data.feed_is_gapped(instrument),
        })
        .collect()
}

fn actor_snapshots(engine: &StrategyEngine) -> Vec<StrategyActorSnapshot> {
    engine
        .strategy
        .actors()
        .iter()
        .map(|slot| {
            let snapshot = engine.market_data.signal_snapshot(&slot.valuation);
            StrategyActorSnapshot {
                actor_id: slot.actor.id().to_string(),
                actor_type: slot.actor_type.clone(),
                instrument: slot.instrument.to_string(),
                valuation: slot.valuation.to_string(),
                fair_value: snapshot.as_ref().map(signal_snapshot_value),
                fair_value_number: snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.value.as_f64()),
                fair_value_is_valid: snapshot.is_some_and(|snapshot| snapshot.is_valid),
            }
        })
        .collect()
}

fn signal_snapshot_value(snapshot: &SignalSnapshot) -> JsonValue {
    match &snapshot.value {
        SignalValue::Number(value) => serde_json::json!(value),
        SignalValue::Integer(value) => serde_json::json!(value.to_string()),
        SignalValue::Text(value) => serde_json::json!(value),
    }
}

fn order_snapshot(order: &LiveOrder) -> StrategyOrderSnapshot {
    StrategyOrderSnapshot {
        internal_order_id: order.internal_order_id.to_string(),
        venue_order_id: order.venue_order_id.as_ref().map(ToString::to_string),
        actor_id: order.actor_id.to_string(),
        instrument: order.instrument.to_string(),
        side: order.side.as_str().to_owned(),
        order_type: order.order_type.as_str().to_owned(),
        time_in_force: order.time_in_force.as_str().to_owned(),
        price: order.price,
        quantity: order.quantity,
        remaining_quantity: order.remaining_quantity,
        filled_quantity: order.filled_quantity,
        fee_quote: order.fee_quote,
        status: order_status_text(order.status).to_owned(),
        created_timestamp: order.created_timestamp,
        updated_timestamp: order.updated_timestamp,
    }
}

fn strategy_mode_text(mode: StrategyMode) -> &'static str {
    match mode {
        StrategyMode::Normal => "Normal",
        StrategyMode::ReducePosition => "ReducePosition",
        StrategyMode::NormalPaused => "NormalPaused",
        StrategyMode::ReducePositionPaused => "ReducePositionPaused",
        StrategyMode::NormalOutsideTradingHours => "NormalOutsideTradingHours",
        StrategyMode::ReducePositionOutsideTradingHours => "ReducePositionOutsideTradingHours",
        StrategyMode::Stopped => "Stopped",
    }
}

fn order_status_text(status: OrderStatus) -> &'static str {
    match status {
        OrderStatus::PendingSubmit => "pending_submit",
        OrderStatus::Resting => "resting",
        OrderStatus::Filled => "filled",
        OrderStatus::PendingCancel => "pending_cancel",
        OrderStatus::PendingSubmitAndCancel => "pending_submit_and_cancel",
        OrderStatus::PendingFill => "pending_fill",
        OrderStatus::Canceled => "canceled",
        OrderStatus::Rejected => "rejected",
        OrderStatus::Expired => "expired",
    }
}
