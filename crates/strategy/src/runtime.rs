use crate::{
    DEFAULT_PNL_VALUATION_RESUME_DELAY_SECONDS, DrawdownParams, StrategyBuildError, StrategyState,
    SubmitRejectPolicyConfig,
};
use monte_actors::{
    Actor, ActorContext, ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, HoldRange,
    InFlightIoc, ModifyGroup, OrderIntent, OrderSizeRules, QuoterPriceChangeMode, RestingOrder,
    SideFairValues, StrategyMode, preferred_resting_order,
};
use monte_config::{
    ActorConfig, ActorFields, GlobalPositionProjectorConfig, IterationConfig, PnlMonitorParams,
    PriceChangeMode, PriceSignalConfig, QuoterConfig, StrategyConfig,
};
use monte_core::venue_capabilities::venue_capabilities_for_instrument;
use monte_core::{ActorId, BookEvent, InstrumentId, Side, SignalId, StrategyId, Timestamp};
use monte_engine::SourceExchange;
use monte_execution::{CancelOrderIdentifier, OrderManager};
use monte_signals::{SignalNotification, SignalSnapshot, SignalUpdate};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

/// The least an IOC order is worth sending for, in quote, on a venue whose
/// minimum order value covers only resting orders. Not a venue limit: it keeps
/// the float residue of a closed position from being traded, and lets it count
/// as flat, where the venue has no size grid.
const MIN_IOC_NOTIONAL: f64 = 1e-6;

pub struct ActorSlot {
    pub actor: Box<dyn Actor>,
    pub actor_type: String,
    pub valuation: SignalId,
    /// A Quoter's per-side valuations; see `ActorContext::bid_fair_value`.
    pub bid_valuation: Option<SignalId>,
    pub ask_valuation: Option<SignalId>,
    /// Set when `baseline_edge_bps` is a Signal; see `ActorContext::edge_signal`.
    pub edge_signal: Option<SignalId>,
    pub order_reference_price: Option<SignalId>,
    pub instrument: InstrumentId,
    pub tick_size: f64,
    pub order_rules: OrderSizeRules,
    /// Aftermath values orders at its mark. Use the PnL mark as a proxy,
    /// with zero until a valid mark arrives. Other venues use the order price.
    pub(crate) minimum_mark: Option<f64>,
    pub resting_orders: Vec<RestingOrder>,
    pub in_flight_ioc: InFlightIoc,
    pub can_cancel_pending_submit: bool,
    pub global_position_projector: Option<String>,
    pub global_position_projector_output_index: Option<usize>,
    /// The Actor's configured order quantity, which
    /// [`crate::OrderMinimumNotice`]s value against the venue's minimum; 0
    /// leaves the check off.
    pub order_quantity: f64,
    /// Whether the configured order was last found worth less than the
    /// venue's minimum.
    pub below_minimum: bool,
    /// When the instrument matures, if it does.
    maturity_ns: Option<Timestamp>,
    /// Whether the instrument has matured, after which the Actor no longer
    /// trades.
    matured: bool,
    /// When the first instrument that prices this Actor's orders matures, if
    /// any does.
    inputs_mature_ns: Option<Timestamp>,
    /// Whether one of them has, after which the Actor only cancels: that
    /// market's last price says nothing about another one.
    inputs_matured: bool,
}

impl ActorSlot {
    fn sync_orders(&mut self, manager: &OrderManager) {
        let actor = self.actor.id();
        manager.resting_orders_into(actor, &self.instrument, &mut self.resting_orders);
        self.in_flight_ioc = manager.in_flight_ioc_for(actor, &self.instrument);
    }

    pub fn new(
        actor: Box<dyn Actor>,
        valuation: impl Into<SignalId>,
        instrument: impl Into<InstrumentId>,
        tick_size: f64,
    ) -> Self {
        let instrument = instrument.into();
        Self {
            maturity_ns: monte_feed::maturity_ns(&instrument),
            matured: false,
            inputs_mature_ns: None,
            inputs_matured: false,
            actor,
            actor_type: "Actor".to_owned(),
            valuation: valuation.into(),
            bid_valuation: None,
            ask_valuation: None,
            edge_signal: None,
            order_reference_price: None,
            instrument,
            tick_size,
            order_rules: OrderSizeRules::default(),
            minimum_mark: None,
            resting_orders: Vec::new(),
            in_flight_ioc: InFlightIoc::default(),
            can_cancel_pending_submit: true,
            global_position_projector: None,
            global_position_projector_output_index: None,
            order_quantity: 0.0,
            below_minimum: false,
        }
    }

    pub fn with_order_quantity(mut self, quantity: f64) -> Self {
        self.order_quantity = quantity;
        self
    }

    pub fn with_actor_type(mut self, actor_type: impl Into<String>) -> Self {
        self.actor_type = actor_type.into();
        self
    }

    pub fn with_side_valuations(
        mut self,
        bid_valuation: Option<SignalId>,
        ask_valuation: Option<SignalId>,
    ) -> Self {
        self.bid_valuation = bid_valuation;
        self.ask_valuation = ask_valuation;
        self
    }

    /// Signals that must wake the Actor, including its order checks.
    pub fn valuations(&self) -> impl Iterator<Item = &SignalId> {
        std::iter::once(&self.valuation).chain(self.additional_signals())
    }

    /// The values the Actor prices each side against, or `None` unless it
    /// could quote both sides. A side valuation missing from `snapshot_for`
    /// counts as invalid, never as a request for `valuation`.
    pub fn side_fair_values<'a>(
        &self,
        snapshot_for: impl Fn(&SignalId) -> Option<&'a SignalSnapshot>,
    ) -> Option<SideFairValues> {
        let side = |id: &Option<SignalId>| match id {
            Some(id) => snapshot_for(id).map(Some),
            None => Some(None),
        };
        SideFairValues::new(
            snapshot_for(&self.valuation)?,
            side(&self.bid_valuation)?,
            side(&self.ask_valuation)?,
        )
    }

    fn additional_signals(&self) -> impl Iterator<Item = &SignalId> {
        self.bid_valuation
            .iter()
            .chain(self.ask_valuation.iter())
            .chain(self.edge_signal.iter())
            .chain(self.order_reference_price.iter())
    }

    pub fn with_order_rules(mut self, order_rules: OrderSizeRules) -> Self {
        self.minimum_mark = (order_rules.min_notional > 0.0
            && matches!(
                SourceExchange::from_instrument(&self.instrument),
                SourceExchange::AftermathPerps
            ))
        .then_some(0.0);
        self.order_rules = order_rules;
        self
    }

    // Keep the original rules for flatness, notices and the next mark.
    fn actor_order_rules(&self) -> OrderSizeRules {
        let mut rules = self.order_rules;
        if let Some(mark) = self.minimum_mark {
            rules.min_quantity = if mark > 0.0 {
                rules.min_quantity.max(rules.min_notional / mark)
            } else {
                f64::INFINITY
            };
            rules.min_notional = 0.0;
        }
        rules
    }

    pub fn with_resting_orders(mut self, resting_orders: Vec<RestingOrder>) -> Self {
        self.resting_orders = resting_orders;
        self
    }

    pub fn with_global_position_projector(
        mut self,
        projector: impl Into<String>,
        output_index: usize,
    ) -> Self {
        self.global_position_projector = Some(projector.into());
        self.global_position_projector_output_index = Some(output_index);
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LinearProjector {
    instruments: Vec<InstrumentId>,
    weights: Vec<f64>,
}

impl LinearProjector {
    pub fn new(instruments: Vec<InstrumentId>, weights: Vec<f64>) -> Result<Self, String> {
        if instruments.is_empty() {
            return Err("instruments must be non-empty".to_owned());
        }
        if instruments.len() != weights.len() {
            return Err("instruments and weights must have the same length".to_owned());
        }
        if weights
            .iter()
            .any(|weight| !weight.is_finite() || *weight == 0.0)
        {
            return Err("weights must be finite and non-zero".to_owned());
        }
        Ok(Self {
            instruments,
            weights,
        })
    }

    pub fn output_len(&self) -> usize {
        self.instruments.len()
    }

    pub fn project(&self, positions: &BTreeMap<InstrumentId, f64>) -> Vec<f64> {
        let weighted_position = self
            .instruments
            .iter()
            .zip(&self.weights)
            .map(|(instrument, weight)| positions.get(instrument).copied().unwrap_or(0.0) * weight)
            .sum::<f64>();

        self.weights
            .iter()
            .map(|weight| weighted_position / weight)
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum GlobalPositionProjector {
    Linear(LinearProjector),
}

impl GlobalPositionProjector {
    pub fn output_len(&self) -> usize {
        match self {
            Self::Linear(projector) => projector.output_len(),
        }
    }

    /// The instrument whose units output `index` is in.
    fn output_instrument(&self, index: usize) -> Option<&InstrumentId> {
        match self {
            Self::Linear(projector) => projector.instruments.get(index),
        }
    }

    pub fn project(&self, positions: &BTreeMap<InstrumentId, f64>) -> Vec<f64> {
        match self {
            Self::Linear(projector) => projector.project(positions),
        }
    }
}

enum ActorPhase {
    Signals,
    OrderEvents { held: bool },
}

pub struct StrategyRuntime {
    pub state: StrategyState,
    pub(crate) trading_holds: crate::hold::TradingHolds,
    actors: Vec<ActorSlot>,
    order_reference_price: Option<PriceSignalConfig>,
    pub(crate) reference_wakeups: Vec<InstrumentId>,
    quote_hold: Option<(f64, HoldRange)>,
    /// See [`Self::take_inputs_just_matured`].
    inputs_just_matured: bool,
    positions_by_instrument: BTreeMap<InstrumentId, f64>,
    starting_positions_by_instrument: BTreeMap<InstrumentId, f64>,
    global_position_projectors: BTreeMap<String, GlobalPositionProjector>,
    pub(crate) max_order_price_deviation_bps: BTreeMap<InstrumentId, f64>,
    pub(crate) feeds_show_own_orders: bool,
    pub(crate) own_venue_book_orders:
        Option<BTreeMap<InstrumentId, monte_signals::OwnRestingOrders>>,
    /// Venues whose submits the rate-limit backoff mutes, which the engine
    /// sets before each cycle's Actors run.
    pub(crate) submit_muted_venues: BTreeSet<String>,
    /// Sides (`[buy, sell]`) of each Actor and instrument the submit-reject
    /// policy blocks, which the engine sets before each cycle's Actors run.
    pub(crate) submit_muted_sides: BTreeMap<(ActorId, InstrumentId), [bool; 2]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeBuildOptions {
    pub strategy_id: StrategyId,
    pub prod_strategy_id: u64,
    pub default_tick_size: f64,
    pub tick_sizes: BTreeMap<InstrumentId, f64>,
    /// Each instrument's venue size rules, which live trading reads from the
    /// venue at startup. An unlisted instrument has none.
    pub order_rules: BTreeMap<InstrumentId, OrderSizeRules>,
    pub default_cancel_identifier: CancelOrderIdentifier,
    pub cancel_identifiers: BTreeMap<InstrumentId, CancelOrderIdentifier>,
    pub submit_reject_policy: Option<SubmitRejectPolicyConfig>,
    /// Where the run starts, per instrument. Not part of the strategy config:
    /// live, the venue reads it from the account; a simulation takes it from
    /// its spec. Unlisted instruments start flat.
    pub starting_positions: BTreeMap<InstrumentId, f64>,
    /// Whether the books this strategy reads show its own resting orders.
    /// Live they do, since a venue's book shows every order; the recorded
    /// books a simulation replays never show its orders. When set, signals
    /// that exclude our orders are handed them before each cycle.
    pub feeds_show_own_orders: bool,
    /// The exchange simulator fixes a modify's total quantity when it is sent.
    pub modify_total_fixed_at_intent: bool,
    /// Whether the order manager drops filled orders after a while. Live it
    /// keeps them, to recognize a fill the venue reports again; the exchange
    /// simulator reports each once.
    pub prunes_filled_orders: bool,
}

impl RuntimeBuildOptions {
    pub fn new(default_tick_size: f64) -> Self {
        Self {
            strategy_id: StrategyId::from("Strategy:default"),
            prod_strategy_id: 0,
            default_tick_size,
            tick_sizes: BTreeMap::new(),
            order_rules: BTreeMap::new(),
            default_cancel_identifier: CancelOrderIdentifier::default(),
            cancel_identifiers: BTreeMap::new(),
            submit_reject_policy: Some(SubmitRejectPolicyConfig::minimal_live()),
            starting_positions: BTreeMap::new(),
            feeds_show_own_orders: false,
            modify_total_fixed_at_intent: false,
            prunes_filled_orders: false,
        }
    }

    /// Both replay and live simulation use public books, fix a modify's total
    /// quantity when the strategy sends it, and drop filled orders.
    pub fn with_simulated_execution(mut self) -> Self {
        self.feeds_show_own_orders = false;
        self.modify_total_fixed_at_intent = true;
        self.prunes_filled_orders = true;
        self
    }

    pub fn with_feeds_show_own_orders(mut self, feeds_show_own_orders: bool) -> Self {
        self.feeds_show_own_orders = feeds_show_own_orders;
        self
    }

    pub fn with_strategy_id(mut self, strategy_id: impl Into<StrategyId>) -> Self {
        self.strategy_id = strategy_id.into();
        self
    }

    pub fn with_prod_strategy_id(mut self, prod_strategy_id: u64) -> Self {
        self.prod_strategy_id = prod_strategy_id;
        self
    }

    pub fn with_tick_size(mut self, instrument: impl Into<InstrumentId>, tick_size: f64) -> Self {
        self.tick_sizes.insert(instrument.into(), tick_size);
        self
    }

    pub fn with_order_rules(
        mut self,
        instrument: impl Into<InstrumentId>,
        order_rules: OrderSizeRules,
    ) -> Self {
        self.order_rules.insert(instrument.into(), order_rules);
        self
    }

    fn order_rules_for(&self, instrument: &InstrumentId) -> OrderSizeRules {
        self.order_rules
            .get(instrument)
            .copied()
            .unwrap_or_default()
    }

    pub fn with_cancel_identifier(mut self, cancel_identifier: CancelOrderIdentifier) -> Self {
        self.default_cancel_identifier = cancel_identifier;
        self
    }

    pub fn with_cancel_identifier_for_instrument(
        mut self,
        instrument: impl Into<InstrumentId>,
        cancel_identifier: CancelOrderIdentifier,
    ) -> Self {
        self.cancel_identifiers
            .insert(instrument.into(), cancel_identifier);
        self
    }

    pub fn with_starting_position(
        mut self,
        instrument: impl Into<InstrumentId>,
        position: f64,
    ) -> Self {
        self.starting_positions.insert(instrument.into(), position);
        self
    }

    pub fn with_submit_reject_policy(mut self, config: SubmitRejectPolicyConfig) -> Self {
        self.submit_reject_policy = Some(config);
        self
    }

    pub fn cancel_identifier_for(&self, instrument: &InstrumentId) -> CancelOrderIdentifier {
        self.cancel_identifiers
            .get(instrument)
            .copied()
            .unwrap_or(self.default_cancel_identifier)
    }

    fn tick_size_for(&self, instrument: &InstrumentId) -> Result<f64, StrategyBuildError> {
        let tick_size = self
            .tick_sizes
            .get(instrument)
            .copied()
            .unwrap_or(self.default_tick_size);
        if tick_size <= 0.0 || !tick_size.is_finite() {
            return Err(StrategyBuildError::InvalidTickSize {
                instrument: instrument.clone(),
                tick_size,
            });
        }
        Ok(tick_size)
    }
}

impl StrategyRuntime {
    pub fn new(state: StrategyState) -> Self {
        Self {
            state,
            actors: Vec::new(),
            order_reference_price: None,
            reference_wakeups: Vec::new(),
            quote_hold: None,
            inputs_just_matured: false,
            trading_holds: Default::default(),
            positions_by_instrument: BTreeMap::new(),
            starting_positions_by_instrument: BTreeMap::new(),
            global_position_projectors: BTreeMap::new(),
            max_order_price_deviation_bps: BTreeMap::new(),
            feeds_show_own_orders: false,
            own_venue_book_orders: None,
            submit_muted_venues: BTreeSet::new(),
            submit_muted_sides: BTreeMap::new(),
        }
    }

    pub fn from_config(
        config: &StrategyConfig,
        options: &RuntimeBuildOptions,
    ) -> Result<Self, StrategyBuildError> {
        let mut state = StrategyState::waiting_for_initial_fair_value(drawdown_params_from_config(
            &config.pnl_monitor_params,
        ));
        if let Some(max_short_position) = config.max_short_position {
            state = state.with_max_short_position(max_short_position);
        }
        if let Some(trading_hours) = &config.trading_hours {
            state = state.with_trading_hours(trading_hours.clone());
        }

        let signal_ids = config
            .signals
            .iter()
            .filter_map(|signal| signal.id.clone())
            .collect::<BTreeSet<_>>();

        let global_position_projectors =
            build_global_position_projectors(&config.global_position_projectors)?;
        let mut runtime = Self::new(state);
        runtime.global_position_projectors = global_position_projectors;
        runtime.max_order_price_deviation_bps = config.max_order_price_deviation_bps.clone();
        runtime.feeds_show_own_orders = options.feeds_show_own_orders;
        if let Some(reference) = &config.order_reference_price {
            for (_, id) in reference.signal_ids() {
                if !signal_ids.contains(id) {
                    return Err(StrategyBuildError::UnknownValuationSignal {
                        owner: "order_reference_price".into(),
                        valuation: id.clone(),
                    });
                }
            }
            runtime.order_reference_price = Some(reference.clone());
        }
        for actor in &config.actors {
            runtime.add_actor(build_actor_slot(
                actor,
                &signal_ids,
                &runtime.global_position_projectors,
                options,
            )?);
        }
        runtime.positions_by_instrument = starting_positions(options)?;
        runtime.starting_positions_by_instrument = runtime.positions_by_instrument.clone();
        Ok(runtime)
    }

    pub fn add_actor(&mut self, mut actor: ActorSlot) {
        // Apply the same instrument policy at startup and on later additions.
        if let Some(reference) = &self.order_reference_price {
            actor.order_reference_price = match reference {
                PriceSignalConfig::Single(id) => Some(id.clone()),
                PriceSignalConfig::ByInstrument(ids) => ids.get(&actor.instrument).cloned(),
            };
        }
        self.quote_hold = None;
        self.actors.push(actor);
    }

    /// Recheck only instruments using this reference on the next decision.
    /// Cleanup itself cannot run Actors or send orders.
    pub fn wake_order_reference(&mut self, id: &SignalId, usability_changed: bool) -> bool {
        let mut wake = false;
        for slot in &self.actors {
            if slot.order_reference_price.as_ref() == Some(id)
                && (usability_changed
                    || self
                        .max_order_price_deviation_bps
                        .contains_key(&slot.instrument))
            {
                wake = true;
                if !self.reference_wakeups.contains(&slot.instrument) {
                    self.reference_wakeups.push(slot.instrument.clone());
                }
            }
        }
        wake
    }

    /// Recheck instruments with an Actor using this edge on the next decision,
    /// as `wake_order_reference` does. Any edge change can move a quote.
    pub fn wake_edge(&mut self, id: &SignalId) -> bool {
        let mut wake = false;
        for slot in &self.actors {
            if slot.edge_signal.as_ref() == Some(id) {
                wake = true;
                if !self.reference_wakeups.contains(&slot.instrument) {
                    self.reference_wakeups.push(slot.instrument.clone());
                }
            }
        }
        wake
    }

    pub fn actors(&self) -> &[ActorSlot] {
        &self.actors
    }

    pub(crate) fn update_minimum_marks(&mut self, marks: Option<&BTreeMap<InstrumentId, f64>>) {
        for slot in &mut self.actors {
            let Some(previous) = slot.minimum_mark else {
                continue;
            };
            let mark = marks
                .and_then(|m| m.get(&slot.instrument))
                .copied()
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(0.0);
            if previous == mark {
                continue;
            }
            let was_allowed = slot
                .actor_order_rules()
                .meets_min_quantity(slot.order_quantity);
            slot.minimum_mark = Some(mark);
            // The mark can move independently of the Actor's valuation.
            // A reducing order may also be clipped to the remaining position.
            if self.state.mode == StrategyMode::ReducePosition
                || was_allowed
                    != slot
                        .actor_order_rules()
                        .meets_min_quantity(slot.order_quantity)
            {
                self.quote_hold = None;
                if !self.reference_wakeups.contains(&slot.instrument) {
                    self.reference_wakeups.push(slot.instrument.clone());
                }
            }
        }
    }

    pub(crate) fn actors_mut(&mut self) -> &mut [ActorSlot] {
        self.quote_hold = None;
        &mut self.actors
    }

    pub fn positions_by_instrument(&self) -> &BTreeMap<InstrumentId, f64> {
        &self.positions_by_instrument
    }

    pub fn starting_positions_by_instrument(&self) -> &BTreeMap<InstrumentId, f64> {
        &self.starting_positions_by_instrument
    }

    pub fn traded_instruments(&self) -> BTreeSet<InstrumentId> {
        self.actors
            .iter()
            .map(|slot| slot.instrument.clone())
            .chain(self.positions_by_instrument.keys().cloned())
            .chain(self.starting_positions_by_instrument.keys().cloned())
            .collect()
    }

    pub fn position_value(&self, valuations: &BTreeMap<InstrumentId, f64>) -> Option<f64> {
        self.value_for_positions(&self.positions_by_instrument, valuations)
    }

    pub fn starting_position_value(&self, valuations: &BTreeMap<InstrumentId, f64>) -> Option<f64> {
        self.value_for_positions(&self.starting_positions_by_instrument, valuations)
    }

    pub fn position_for_instrument(&self, instrument: &InstrumentId) -> f64 {
        self.positions_by_instrument
            .get(instrument)
            .copied()
            .unwrap_or(0.0)
    }

    /// Replace live inventory from an authoritative account snapshot.
    ///
    /// First reconcile the fill stream with the snapshot so that fills already
    /// reflected in the snapshot cannot be applied again. This method does
    /// not recover missing fills or deduplicate delayed events.
    ///
    /// This is not a fill: starting inventory, cash and fees are unchanged.
    /// To keep marked PnL unchanged, the caller must also offset the change
    /// in position value in `state.quote_pnl` at its reconciliation mark.
    /// Returns false without changing inventory if the quantity is not finite.
    pub fn set_position_for_instrument(
        &mut self,
        instrument: &InstrumentId,
        position: f64,
    ) -> bool {
        if !position.is_finite() {
            return false;
        }
        self.positions_by_instrument
            .insert(instrument.clone(), position);
        true
    }

    /// Apply a signed non-trade change, such as a deposit or withdrawal.
    ///
    /// Each call adds the delta to live inventory. The caller must apply each
    /// change once and exclude fills already accounted for by the fill stream.
    /// A zero delta creates no new position or requirement for a mark.
    /// Starting inventory, cash and fees are unchanged. To keep marked PnL
    /// unchanged, offset the change in position value in `state.quote_pnl`.
    /// Returns false without mutation if the delta or result is not finite.
    pub fn adjust_position_for_instrument(
        &mut self,
        instrument: &InstrumentId,
        delta: f64,
    ) -> bool {
        if delta == 0.0 && !self.positions_by_instrument.contains_key(instrument) {
            return true;
        }
        let position = self.position_for_instrument(instrument) + delta;
        self.set_position_for_instrument(instrument, position)
    }

    pub fn apply_fill(&mut self, instrument: &InstrumentId, fill: crate::Fill) {
        self.state.apply_fill(fill);
        let signed_quantity = match fill.side {
            Side::Buy => fill.quantity,
            Side::Sell => -fill.quantity,
        };
        *self
            .positions_by_instrument
            .entry(instrument.clone())
            .or_insert(0.0) += signed_quantity;
    }

    fn value_for_positions(
        &self,
        positions: &BTreeMap<InstrumentId, f64>,
        valuations: &BTreeMap<InstrumentId, f64>,
    ) -> Option<f64> {
        let mut value = 0.0;
        for (instrument, position) in positions {
            let valuation = valuations.get(instrument)?;
            value += position * valuation;
        }
        Some(value)
    }

    pub fn actor_slot(&self, actor_id: &ActorId, instrument: &InstrumentId) -> Option<&ActorSlot> {
        self.actors
            .iter()
            .find(|slot| slot.actor.id() == actor_id && &slot.instrument == instrument)
    }

    pub(crate) fn cached_hold_range(&self) -> Option<&HoldRange> {
        if self.is_held() {
            return None;
        }
        let (position, range) = self.quote_hold.as_ref()?;
        let [slot] = self.actors.as_slice() else {
            return None;
        };
        (*position == self.position_for_instrument(&slot.instrument)).then_some(range)
    }

    pub(crate) fn holds_quotes(
        &mut self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
    ) -> bool {
        let [slot] = self.actors.as_slice() else {
            return false;
        };
        if self.effective_mode() != StrategyMode::Normal
            || slot.edge_signal.is_some()
            || slot.order_reference_price.is_some()
            || slot.global_position_projector.is_some()
            || slot.inputs_matured
        {
            return false;
        }
        let Some(fair) = slot.side_fair_values(|id| fair_values.get(id)) else {
            return false;
        };
        let position = self.position_for_instrument(&slot.instrument);
        if let Some((prior, range)) = &self.quote_hold
            && position == *prior
            && range.contains(fair)
        {
            return true;
        }
        self.quote_hold = slot
            .actor
            .hold_range(
                fair,
                position,
                slot.tick_size,
                slot.actor_order_rules(),
                &slot.resting_orders,
            )
            .map(|range| (position, range));
        self.quote_hold.is_some()
    }

    pub fn sync_resting_orders(&mut self, order_manager: &OrderManager) {
        self.quote_hold = None;
        for slot in &mut self.actors {
            slot.sync_orders(order_manager);
        }
        self.sync_own_venue_book_orders(order_manager);
    }

    pub(crate) fn sync_resting_orders_for(
        &mut self,
        order_manager: &OrderManager,
        actor: &ActorId,
        instrument: &InstrumentId,
        refresh_book: bool,
    ) {
        self.quote_hold = None;
        for slot in &mut self.actors {
            if slot.actor.id() == actor && &slot.instrument == instrument {
                slot.sync_orders(order_manager);
            }
        }
        if self.feeds_show_own_orders {
            self.sync_own_venue_book_for(order_manager, instrument, refresh_book);
        }
    }

    #[cfg(test)]
    pub fn collect_actor_intents(
        &self,
        fair_value: SignalSnapshot,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Vec<OrderIntent> {
        self.collect_actor_intents_with(
            books,
            |_| Some(fair_value.clone()),
            |slot, ctx| slot.actor.on_signal_update(ctx),
        )
    }

    pub fn collect_actor_intents_from_snapshots(
        &self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Vec<OrderIntent> {
        self.collect_actor_intents_with(
            books,
            |signal_id| fair_values.get(signal_id).cloned(),
            |slot, ctx| slot.actor.on_signal_update(ctx),
        )
    }

    pub fn collect_actor_intents_from_updates(
        &self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        signal_notifications: &[SignalNotification],
        force_all: bool,
    ) -> Vec<OrderIntent> {
        self.collect_actor_intents_from_updates_and_books(
            fair_values,
            books,
            signal_notifications,
            force_all,
            &[],
            None,
        )
    }

    /// The live cycle already checks whether any valuation changed. For a
    /// single valuation, keep both flags from that pass for the callbacks.
    pub(crate) fn single_valuation_update(
        &self,
        notifications: &[SignalNotification],
    ) -> Option<SignalUpdate> {
        let [slot] = self.actors.as_slice() else {
            return None;
        };
        if slot.bid_valuation.is_some()
            || slot.ask_valuation.is_some()
            || slot.edge_signal.is_some()
            || slot.order_reference_price.is_some()
        {
            return None;
        }
        Some(valuation_update(notifications, &slot.valuation))
    }

    pub(crate) fn collect_actor_intents_from_updates_and_books(
        &self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        signal_notifications: &[SignalNotification],
        force_all: bool,
        instrument_wakeups: &[InstrumentId],
        single_update: Option<SignalUpdate>,
    ) -> Vec<OrderIntent> {
        let mut intents = Vec::new();

        self.collect_actor_intents_phase(
            books,
            &mut intents,
            ActorPhase::Signals,
            |signal_id| fair_values.get(signal_id).cloned(),
            |slot, ctx, _| {
                let update = single_update
                    .unwrap_or_else(|| valuation_update(signal_notifications, &slot.valuation));
                let actor_input_changed = force_all
                    || instrument_wakeups.contains(&slot.instrument)
                    || update.value_dirty
                    || slot
                        .additional_signals()
                        .any(|signal_id| signal_changed_for(signal_notifications, signal_id));
                // A per-side valuation turning invalid cancels only its side,
                // which `on_signal_update` does, so its validity changes are
                // handled there too. When the main valuation transitions
                // `invalid -> valid` without changing value, wake the Actor
                // via `on_signal_update` so it resumes quoting or trading.
                if actor_input_changed || (update.validity_changed && ctx.fair_value.is_valid) {
                    let mut intents = slot.actor.on_signal_update(ctx);
                    if update.validity_changed {
                        intents.extend(slot.actor.on_signal_valid_update(ctx));
                    }
                    intents
                } else if update.validity_changed {
                    slot.actor.on_signal_valid_update(ctx)
                } else {
                    Vec::new()
                }
            },
        );

        intents
    }

    /// Whether any of `signal_notifications` changes a signal an Actor reads.
    pub fn actor_valuation_notifications_changed(
        &self,
        signal_notifications: &[SignalNotification],
    ) -> bool {
        signal_notifications.iter().any(|notification| {
            notification.update.has_changes()
                && self.actors.iter().any(|slot| {
                    slot.valuations()
                        .any(|signal_id| *signal_id == notification.id)
                })
        })
    }

    pub fn collect_actor_intents_from_end_of_packet_updates(
        &self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        signal_notifications: &[SignalNotification],
    ) -> Vec<OrderIntent> {
        if !signal_notifications.iter().any(|notification| {
            notification.update.value_dirty || notification.update.validity_changed
        }) {
            return Vec::new();
        }

        let mut intents = Vec::new();

        self.collect_actor_intents_phase(
            books,
            &mut intents,
            ActorPhase::Signals,
            |signal_id| fair_values.get(signal_id).cloned(),
            |slot, ctx, _| {
                // The next packet starts from this edge and sees no change,
                // so quotes at the old edge must be rechecked now.
                if slot
                    .edge_signal
                    .as_ref()
                    .is_some_and(|signal_id| signal_changed_for(signal_notifications, signal_id))
                {
                    slot.actor.on_signal_update(ctx)
                } else if slot
                    .valuations()
                    .any(|signal_id| signal_changed_for(signal_notifications, signal_id))
                {
                    slot.actor.on_end_of_packet_signal_changed(ctx)
                } else {
                    Vec::new()
                }
            },
        );

        intents
    }

    /// Each order's Actor handles its `events`, which have all been
    /// applied. Every Actor then re-evaluates on a fill, which moves the
    /// position they share, or when `mode_changed`, as a fill or a reject
    /// that stops the strategy does, so each sees the new mode now rather
    /// than when its valuation next moves. In a cancel-only mode (`Stopped`,
    /// paused, or outside trading hours), an Actor whose cancel was rejected
    /// also re-evaluates so the order left resting is cancelled again instead
    /// of waiting for an unrelated trigger.
    ///
    /// An Actor's handlers each return what the state calls for, and every
    /// one sees the same state, so the re-evaluation can repeat an intent
    /// the order events already returned: it is kept once, or the same
    /// order would be submitted twice.
    pub fn collect_actor_intents_from_order_events(
        &self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        events: &[ActorOrderEvent],
        mode_changed: bool,
    ) -> Vec<OrderIntent> {
        self.dispatch_order_events(fair_values, books, events, mode_changed, false)
    }

    pub(crate) fn dispatch_order_events(
        &self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        events: &[ActorOrderEvent],
        mode_changed: bool,
        held: bool,
    ) -> Vec<OrderIntent> {
        let mut intents = Vec::new();
        let held = held || self.is_held();
        let evaluate_all = mode_changed
            || events.iter().any(|event| {
                matches!(
                    event.event,
                    ActorOrderEventKind::Filled { .. } | ActorOrderEventKind::FillReversed { .. }
                )
            });
        let allows_only_cancels = self.effective_mode().allows_only_cancels();

        self.collect_actor_intents_phase(
            books,
            &mut intents,
            ActorPhase::OrderEvents { held },
            |signal_id| fair_values.get(signal_id).cloned(),
            |slot, ctx, deliver_only| {
                let owned: Vec<&ActorOrderEvent> = events
                    .iter()
                    .filter(|event| {
                        slot.actor.id() == &event.actor_id && slot.instrument == event.instrument
                    })
                    .collect();
                let mut intents = Vec::new();
                if !owned.is_empty() {
                    intents = slot.actor.on_order_events(ctx, &owned);
                }
                if deliver_only {
                    // Deliver fills and acknowledgements, but never trade on stale inputs.
                    return Vec::new();
                }
                // A delayed modify left an older quote resting. Recheck it
                // against the current signal even if no new tick arrives.
                let reevaluate = evaluate_all
                    // The reference or edge may have recovered while a cancel
                    // was pending. Recheck both an absent quote and a surviving
                    // one, including after a retry or a collar-blocked modify.
                    || ((slot.order_reference_price.is_some() || slot.edge_signal.is_some())
                        && cancel_answer_needs_recheck(&owned, &slot.resting_orders))
                    || owned
                        .iter()
                        .any(|event| event.event == ActorOrderEventKind::ModifyOvertaken)
                    || owned.iter().any(|event| {
                        // A retry is a standalone cancel. Its refusal can
                        // still leave a risk-increasing quote on the book,
                        // or one whose edge is unknown.
                        matches!(event.event, ActorOrderEventKind::CancelRejected { .. })
                            && (allows_only_cancels
                                || (ctx.edge_signal.is_some()
                                    && ctx.edge_signal_number().is_none())
                                || (ctx.mode == StrategyMode::ReducePosition
                                    && !side_reduces_position(event.side, ctx.instrument_position)))
                    });
                if reevaluate {
                    let earlier = intents.len();
                    for intent in slot.actor.on_signal_update(ctx) {
                        if !intents[..earlier].contains(&intent) {
                            intents.push(intent);
                        }
                    }
                }
                intents
            },
        );

        intents
    }

    /// Note which instruments price each Actor's orders, as `instruments_of`
    /// gives them for a Signal.
    pub(crate) fn note_actor_inputs(
        &mut self,
        instruments_of: impl Fn(&SignalId) -> BTreeSet<InstrumentId>,
    ) {
        for slot in &mut self.actors {
            slot.inputs_mature_ns = slot
                .valuations()
                .flat_map(&instruments_of)
                .filter_map(|instrument| monte_feed::maturity_ns(&instrument))
                .min();
        }
    }

    /// Stop the Actors whose instrument, or one that prices their orders, has
    /// matured by `timestamp`.
    pub(crate) fn stop_matured_actors(&mut self, timestamp: Timestamp) {
        let has_matured = |at: Option<Timestamp>| at.is_some_and(|at| at <= timestamp);
        for slot in &mut self.actors {
            slot.matured |= has_matured(slot.maturity_ns);
            if !slot.inputs_matured && has_matured(slot.inputs_mature_ns) {
                slot.inputs_matured = true;
                self.quote_hold = None;
                self.inputs_just_matured = true;
            }
        }
    }

    /// Whether an Actor lost an input to maturity since the last call, so that
    /// it has orders to cancel.
    pub(crate) fn take_inputs_just_matured(&mut self) -> bool {
        std::mem::take(&mut self.inputs_just_matured)
    }

    fn collect_actor_intents_with(
        &self,
        books: &BTreeMap<InstrumentId, BookEvent>,
        snapshot_for: impl Fn(&SignalId) -> Option<SignalSnapshot>,
        mut actor_intents: impl FnMut(&ActorSlot, &ActorContext) -> Vec<OrderIntent>,
    ) -> Vec<OrderIntent> {
        let mut intents = Vec::new();

        self.collect_actor_intents_phase(
            books,
            &mut intents,
            ActorPhase::Signals,
            snapshot_for,
            |slot, ctx, _| actor_intents(slot, ctx),
        );

        intents
    }

    fn collect_actor_intents_phase(
        &self,
        books: &BTreeMap<InstrumentId, BookEvent>,
        intents: &mut Vec<OrderIntent>,
        phase: ActorPhase,
        snapshot_for: impl Fn(&SignalId) -> Option<SignalSnapshot>,
        mut actor_intents: impl FnMut(&ActorSlot, &ActorContext, bool) -> Vec<OrderIntent>,
    ) {
        let held = match phase {
            ActorPhase::Signals if self.is_held() => return,
            ActorPhase::Signals => false,
            ActorPhase::OrderEvents { held } => held,
        };
        let mut projected_sell_quantities = None;
        let cancel_only = self.effective_mode().allows_only_cancels();
        for slot in &self.actors {
            // The venue takes no order on a matured market and ends the ones
            // resting there, so an Actor only hears of its own.
            if slot.matured && matches!(phase, ActorPhase::Signals) {
                continue;
            }
            let held = held || slot.matured;
            // A configured reference must be usable even without a price collar:
            // the execution limit also depends on it. Never substitute the book.
            let reference = match &slot.order_reference_price {
                Some(id) if !held => {
                    crate::price_collar::valid_reference(snapshot_for(id).as_ref())
                }
                _ => None,
            };
            let blocked = !held
                && (slot.inputs_matured
                    || slot.order_reference_price.is_some() && reference.is_none());
            if blocked {
                if !slot.resting_orders.is_empty() {
                    intents.push(OrderIntent::CancelAllForActor {
                        actor_id: slot.actor.id().clone(),
                        instrument: slot.instrument.clone(),
                    });
                }
                // A fill can race the cancellation. Keep this Actor's
                // accounting current without waking it to trade.
                if matches!(phase, ActorPhase::Signals) {
                    continue;
                }
            }
            let deliver_only = held || blocked;
            // Missing inputs must not prevent event delivery or cancellation.
            let allow_missing = deliver_only || cancel_only;
            let book = match books.get(&slot.instrument) {
                Some(book) => Cow::Borrowed(book),
                None if allow_missing => Cow::Owned(BookEvent::new(
                    slot.instrument.clone(),
                    Vec::new(),
                    Vec::new(),
                )),
                None => continue,
            };
            let fair_value = match snapshot_for(&slot.valuation) {
                Some(fair_value) => fair_value,
                None if allow_missing => SignalSnapshot {
                    value: monte_signals::SignalValue::Number(f64::NAN),
                    is_valid: false,
                },
                None => continue,
            };
            // A missing configured input is invalid, never a request for the default.
            let optional_snapshot = |signal_id: &Option<SignalId>| {
                signal_id.as_ref().map(|signal_id| {
                    snapshot_for(signal_id).unwrap_or(SignalSnapshot {
                        value: monte_signals::SignalValue::Number(f64::NAN),
                        is_valid: false,
                    })
                })
            };
            let ctx = ActorContext {
                instrument_position: self.position_for_instrument(&slot.instrument),
                global_position: self.global_position_for_slot(slot),
                mode: self.effective_mode(),
                fair_value,
                bid_fair_value: optional_snapshot(&slot.bid_valuation),
                ask_fair_value: optional_snapshot(&slot.ask_valuation),
                edge_signal: optional_snapshot(&slot.edge_signal),
                book,
                tick_size: slot.tick_size,
                order_rules: slot.actor_order_rules(),
                can_cancel_pending_submit: slot.can_cancel_pending_submit,
                resting_orders: Cow::Borrowed(&slot.resting_orders),
                in_flight_ioc: slot.in_flight_ioc,
                submits_muted: self
                    .submit_muted_venues
                    .contains(crate::rate_limit_backoff::venue_of(&slot.instrument)),
                side_submits_muted: if self.submit_muted_sides.is_empty() {
                    [false, false]
                } else {
                    self.submit_muted_sides
                        .get(&(slot.actor.id().clone(), slot.instrument.clone()))
                        .copied()
                        .unwrap_or([false, false])
                },
            };

            let proposed = actor_intents(slot, &ctx, deliver_only);
            if deliver_only {
                continue;
            }
            let gated = proposed.into_iter().filter_map(|intent| {
                let intent = self.gate_intent_with_reference(intent, Some(&ctx.book), reference)?;
                self.gate_short_capacity(intent, slot, &mut projected_sell_quantities)
            });
            // Collecting an owning iterator lets Vec reuse the Actor's buffer.
            // Subsequent Actors append in order, sharing the same reservations.
            if intents.capacity() == 0 {
                *intents = gated.collect();
            } else {
                intents.extend(gated);
            }
        }
    }

    pub fn working_sell_quantity(&self) -> f64 {
        self.working_sell_quantities().values().sum()
    }

    /// Sell quantity per instrument that can still fill, across every Actor:
    /// resting sells, including those whose cancel the venue has not
    /// confirmed, and unanswered IOC sells. A sell leaves it only when the
    /// venue ends it, so a cancel sent this cycle frees nothing yet.
    pub fn working_sell_quantities(&self) -> BTreeMap<InstrumentId, f64> {
        let mut quantities = BTreeMap::new();
        for slot in &self.actors {
            *quantities.entry(slot.instrument.clone()).or_insert(0.0) +=
                working_sell_quantity_of(&slot.resting_orders) + slot.in_flight_ioc.sell;
        }
        quantities
    }

    pub fn gate_intent(
        &self,
        intent: OrderIntent,
        book: Option<&BookEvent>,
    ) -> Option<OrderIntent> {
        // Direct callers have no Signal snapshot. They can always cancel, but
        // cannot submit against a configured reference without its value.
        if let OrderIntent::SubmitLimit { instrument, .. }
        | OrderIntent::SubmitIoc { instrument, .. }
        | OrderIntent::ModifyLimit { instrument, .. } = &intent
            && self
                .actors
                .iter()
                .any(|slot| &slot.instrument == instrument && slot.order_reference_price.is_some())
        {
            return self.cancel_blocked_replacement(intent);
        }
        self.gate_intent_with_reference(intent, book, None)
    }

    fn gate_intent_with_reference(
        &self,
        intent: OrderIntent,
        book: Option<&BookEvent>,
        reference: Option<f64>,
    ) -> Option<OrderIntent> {
        let intent = match self.effective_mode() {
            StrategyMode::Normal => intent,
            StrategyMode::NormalPaused
            | StrategyMode::ReducePositionPaused
            | StrategyMode::NormalOutsideTradingHours
            | StrategyMode::ReducePositionOutsideTradingHours
            | StrategyMode::Stopped => match intent {
                OrderIntent::Cancel { .. }
                | OrderIntent::CancelAllForSide { .. }
                | OrderIntent::CancelOrder { .. }
                | OrderIntent::CancelAllForActor { .. } => return Some(intent),
                OrderIntent::SubmitLimit { .. }
                | OrderIntent::SubmitIoc { .. }
                | OrderIntent::ModifyLimit { .. } => return None,
            },
            StrategyMode::ReducePosition => match intent {
                OrderIntent::SubmitLimit {
                    ref instrument,
                    side,
                    ..
                }
                | OrderIntent::SubmitIoc {
                    ref instrument,
                    side,
                    ..
                }
                | OrderIntent::ModifyLimit {
                    ref instrument,
                    side,
                    ..
                } => {
                    if side_reduces_position(side, self.position_for_instrument(instrument)) {
                        intent
                    } else {
                        return None;
                    }
                }
                OrderIntent::Cancel { .. }
                | OrderIntent::CancelAllForSide { .. }
                | OrderIntent::CancelOrder { .. }
                | OrderIntent::CancelAllForActor { .. } => return Some(intent),
            },
        };
        crate::price_collar::gate_price_collar(self, intent, book, reference)
    }

    /// A blocked replacement never gets the acknowledgement that would
    /// normally trigger cancellation of the old quote.
    pub(crate) fn cancel_blocked_replacement(&self, intent: OrderIntent) -> Option<OrderIntent> {
        match intent {
            OrderIntent::SubmitLimit {
                actor_id,
                instrument,
                side,
                ..
            } => {
                let slot = self.actor_slot(&actor_id, &instrument)?;
                let cancelable = slot.actor.cancel_side_on_blocked_submit()
                    && slot.resting_orders.iter().any(|order| {
                        order.side == side
                            && match order.status {
                                monte_actors::ActorOrderStatus::Resting => true,
                                monte_actors::ActorOrderStatus::PendingSubmit => {
                                    slot.can_cancel_pending_submit
                                }
                                _ => false,
                            }
                    });
                // A rejected cancel can leave both the old quote and its
                // replacement resting even for a single-level Quoter.
                cancelable.then_some(OrderIntent::CancelAllForSide {
                    actor_id,
                    instrument,
                    side,
                })
            }
            OrderIntent::ModifyLimit {
                actor_id,
                instrument,
                side,
                ..
            } => Some(OrderIntent::Cancel {
                actor_id,
                instrument,
                side,
            }),
            _ => None,
        }
    }

    fn gate_short_capacity(
        &self,
        intent: OrderIntent,
        slot: &ActorSlot,
        projected_sell_quantities: &mut Option<BTreeMap<InstrumentId, f64>>,
    ) -> Option<OrderIntent> {
        let Some(max_short_position) = self.state.max_short_position else {
            return Some(intent);
        };

        let sell_quantity = match &intent {
            OrderIntent::SubmitLimit {
                side: Side::Sell,
                quantity,
                ..
            }
            | OrderIntent::SubmitIoc {
                side: Side::Sell,
                quantity,
                ..
            } => *quantity,
            OrderIntent::ModifyLimit {
                side: Side::Sell,
                quantity,
                ..
            } => {
                let existing = preferred_resting_quantity(slot, Side::Sell).unwrap_or(0.0);
                (*quantity - existing).max(0.0)
            }
            _ => return Some(intent),
        };

        // Only the first capacity-checked sell needs the working-order scan.
        // Later Actors must see earlier reservations from this same phase.
        let projected_sell_quantity = projected_sell_quantities
            .get_or_insert_with(|| self.working_sell_quantities())
            .entry(slot.instrument.clone())
            .or_insert(0.0);
        let next_projected_sell_quantity = *projected_sell_quantity + sell_quantity;
        let position = self.position_for_instrument(&slot.instrument);
        if short_exposure(position, next_projected_sell_quantity) > max_short_position {
            return self.cancel_blocked_replacement(intent);
        }

        *projected_sell_quantity = next_projected_sell_quantity;
        Some(intent)
    }

    fn global_position_for_slot(&self, slot: &ActorSlot) -> Option<f64> {
        let projector_id = slot.global_position_projector.as_ref()?;
        let output_index = slot.global_position_projector_output_index?;
        let projected_positions = self
            .global_position_projectors
            .get(projector_id)?
            .project(&self.positions_by_instrument);
        projected_positions.get(output_index).copied()
    }
}

/// Open sell quantity. A modify in flight lists its old and new orders, but
/// at most one of them ends up resting, so the pair counts as the larger.
fn working_sell_quantity_of(orders: &[RestingOrder]) -> f64 {
    let sells = || orders.iter().filter(|order| order.side == Side::Sell);
    if sells().any(|order| order.modify_group.is_some()) {
        // Several versions can be open locally even after their common
        // parent has left. Independent quotes must still count separately.
        #[expect(
            clippy::mutable_key_type,
            reason = "Only the immutable ID’s text rendering is cached"
        )]
        let mut groups = BTreeMap::new();
        let mut pending = 0.0;
        for order in sells() {
            let id = match &order.modify_group {
                Some(ModifyGroup::Shared(root)) => root,
                Some(ModifyGroup::AwaitingFill) => {
                    pending += order.remaining_quantity;
                    continue;
                }
                None => &order.internal_order_id,
            };
            let largest = groups.entry(id).or_insert(0.0_f64);
            *largest = largest.max(order.remaining_quantity);
        }
        return pending + groups.values().sum::<f64>();
    }
    let total: f64 = sells().map(|order| order.remaining_quantity).sum();
    let overlap: f64 = sells()
        .filter_map(|child| {
            let parent_id = child.parent_internal_order_id.as_ref()?;
            let parent = sells().find(|order| &order.internal_order_id == parent_id)?;
            Some(parent.remaining_quantity.min(child.remaining_quantity))
        })
        .sum();
    total - overlap
}

fn short_exposure(position: f64, working_sell_quantity: f64) -> f64 {
    (working_sell_quantity - position).max(0.0)
}

fn preferred_resting_quantity(slot: &ActorSlot, side: Side) -> Option<f64> {
    let order = preferred_resting_order(&slot.resting_orders, side)?;
    let Some(ModifyGroup::Shared(root)) = &order.modify_group else {
        return Some(order.remaining_quantity);
    };
    // The existing exposure already includes the largest version.
    Some(
        slot.resting_orders
            .iter()
            .filter(|other| {
                other.modify_group == order.modify_group
                    || (other.modify_group.is_none() && &other.internal_order_id == root)
            })
            .map(|other| other.remaining_quantity)
            .fold(order.remaining_quantity, f64::max),
    )
}

fn drawdown_params_from_config(config: &PnlMonitorParams) -> DrawdownParams {
    DrawdownParams::new(
        config.drawdown_reduce.unwrap_or(0.0),
        config.drawdown_shutdown.unwrap_or(0.0),
    )
    .with_pnl_mark_resume_delay_seconds(
        config
            .pnl_mark_resume_delay_seconds
            .unwrap_or(DEFAULT_PNL_VALUATION_RESUME_DELAY_SECONDS),
    )
}

fn build_global_position_projectors(
    configs: &[GlobalPositionProjectorConfig],
) -> Result<BTreeMap<String, GlobalPositionProjector>, StrategyBuildError> {
    let mut projectors = BTreeMap::new();
    for (index, config) in configs.iter().enumerate() {
        let owner = projector_owner(config, index);
        let id = config
            .id
            .clone()
            .ok_or_else(|| StrategyBuildError::MissingField {
                owner: format!("global_position_projectors[{index}]"),
                field: "id",
            })?;
        let projector_type =
            config
                .projector_type
                .clone()
                .ok_or_else(|| StrategyBuildError::MissingField {
                    owner: owner.clone(),
                    field: "type",
                })?;
        let projector = match projector_type.as_str() {
            "LinearProjector" => {
                GlobalPositionProjector::Linear(build_linear_projector(&config.params, &owner)?)
            }
            _ => {
                return Err(StrategyBuildError::InvalidField {
                    owner,
                    field: "type",
                    message: format!("unknown global position projector type {projector_type}"),
                });
            }
        };
        projectors.insert(id, projector);
    }
    Ok(projectors)
}

fn build_linear_projector(
    params: &Map<String, Value>,
    owner: &str,
) -> Result<LinearProjector, StrategyBuildError> {
    let instruments = required_string_array_param(params, owner, "instruments")?
        .into_iter()
        .map(InstrumentId::from)
        .collect::<Vec<_>>();
    let weights = required_numeric_array_param(params, owner, "weights")?;
    LinearProjector::new(instruments, weights).map_err(|message| StrategyBuildError::InvalidField {
        owner: owner.to_owned(),
        field: "weights",
        message,
    })
}

/// Positions are per instrument because instruments trade in different units.
fn starting_positions(
    options: &RuntimeBuildOptions,
) -> Result<BTreeMap<InstrumentId, f64>, StrategyBuildError> {
    for (instrument, position) in &options.starting_positions {
        if !position.is_finite() {
            return Err(StrategyBuildError::InvalidField {
                owner: "strategy".to_owned(),
                field: "starting_positions",
                message: format!("{instrument} starts at {position}, which is not finite"),
            });
        }
    }
    Ok(options.starting_positions.clone())
}

/// Whether a cancel answer leaves a side to decide again. A modify answers
/// for its parent too, and rechecking after some of those would resend a
/// refused modify at once, over and over, until the reject limit stops the
/// strategy. So this leaves out a side whose modify was refused because its
/// parent is not live, and a parent whose new order is still unanswered.
fn cancel_answer_needs_recheck(events: &[&ActorOrderEvent], orders: &[RestingOrder]) -> bool {
    events.iter().any(|answer| {
        matches!(
            answer.event,
            ActorOrderEventKind::CancelAccepted | ActorOrderEventKind::CancelRejected { .. }
        ) && !events.iter().any(|event| {
            event.side == answer.side && event.event == ActorOrderEventKind::ModifyParentNotLive
        }) && !orders.iter().any(|order| {
            order.status == ActorOrderStatus::PendingSubmit
                && order.parent_internal_order_id.as_ref() == Some(&answer.internal_order_id)
        })
    })
}

fn build_actor_slot(
    config: &ActorConfig,
    signal_ids: &BTreeSet<SignalId>,
    global_projectors: &BTreeMap<String, GlobalPositionProjector>,
    options: &RuntimeBuildOptions,
) -> Result<ActorSlot, StrategyBuildError> {
    let fields = config.fields();
    let owner = fields.id.to_string();
    let valuation = fields.valuation.clone();
    if !signal_ids.contains(&valuation) {
        return Err(StrategyBuildError::UnknownValuationSignal { owner, valuation });
    }
    if let Some(signal) = fields.baseline_edge_bps.signal()
        && !signal_ids.contains(signal)
    {
        return Err(StrategyBuildError::InvalidField {
            owner,
            field: "baseline_edge_bps",
            message: format!("unknown signal {signal}"),
        });
    }
    let (bid_valuation, ask_valuation) = side_valuations(config, signal_ids)?;
    let instrument = fields.instrument.clone();
    let global_projector_ref = optional_actor_global_projector_ref(&fields, global_projectors)?;
    let params = actor_params(&fields, config.as_quoter().is_some())?;
    let tick_size = options.tick_size_for(&instrument)?;
    let mut order_rules = options.order_rules_for(&instrument);
    // An Aggressor sends only IOC orders.
    if matches!(config, ActorConfig::Aggressor(_))
        && !venue_capabilities_for_instrument(&instrument).min_notional_covers_ioc
    {
        order_rules.min_notional = order_rules.min_notional.min(MIN_IOC_NOTIONAL);
    }
    // A configured size is sent as it is, so it must be one the venue takes.
    if !order_rules.meets_min_quantity(params.quantity) {
        return Err(StrategyBuildError::InvalidField {
            owner,
            field: "quantity",
            message: format!(
                "{} is under {instrument}'s minimum order quantity of {}",
                params.quantity, order_rules.min_quantity
            ),
        });
    }
    if !order_rules.is_on_grid(params.quantity) {
        return Err(StrategyBuildError::InvalidField {
            owner,
            field: "quantity",
            message: format!(
                "{} is not a whole number of {instrument}'s size units of {}",
                params.quantity,
                order_rules.size_units.map_or(0.0, |units| 1.0 / units)
            ),
        });
    }

    let order_quantity = params.quantity;
    let actor: Box<dyn Actor> = match config {
        ActorConfig::Quoter(quoter) => {
            let price_change_mode = quoter_price_change_mode(quoter.price_change_mode);
            let (num_levels, level_spacing) =
                quoter_levels(quoter, &owner, price_change_mode, tick_size)?;
            Box::new(
                monte_actors::Quoter::with_price_change_mode_prop_improve_and_post_only(
                    params,
                    finite(quoter.prop_maintain, &owner, "prop_maintain")?,
                    finite(quoter.prop_improve, &owner, "prop_improve")?,
                    price_change_mode,
                    quoter.post_only,
                )
                .with_levels(num_levels, level_spacing),
            )
        }
        ActorConfig::Aggressor(aggressor) => {
            if aggressor.global_reduce_only {
                let Some((projector, index)) = &global_projector_ref else {
                    return Err(StrategyBuildError::InvalidField {
                        owner,
                        field: "global_reduce_only",
                        message: "requires global_position_projector".to_owned(),
                    });
                };
                // The global position is an order size here, so it must be in
                // this instrument's units.
                if global_projectors[projector].output_instrument(*index) != Some(&instrument) {
                    return Err(StrategyBuildError::InvalidField {
                        owner,
                        field: "global_position_projector_output_index",
                        message: format!("must be {instrument}'s output with global_reduce_only"),
                    });
                }
            }
            Box::new(
                monte_actors::Aggressor::new(params)
                    .with_global_reduce_only(aggressor.global_reduce_only),
            )
        }
    };

    let mut slot = ActorSlot::new(actor, valuation, instrument, tick_size)
        .with_side_valuations(bid_valuation, ask_valuation)
        .with_actor_type(config.type_name())
        .with_order_rules(order_rules)
        .with_order_quantity(order_quantity);
    slot.edge_signal = fields.baseline_edge_bps.signal().cloned();
    slot.can_cancel_pending_submit = options
        .cancel_identifier_for(&slot.instrument)
        .can_cancel_pending_submit();
    if let Some((projector, output_index)) = global_projector_ref {
        slot = slot.with_global_position_projector(projector, output_index);
    }
    Ok(slot)
}

fn actor_params(
    fields: &ActorFields<'_>,
    is_quoter: bool,
) -> Result<monte_actors::ActorParams, StrategyBuildError> {
    let owner = fields.id.to_string();
    let quantity = finite(fields.quantity, &owner, "quantity")?;
    if !(quantity > 0.0) {
        // Iterations divide by it.
        return Err(StrategyBuildError::InvalidField {
            owner,
            field: "quantity",
            message: "must be positive".to_owned(),
        });
    }
    let mut params = monte_actors::ActorParams::new(
        fields.id.clone(),
        fields.instrument.clone(),
        quantity,
        iteration_limits(
            &fields.iterations,
            &owner,
            is_quoter,
            [
                "iterations_widen",
                "iterations_max",
                "prop_skew_entry_widen",
                "iterations_max_with_inflights",
            ],
        )?,
        fields
            .baseline_edge_bps
            .fixed()
            .map(|bps| finite(bps, &owner, "baseline_edge_bps"))
            .transpose()?,
        finite(fields.prop_skew_entry, &owner, "prop_skew_entry")?,
        finite(fields.prop_skew_exit, &owner, "prop_skew_exit")?,
    );
    if fields.global_position_projector.is_some() {
        params = params.with_global_skew(
            iteration_limits(
                &fields.global_iterations,
                &owner,
                is_quoter,
                [
                    "global_iterations_widen",
                    "global_iterations_max",
                    "prop_skew_global_entry_widen",
                    "global_iterations_max_with_inflights",
                ],
            )?,
            required(
                fields.prop_skew_global_entry,
                &owner,
                "prop_skew_global_entry",
            )?,
            required(
                fields.prop_skew_global_exit,
                &owner,
                "prop_skew_global_exit",
            )?,
        );
    } else if fields.any_global_field() {
        return Err(StrategyBuildError::InvalidField {
            owner,
            field: "global_position_projector",
            message: "required when global position params are set".to_owned(),
        });
    }
    Ok(params)
}

/// A Quoter's `[iterations_widen, iterations_max, entry widen]` limits; an Aggressor
/// reads `iterations_max` and `iterations_max_with_inflights`, which defaults to
/// `iterations_max`. Checked here too, since a config can be built without
/// validation: `iterations_max >= iterations_widen > 0`, widen non-negative and 0
/// when absent (no widening at `iterations_widen`), and
/// `iterations_max_with_inflights >= iterations_max`.
fn iteration_limits(
    config: &IterationConfig,
    owner: &str,
    is_quoter: bool,
    [iterations_widen, iterations_max, widen, with_inflights]: [&'static str; 4],
) -> Result<monte_actors::IterationLimits, StrategyBuildError> {
    let invalid = |field: &'static str, message: &str| StrategyBuildError::InvalidField {
        owner: owner.to_owned(),
        field,
        message: message.to_owned(),
    };
    let limit = required(config.iterations_max, owner, iterations_max)?;
    if !(limit > 0.0) {
        return Err(invalid(iterations_max, "must be positive"));
    }
    if !is_quoter {
        let with_inflights_limit = finite(
            config.iterations_max_with_inflights.unwrap_or(limit),
            owner,
            with_inflights,
        )?;
        if !(with_inflights_limit >= limit) {
            return Err(invalid(
                with_inflights,
                &format!("must be at least {iterations_max}"),
            ));
        }
        return Ok(
            monte_actors::IterationLimits::aggressor(limit).with_inflights(with_inflights_limit)
        );
    }
    let full_at = required(config.iterations_widen, owner, iterations_widen)?;
    let extra = finite(config.entry_widen.unwrap_or(0.0), owner, widen)?;
    if !(full_at > 0.0) {
        return Err(invalid(iterations_widen, "must be positive"));
    }
    if limit < full_at {
        return Err(invalid(
            iterations_max,
            &format!("must be at least {iterations_widen}"),
        ));
    }
    if !(extra >= 0.0) {
        return Err(invalid(widen, "must be non-negative"));
    }
    Ok(monte_actors::IterationLimits::quoter(full_at, limit, extra))
}

fn projector_owner(config: &GlobalPositionProjectorConfig, index: usize) -> String {
    config
        .id
        .as_ref()
        .cloned()
        .unwrap_or_else(|| format!("global_position_projectors[{index}]"))
}

/// A Quoter's optional `bid_valuation` and `ask_valuation`. Only a Quoter
/// quotes a side at a time, so any other Actor is refused them.
fn side_valuations(
    config: &ActorConfig,
    signal_ids: &BTreeSet<SignalId>,
) -> Result<(Option<SignalId>, Option<SignalId>), StrategyBuildError> {
    let fields = config.fields();
    for (field, side_valuation) in [
        ("bid_valuation", fields.bid_valuation),
        ("ask_valuation", fields.ask_valuation),
    ] {
        let Some(side_valuation) = side_valuation else {
            continue;
        };
        if config.as_quoter().is_none() {
            return Err(StrategyBuildError::InvalidField {
                owner: fields.id.to_string(),
                field,
                message: format!("only a Quoter takes {field}"),
            });
        }
        if !signal_ids.contains(side_valuation) {
            return Err(StrategyBuildError::InvalidField {
                owner: fields.id.to_string(),
                field,
                message: format!("unknown signal {side_valuation}"),
            });
        }
    }
    Ok((fields.bid_valuation.cloned(), fields.ask_valuation.cloned()))
}

/// A field that only some configs take, so it is optional in the config;
/// this one needs it.
fn required(
    value: Option<f64>,
    owner: &str,
    field: &'static str,
) -> Result<f64, StrategyBuildError> {
    let value = value.ok_or_else(|| StrategyBuildError::MissingField {
        owner: owner.to_owned(),
        field,
    })?;
    finite(value, owner, field)
}

fn finite(value: f64, owner: &str, field: &'static str) -> Result<f64, StrategyBuildError> {
    if !value.is_finite() {
        return Err(StrategyBuildError::InvalidNumericField {
            owner: owner.to_owned(),
            field,
        });
    }
    Ok(value)
}

fn required_string_array_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &'static str,
) -> Result<Vec<String>, StrategyBuildError> {
    let value = params
        .get(field)
        .ok_or_else(|| StrategyBuildError::MissingField {
            owner: owner.to_owned(),
            field,
        })?;
    let values = value
        .as_array()
        .ok_or_else(|| StrategyBuildError::InvalidField {
            owner: owner.to_owned(),
            field,
            message: "must be an array".to_owned(),
        })?;
    let mut strings = Vec::with_capacity(values.len());
    for value in values {
        let value = value
            .as_str()
            .ok_or_else(|| StrategyBuildError::InvalidField {
                owner: owner.to_owned(),
                field,
                message: "must contain only strings".to_owned(),
            })?;
        if value.is_empty() {
            return Err(StrategyBuildError::InvalidField {
                owner: owner.to_owned(),
                field,
                message: "must contain only non-empty strings".to_owned(),
            });
        }
        strings.push(value.to_owned());
    }
    Ok(strings)
}

fn required_numeric_array_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &'static str,
) -> Result<Vec<f64>, StrategyBuildError> {
    let value = params
        .get(field)
        .ok_or_else(|| StrategyBuildError::MissingField {
            owner: owner.to_owned(),
            field,
        })?;
    let values = value
        .as_array()
        .ok_or_else(|| StrategyBuildError::InvalidField {
            owner: owner.to_owned(),
            field,
            message: "must be an array".to_owned(),
        })?;
    values
        .iter()
        .map(|value| {
            value
                .as_f64()
                .filter(|value| value.is_finite())
                .ok_or_else(|| StrategyBuildError::InvalidNumericField {
                    owner: owner.to_owned(),
                    field,
                })
        })
        .collect()
}

fn optional_actor_global_projector_ref(
    fields: &ActorFields<'_>,
    global_projectors: &BTreeMap<String, GlobalPositionProjector>,
) -> Result<Option<(String, usize)>, StrategyBuildError> {
    let owner = fields.id.to_string();
    let Some(projector) = fields.global_position_projector else {
        return Ok(None);
    };
    let projector_config =
        global_projectors
            .get(projector)
            .ok_or_else(|| StrategyBuildError::InvalidField {
                owner: owner.clone(),
                field: "global_position_projector",
                message: format!("unknown global position projector {projector}"),
            })?;
    let output_index = fields
        .global_position_projector_output_index
        .ok_or_else(|| StrategyBuildError::MissingField {
            owner: owner.clone(),
            field: "global_position_projector_output_index",
        })? as usize;
    if output_index >= projector_config.output_len() {
        return Err(StrategyBuildError::InvalidField {
            owner,
            field: "global_position_projector_output_index",
            message: format!(
                "must be less than projector output length {}",
                projector_config.output_len()
            ),
        });
    }
    Ok(Some((projector.to_owned(), output_index)))
}

fn quoter_price_change_mode(mode: PriceChangeMode) -> QuoterPriceChangeMode {
    match mode {
        PriceChangeMode::CancelThenSubmit => QuoterPriceChangeMode::CancelThenSubmit,
        PriceChangeMode::CancelAndSubmit => QuoterPriceChangeMode::CancelAndSubmit,
        PriceChangeMode::SubmitThenCancel => QuoterPriceChangeMode::SubmitThenCancel,
        PriceChangeMode::Modify => QuoterPriceChangeMode::Modify,
    }
}

/// A Quoter's `num_levels` (default 1) and `level_spacing`. More than one
/// level needs a spacing; a spacing must be a whole number of ticks.
fn quoter_levels(
    quoter: &QuoterConfig,
    owner: &str,
    price_change_mode: QuoterPriceChangeMode,
    tick_size: f64,
) -> Result<(usize, Option<f64>), StrategyBuildError> {
    let invalid = |field, message: &str| StrategyBuildError::InvalidField {
        owner: owner.to_owned(),
        field,
        message: message.to_owned(),
    };
    if quoter.num_levels < 1 {
        return Err(invalid("num_levels", "must be a positive integer"));
    }
    let num_levels = quoter.num_levels as usize;
    let level_spacing = match quoter.level_spacing {
        None => None,
        Some(spacing) if spacing.is_finite() && spacing > 0.0 => Some(spacing),
        Some(_) => return Err(invalid("level_spacing", "must be a positive number")),
    };
    if let Some(spacing) = level_spacing {
        let ticks = spacing / tick_size;
        if ticks.round() < 1.0 || (ticks - ticks.round()).abs() > 1e-6 {
            return Err(invalid(
                "level_spacing",
                &format!("must be a multiple of the tick size {tick_size}"),
            ));
        }
    }
    if num_levels > 1 {
        if level_spacing.is_none() {
            return Err(invalid(
                "level_spacing",
                "is required when num_levels is greater than 1",
            ));
        }
        if price_change_mode == QuoterPriceChangeMode::Modify {
            return Err(invalid(
                "price_change_mode",
                "modify is not supported when num_levels is greater than 1",
            ));
        }
    }
    Ok((num_levels, level_spacing))
}

fn valuation_update(notifications: &[SignalNotification], id: &SignalId) -> SignalUpdate {
    // A packet can update the same signal more than once, including a
    // validity transition separate from a value update.
    let mut update = SignalUpdate::none();
    for notification in notifications {
        if notification.id == *id {
            update.combine(notification.update);
            if update.value_dirty && update.validity_changed {
                break;
            }
        }
    }
    update
}

fn signal_changed_for(signal_notifications: &[SignalNotification], signal_id: &SignalId) -> bool {
    signal_notifications.iter().any(|notification| {
        (notification.update.value_dirty || notification.update.validity_changed)
            && notification.id == *signal_id
    })
}

fn side_reduces_position(side: Side, position: f64) -> bool {
    match side {
        Side::Buy => position < 0.0,
        Side::Sell => position > 0.0,
    }
}
