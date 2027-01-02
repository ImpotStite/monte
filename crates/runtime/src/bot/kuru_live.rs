//! KURU2 order entry for the shared live loop in `live.rs`: startup, and the
//! safety venue that keeps cancels of orders already gone off chain.

use super::*;
use crate::order_rules::kuru2_order_rules;
use crate::{Kuru2PassiveFill, build_kuru_execution_limits};
use monte_strategy::OrderSizeRules;
use monte_venues::evm::fees::FeeCaps;
use monte_venues::kuru::KuruRpcTransactionClientConfig;
use monte_venues::kuru::v2::{Kuru2SlotConfirmer, Kuru2SlotConfirmerConfig, RpcKuru2SlotReader};

#[path = "kuru_reconcile.rs"]
pub(super) mod reconcile;

type KuruLiveClient = GuardedKuruExecutionClient<KuruAsyncExecutionClient>;
pub(super) type KuruLiveVenue = KuruLiveSafetyVenue<KuruLiveClient>;

/// Kuru sends are confirmed within a block or two, so a short grace is enough.
const KURU_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// How long a fill of ours that market data reports before the receipt naming
/// its order is held, measured on the local wall clock. A receipt follows its
/// block within about a second.
const KURU2_HELD_FILL_NS: u64 = 30_000_000_000;

/// Maximum number of unmatched fills held awaiting a receipt acceptance.
const KURU2_MAX_HELD_FILLS: usize = 256;

/// Build a KURU2 venue, sending its calls through Kuru Relay unless the
/// venue's `order_entry` is `direct`. Startup reads the market's scales,
/// resolves and checks the trading account, logs in to Relay, and, once every
/// check has passed, cancels the orders the account already rests in the
/// market. Returns the venue, its market's size rules, and how long graceful
/// shutdown waits for its cancels.
pub(super) fn kuru2_live_venue(
    venue: &VenueConfig,
) -> Result<(KuruLiveVenue, OrderSizeRules, Duration, String, u64), CliError> {
    let account_id = kuru2_account_id(venue)?;
    let tick_size = venue.tick_size();
    let order_entry = Kuru2OrderEntry::from_config(
        venue
            .as_kuru2()
            .and_then(|venue| venue.params.get("order_entry"))
            .and_then(|value| value.as_str()),
    )?;
    // A Relay trading key owns no account, so the config names the owner's.
    if order_entry == Kuru2OrderEntry::Relay && account_id.is_none() {
        return Err(CliError::Live(
            "venue.account_id is required for KURU2 through Kuru Relay: set it to the owner's \
             account, which kuru2_onboard prints"
                .into(),
        ));
    }
    let market = build_kuru_market(venue)?;
    let tx_config = KuruRpcTransactionClientConfig::from_env_with_key_over_fees(
        venue.private_key_env(),
        kuru2_config_fees(venue, FeeCaps::default()),
    )?;
    let primary_rpc_url = tx_config.rpc_url.clone();
    let mut tx_client = KuruRpcTransactionClient::try_new(tx_config)?;
    let chain_id = tx_client.chain_id();
    // Claim the signer's wallet before reading anything from chain.
    crate::wallet_lock::claim(&tx_client.address_hex())?;
    let params = fetch_kuru2_params(
        &tx_client,
        &market.market_address,
        account_id,
        Kuru2Gas::from_env_over(kuru2_config_gas(venue))?,
    )?;
    check_kuru2_tick_size(&params, tick_size)?;
    // Other keys may trade the same account, so claim it as well as the
    // signer: two strategies on one account would net into one balance.
    crate::wallet_lock::claim_account(&format!(
        "kuru2-{chain_id}-account-{}",
        params.kuru2.account_id
    ))?;
    // Each extra trading key is a wallet like the signer: lock it too.
    for wallet in connect_kuru2_order_entry(&mut tx_client, &params, order_entry)? {
        crate::wallet_lock::claim(&wallet)?;
    }
    cancel_kuru2_resting_at_startup(&mut tx_client, &params)?;
    let slot_reader = RpcKuru2SlotReader::from_client(&tx_client, &params)?;
    let slot_confirmer = Kuru2SlotConfirmer::spawn(
        slot_reader,
        std::sync::Arc::clone(&params.kuru2),
        Kuru2SlotConfirmerConfig::default(),
    );
    let order_rules = kuru2_order_rules(&params);
    let client = GuardedKuruExecutionClient::new(
        KuruAsyncExecutionClient::new(tx_client, params),
        build_kuru_execution_limits(venue)?,
    );
    Ok((
        KuruLiveSafetyVenue::with_slot_confirmer(
            KuruExecutionVenue::new(client, market),
            slot_confirmer,
        ),
        order_rules,
        KURU_SHUTDOWN_GRACE,
        primary_rpc_url,
        chain_id,
    ))
}

/// The defaults with `venue.gas` applied; the environment can still override
/// each limit (`Kuru2Gas::from_env_over`).
fn kuru2_config_gas(venue: &VenueConfig) -> Kuru2Gas {
    let mut gas = Kuru2Gas::default();
    let Some(config) = venue
        .as_kuru2()
        .and_then(|venue| venue.params.get("gas"))
        .and_then(serde_json::Value::as_object)
    else {
        return gas;
    };
    let limit = |key: &str| config.get(key).and_then(serde_json::Value::as_u64);
    gas.packed_base = limit("packed_base").unwrap_or(gas.packed_base);
    gas.packed_per_op = limit("packed_per_op").unwrap_or(gas.packed_per_op);
    gas.ioc = limit("ioc").unwrap_or(gas.ioc);
    gas
}

/// Fee caps from the environment, with each one it leaves unset taken from
/// `venue.max_fee_per_gas_gwei` / `venue.max_priority_fee_per_gas_gwei`. An
/// unset max-fee cap follows `eth_gasPrice` up to `DEFAULT_MAX_FEE_PER_GAS_WEI`,
/// and an unset priority fee defaults to `DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI`.
fn kuru2_config_fees(venue: &VenueConfig, env: FeeCaps) -> FeeCaps {
    let wei = |key: &str| {
        venue
            .as_kuru2()
            .and_then(|venue| venue.params.get(key))
            .and_then(serde_json::Value::as_f64)
            .map(|gwei| (gwei * 1e9).round() as u128)
    };
    FeeCaps {
        max_fee_per_gas_wei: env
            .max_fee_per_gas_wei
            .or_else(|| wei("max_fee_per_gas_gwei")),
        max_priority_fee_per_gas_wei: env
            .max_priority_fee_per_gas_wei
            .or_else(|| wei("max_priority_fee_per_gas_gwei")),
    }
}

/// The strategy's tick must be a whole number of chain ticks, or quotes it
/// rounds to would be refused by the contract.
fn check_kuru2_tick_size(
    params: &KuruOrderBookParams,
    tick_size: Option<f64>,
) -> Result<(), CliError> {
    let context = &params.kuru2;
    let tick_size =
        tick_size.ok_or_else(|| CliError::Live("venue.tick_size is required".into()))?;
    let raw = tick_size * params.price_precision as f64;
    let ticks = raw / context.tick_size as f64;
    if (ticks - ticks.round()).abs() > 1e-9 || ticks.round() < 1.0 {
        return Err(CliError::Live(format!(
            "venue.tick_size {tick_size} is not a multiple of the KURU2 tick {}",
            context.tick_size as f64 / params.price_precision as f64
        )));
    }
    Ok(())
}

struct HeldKuru2Fill {
    fill: Kuru2PassiveFill,
    /// Local wall-clock timestamp when this fill was held, used for expiry
    /// instead of the untrusted packet timestamp.
    held_at_ns: u64,
}

pub(super) struct KuruLiveSafetyVenue<C> {
    pub(super) inner: KuruExecutionVenue<C>,
    pub(super) live_venue_order_ids: BTreeSet<VenueOrderId>,
    client_venue_order_ids: BTreeMap<InternalOrderId, VenueOrderId>,
    /// Limit price recorded when each order is submitted, so held passive
    /// fills released on acceptance undergo the same two-sided price check as
    /// directly matched KURU2 market-data fills.
    submitted_order_prices: BTreeMap<InternalOrderId, f64>,
    /// Orders whose fill is on its way to the strategy (from market data or
    /// released held fills). Used only once an order is confirmed gone from
    /// `live_venue_order_ids` to choose `OrderAlreadyFilled` over `Expired`.
    filled_by_packet: BTreeSet<VenueOrderId>,
    pending_events: VecDeque<TimedOrderEvent>,
    pending_action_lifecycle_timestamps: VecDeque<TimedActionLifecycle>,
    /// KURU2 fills of ours market data reported before the receipt that gives
    /// their order its id: an order placed and filled in one block.
    held_fills: Vec<HeldKuru2Fill>,
    /// On-demand RPC confirmation (`getOrderId`) before freeing slots or
    /// suppressing cancels from market data.
    slot_confirmer: Option<Kuru2SlotConfirmer>,
    /// Periodic in-run reconciliation against an independent second RPC.
    reconciler: Option<reconcile::Kuru2Reconciler>,
    /// The first held fill that did not fit its order; see
    /// `begin_shutdown`.
    rejected_fill: Option<ExecutionError>,
    shutting_down: bool,
}

impl<C> KuruLiveSafetyVenue<C> {
    #[cfg(test)]
    pub(super) fn new(inner: KuruExecutionVenue<C>) -> Self {
        Self::build(inner, None)
    }

    pub(super) fn with_slot_confirmer(
        inner: KuruExecutionVenue<C>,
        slot_confirmer: Kuru2SlotConfirmer,
    ) -> Self {
        Self::build(inner, Some(slot_confirmer))
    }

    fn build(inner: KuruExecutionVenue<C>, slot_confirmer: Option<Kuru2SlotConfirmer>) -> Self {
        Self {
            inner,
            live_venue_order_ids: BTreeSet::new(),
            client_venue_order_ids: BTreeMap::new(),
            submitted_order_prices: BTreeMap::new(),
            filled_by_packet: BTreeSet::new(),
            pending_events: VecDeque::new(),
            pending_action_lifecycle_timestamps: VecDeque::new(),
            held_fills: Vec::new(),
            slot_confirmer,
            reconciler: None,
            rejected_fill: None,
            shutting_down: false,
        }
    }

    pub(super) fn attach_reconciler(&mut self, reconciler: reconcile::Kuru2Reconciler) {
        self.reconciler = Some(reconciler);
    }

    /// When graceful shutdown begins, stop and detach the reconciler, and no
    /// longer fail the health check for a rejected held fill. Both stop
    /// trading, but neither says that order entry is down, so neither may keep
    /// the shutdown cancels from going out.
    pub(super) fn begin_shutdown(&mut self) {
        self.shutting_down = true;
        if let Some(reconciler) = self.reconciler.take() {
            reconciler.stop();
        }
    }

    /// The held fill that was rejected, for the shutdown summary: the strategy
    /// did not count it, so its position may be wrong.
    pub(super) fn rejected_fill(&self) -> Option<&ExecutionError> {
        self.rejected_fill.as_ref()
    }

    pub(super) fn sync_tracked_state(
        &mut self,
        position: f64,
        open_venue_order_ids: BTreeSet<u64>,
    ) {
        self.filled_by_packet.retain(|id| {
            self.live_venue_order_ids.contains(id)
                || id
                    .as_str()
                    .parse::<u64>()
                    .is_ok_and(|numeric| open_venue_order_ids.contains(&numeric))
        });
        if let Some(reconciler) = &self.reconciler {
            reconciler.update_state(position, open_venue_order_ids);
        }
    }

    /// Drop held fills older than [`KURU2_HELD_FILL_NS`] on the local wall clock.
    pub(super) fn prune_expired_held_fills(&mut self, wall_now_ns: u64) {
        self.held_fills.retain(|entry| {
            let keep = wall_now_ns.saturating_sub(entry.held_at_ns) <= KURU2_HELD_FILL_NS;
            if !keep {
                monte_venues::events::fill_discarded(
                    "kuru2",
                    format_args!(
                        "fill {} of our order {}: no acceptance named it within {}s",
                        entry.fill.fill_id,
                        entry.fill.venue_order_id,
                        KURU2_HELD_FILL_NS / 1_000_000_000
                    ),
                );
            }
            keep
        });
    }

    /// Hold `fills` until an acceptance names their order, expiring old entries
    /// on local wall-clock time `wall_now_ns` and capping the held list.
    pub(super) fn hold_fills(&mut self, fills: Vec<Kuru2PassiveFill>, wall_now_ns: u64) {
        self.prune_expired_held_fills(wall_now_ns);
        self.held_fills
            .extend(fills.into_iter().map(|fill| HeldKuru2Fill {
                fill,
                held_at_ns: wall_now_ns,
            }));
        if self.held_fills.len() > KURU2_MAX_HELD_FILLS {
            let drop_count = self.held_fills.len() - KURU2_MAX_HELD_FILLS;
            monte_venues::events::fill_discarded(
                "kuru2",
                format_args!(
                    "held fills exceeded cap {KURU2_MAX_HELD_FILLS}; dropping {drop_count} oldest"
                ),
            );
            self.held_fills.drain(..drop_count);
        }
    }

    /// Follow each acceptance — after any taker fills for that order
    /// immediately following it in the same receipt — with the fills held for
    /// its order. Returns the orders those fills claimed left the book so the
    /// caller can confirm their removal via RPC before freeing their slots.
    fn release_held_fills(&mut self, events: Vec<TimedOrderEvent>) -> Vec<VenueOrderId> {
        let mut gone = Vec::new();
        let mut pending_release: Option<(InternalOrderId, VenueOrderId)> = None;
        for timed_event in events {
            let is_same_order_fill = pending_release.as_ref().is_some_and(|(id, _)| {
                matches!(
                    &timed_event.event,
                    OrderEvent::Filled { internal_order_id, .. } if internal_order_id == id
                )
            });
            if !is_same_order_fill
                && let Some((internal_order_id, venue_order_id)) = pending_release.take()
            {
                self.flush_held_fills(internal_order_id, venue_order_id, &mut gone);
            }
            if let OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } = &timed_event.event
                && !self.held_fills.is_empty()
            {
                pending_release = Some((internal_order_id.clone(), venue_order_id.clone()));
            }
            self.pending_events.push_back(timed_event);
        }
        if let Some((internal_order_id, venue_order_id)) = pending_release.take() {
            self.flush_held_fills(internal_order_id, venue_order_id, &mut gone);
        }
        gone
    }

    fn flush_held_fills(
        &mut self,
        internal_order_id: InternalOrderId,
        venue_order_id: VenueOrderId,
        gone: &mut Vec<VenueOrderId>,
    ) {
        let (released, held): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held_fills)
            .into_iter()
            .partition(|entry| entry.fill.venue_order_id == venue_order_id);
        self.held_fills = held;
        let order_price = self.submitted_order_prices.get(&internal_order_id).copied();
        for entry in released {
            let fill = entry.fill;
            if let Some(limit_price) = order_price
                && (!fill.price.is_finite()
                    || fill.price <= 0.0
                    || (fill.price - limit_price).abs()
                        > crate::kuru2_passive_price_slack(limit_price)
                    || !fill.has_bounded_fee())
            {
                let message = format!(
                    "KURU2 rejected held fill {} of {internal_order_id}: price {} / fee {} \
                     inconsistent with order limit price {limit_price}",
                    fill.fill_id, fill.price, fill.fee_quote
                );
                monte_venues::events::fill_discarded("kuru2", &message);
                self.rejected_fill
                    .get_or_insert_with(|| ExecutionError::new(message));
                continue;
            }
            eprintln!(
                "KURU2 applying fill {} of {internal_order_id}, reported before its acceptance",
                fill.fill_id
            );
            if fill.left_book {
                gone.push(venue_order_id.clone());
            }
            self.pending_events.push_back(TimedOrderEvent::untimed(
                fill.filled(internal_order_id.clone()),
            ));
        }
    }

    /// Observe market data removals for our resting orders and ask the
    /// strategy's own RPC to confirm them before freeing slots or suppressing
    /// cancels. Unconfirmed market-data packets never free a slot or suppress
    /// a cancel on their own.
    pub(super) fn apply_market_data_packet(&mut self, packet: &MarketDataPacket)
    where
        C: KuruExecutionClient,
    {
        for update in packet.updates() {
            if update.instrument() != &self.inner.market().instrument {
                continue;
            }
            if let Some(order_update) = update.as_order_book_update()
                && order_update.order_qty_after <= f64::EPSILON
            {
                let venue_order_id = VenueOrderId::from(order_update.order_id.as_str());
                if !self.live_venue_order_ids.contains(&venue_order_id) {
                    continue;
                }
                if matches!(
                    update.payload,
                    monte_engine::MarketDataUpdatePayload::TradeOrder(_)
                ) {
                    self.filled_by_packet.insert(venue_order_id.clone());
                }
                if let Some(confirmer) = &self.slot_confirmer {
                    confirmer.request_slot_confirm(&venue_order_id);
                }
            }
        }
    }

    fn record_order_event(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } => {
                self.submitted_order_prices.remove(internal_order_id);
                self.live_venue_order_ids.insert(venue_order_id.clone());
                self.client_venue_order_ids
                    .insert(internal_order_id.clone(), venue_order_id.clone());
            }
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            }
            | OrderEvent::Expired {
                internal_order_id, ..
            }
            | OrderEvent::Rejected {
                internal_order_id, ..
            } => self.forget_client_order(internal_order_id),
            _ => {}
        }
    }

    fn forget_client_order(&mut self, internal_order_id: &InternalOrderId) {
        self.submitted_order_prices.remove(internal_order_id);
        if let Some(venue_order_id) = self.client_venue_order_ids.remove(internal_order_id) {
            self.live_venue_order_ids.remove(&venue_order_id);
            self.filled_by_packet.remove(&venue_order_id);
        }
    }

    /// Answer, rather than send, a cancel for an order already confirmed absent
    /// from the book (never rested, ended by a receipt, or confirmed gone via
    /// RPC). If market data reported a trade for that order, refuse the cancel
    /// as already filled so it stays valid once the fill lands; otherwise
    /// expire it. Orders still in `live_venue_order_ids` are sent to chain.
    fn suppress_absent_cancel(&mut self, request: &CancelOrderRequest) -> bool {
        let Some(venue_order_id) = request.venue_order_id.as_ref() else {
            return false;
        };
        if self.live_venue_order_ids.contains(venue_order_id) {
            return false;
        }
        eprintln!(
            "kuru suppressing cancel for {} venue_order_id={} because it is absent from the local order book",
            request.internal_order_id, venue_order_id
        );
        let was_filled = self.filled_by_packet.remove(venue_order_id);
        self.forget_client_order(&request.internal_order_id);
        let internal_order_id = request.internal_order_id.clone();
        let event = if was_filled {
            // The reason a receipt gives a cancel of an emptied slot, so the
            // answer here is the one the order would have got from chain.
            OrderEvent::CancelRejected {
                timestamp: request.timestamp,
                internal_order_id: internal_order_id.clone(),
                reason: RejectReason::OrderAlreadyFilled,
                transaction_hash: None,
            }
        } else {
            OrderEvent::Expired {
                timestamp: request.timestamp,
                internal_order_id: internal_order_id.clone(),
                transaction_hash: None,
            }
        };
        self.pending_events
            .push_back(TimedOrderEvent::untimed(event));
        self.pending_action_lifecycle_timestamps
            .push_back(TimedActionLifecycle::new(
                internal_order_id,
                ActionLifecycleTimestamps::default(),
            ));
        true
    }

    fn poll_events(&mut self) -> Vec<TimedOrderEvent> {
        let events = self.pending_events.drain(..).collect::<Vec<_>>();
        for timed_event in events.iter() {
            self.record_order_event(&timed_event.event);
        }
        events
    }
}

impl<C: KuruExecutionClient> ExecutionVenue for KuruLiveSafetyVenue<C> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        let id = request.internal_order_id.clone();
        let price = request.price;
        self.inner.submit(request)?;
        self.submitted_order_prices.insert(id, price);
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        if self.suppress_absent_cancel(&request) {
            return Ok(());
        }
        self.inner.cancel(request)
    }

    /// A replace's cancel can be for an order already gone, so replaces are
    /// split here, before absent cancels are expired locally.
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        // Validate before splitting a replace so its parent stays live on error.
        for request in requests {
            request.validate_post_only()?;
        }
        let mut completed = Vec::new();
        let requests: Vec<OrderRequest> = split_replaces(requests)
            .iter()
            .filter(|request| {
                if let OrderRequest::Cancel(cancel) = request
                    && self.suppress_absent_cancel(cancel)
                {
                    completed.push(cancel.internal_order_id.clone());
                    return false;
                }
                true
            })
            .cloned()
            .collect();
        for request in &requests {
            if let OrderRequest::Submit(submit) = request {
                self.submitted_order_prices
                    .insert(submit.internal_order_id.clone(), submit.price);
            }
        }
        self.inner.send_batch(&requests).map_err(|mut error| {
            error.sent_internal_order_ids.extend(completed);
            error
        })
    }

    /// As [`Self::send_batch`]: cancels of orders already gone are answered
    /// here, and the rest go on to the venue's own `cancel_all`.
    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        let mut completed = Vec::new();
        let cancels: Vec<CancelOrderRequest> = cancels
            .into_iter()
            .filter(|cancel| {
                if self.suppress_absent_cancel(cancel) {
                    completed.push(cancel.internal_order_id.clone());
                    return false;
                }
                true
            })
            .collect();
        if cancels.is_empty() {
            return Ok(());
        }
        self.inner.cancel_all(cancels).map_err(|mut error| {
            error.sent_internal_order_ids.extend(completed);
            error
        })
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.poll_with_timing()
            .into_iter()
            .map(|timed_event| timed_event.event)
            .collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        let events = self.inner.poll_with_timing();
        let held_gone = self.release_held_fills(events);
        let events = self.poll_events();
        // After the acceptances are recorded, which mark these orders resting:
        // ask our own RPC to confirm the held fill's removal before freeing
        // the slot or suppressing any cancel.
        if !held_gone.is_empty() {
            for venue_order_id in &held_gone {
                self.filled_by_packet.insert(venue_order_id.clone());
                if let Some(confirmer) = &self.slot_confirmer {
                    confirmer.request_slot_confirm(venue_order_id);
                }
            }
        }
        if let Some(confirmer) = &mut self.slot_confirmer {
            let confirmed = confirmer.drain_confirmed_gone();
            if !confirmed.is_empty() {
                for venue_order_id in &confirmed {
                    self.live_venue_order_ids.remove(venue_order_id);
                }
                self.inner.client_mut().on_venue_orders_gone(&confirmed);
            }
        }
        events
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.inner.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        let mut actions = self
            .pending_action_lifecycle_timestamps
            .drain(..)
            .collect::<Vec<_>>();
        actions.extend(self.inner.poll_action_lifecycle_timestamps());
        actions
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        if let Some(error) = &self.rejected_fill
            && !self.shutting_down
        {
            return Err(error.clone());
        }
        if let Some(reconciler) = self.reconciler.as_mut() {
            reconciler.check_health()?;
        }
        self.inner.check_health()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kuru2_venue(extra: serde_json::Value) -> VenueConfig {
        let mut venue = serde_json::json!({
            "type": "Kuru2",
            "instrument": "KURU2.MONUSDC",
            "market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
            "order_entry": "direct",
        });
        venue
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(venue).unwrap()
    }

    #[test]
    fn venue_gas_replaces_only_the_limits_it_names() {
        assert_eq!(
            kuru2_config_gas(&kuru2_venue(serde_json::json!({}))),
            Kuru2Gas::default()
        );
        let gas = kuru2_config_gas(&kuru2_venue(
            serde_json::json!({"gas": {"packed_base": 260_000}}),
        ));
        assert_eq!(
            gas,
            Kuru2Gas {
                packed_base: 260_000,
                ..Kuru2Gas::default()
            }
        );
    }

    /// Config fee caps fill only what the environment leaves unset; gwei
    /// convert to whole wei.
    #[test]
    fn venue_fee_caps_fill_what_the_environment_leaves_unset() {
        let venue = kuru2_venue(serde_json::json!({
            "max_fee_per_gas_gwei": 250,
            "max_priority_fee_per_gas_gwei": 2.5,
        }));
        assert_eq!(
            kuru2_config_fees(&venue, FeeCaps::default()),
            FeeCaps::fixed(250_000_000_000, 2_500_000_000)
        );
        let env = FeeCaps {
            max_fee_per_gas_wei: None,
            max_priority_fee_per_gas_wei: Some(7),
        };
        assert_eq!(
            kuru2_config_fees(&venue, env),
            FeeCaps::fixed(250_000_000_000, 7)
        );
        assert_eq!(
            kuru2_config_fees(&kuru2_venue(serde_json::json!({})), FeeCaps::default()),
            FeeCaps::default()
        );
        // Priority fee above the 500 gwei default ceiling requires a matching max_fee.
        let high_prio_only = kuru2_venue(serde_json::json!({
            "max_priority_fee_per_gas_gwei": 600,
        }));
        assert!(
            kuru2_config_fees(&high_prio_only, FeeCaps::default())
                .validate()
                .is_err()
        );
        let high_both = kuru2_venue(serde_json::json!({
            "max_fee_per_gas_gwei": 800,
            "max_priority_fee_per_gas_gwei": 600,
        }));
        assert!(
            kuru2_config_fees(&high_both, FeeCaps::default())
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn reconciler_fatal_surfaces_in_check_health_and_detaches_on_shutdown() {
        struct HealthyClient;
        impl KuruExecutionClient for HealthyClient {
            fn submit_limit(
                &mut self,
                _request: KuruLimitOrderRequest,
            ) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn submit_ioc(&mut self, _request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn cancel_order(
                &mut self,
                _request: KuruCancelOrderRequest,
            ) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
                Vec::new()
            }
        }

        let market = build_kuru_market(&kuru2_venue(serde_json::json!({}))).unwrap();
        let mut venue = KuruLiveSafetyVenue::new(KuruExecutionVenue::new(HealthyClient, market));
        let reconciler = reconcile::Kuru2Reconciler::for_test_fatal("balance drifted");
        venue.attach_reconciler(reconciler);

        // Fatal error from reconciler stops live trading.
        let err = venue.check_health().unwrap_err();
        assert!(
            err.message().contains("balance drifted"),
            "{}",
            err.message()
        );

        // Once shutdown begins, the reconciler is detached so healthy
        // order-entry cancels are not aborted.
        venue.begin_shutdown();
        assert!(venue.check_health().is_ok());
    }

    #[test]
    fn held_fills_are_capped_at_max_and_drop_oldest() {
        #[derive(Default)]
        struct NoopClient;
        impl KuruExecutionClient for NoopClient {
            fn submit_limit(&mut self, _: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn submit_ioc(&mut self, _: KuruIocOrderRequest) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn cancel_order(&mut self, _: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
                Vec::new()
            }
        }
        let inner = KuruExecutionVenue::new(
            NoopClient,
            monte_venues::kuru::KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        let fills: Vec<Kuru2PassiveFill> = (0..KURU2_MAX_HELD_FILLS + 10)
            .map(|i| Kuru2PassiveFill {
                venue_order_id: VenueOrderId::from(i.to_string()),
                timestamp: u64::MAX,
                fill_id: format!("kuru2:{i}"),
                side: monte_core::Side::Buy,
                price: 100.0,
                quantity: 1.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            })
            .collect();
        venue.hold_fills(fills, 1_000);
        assert_eq!(venue.held_fills.len(), KURU2_MAX_HELD_FILLS);
        assert_eq!(
            venue.held_fills[0].fill.venue_order_id,
            VenueOrderId::from("10")
        );
        // Pruning past KURU2_HELD_FILL_NS drops them all despite fill.timestamp == u64::MAX.
        venue.prune_expired_held_fills(1_000 + KURU2_HELD_FILL_NS + 1);
        assert!(venue.held_fills.is_empty());
    }

    #[test]
    fn held_fill_off_limit_price_is_rejected_and_sync_prunes_filled_by_packet() {
        #[derive(Default)]
        struct QueuedClient {
            events: VecDeque<KuruOrderEvent>,
        }
        impl KuruExecutionClient for QueuedClient {
            fn submit_limit(&mut self, _: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn submit_ioc(&mut self, _: KuruIocOrderRequest) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn cancel_order(&mut self, _: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
                Ok(())
            }
            fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
                self.events.drain(..).collect()
            }
        }
        let inner = KuruExecutionVenue::new(
            QueuedClient::default(),
            monte_venues::kuru::KuruMarket::new("KURU2.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);

        // Submit a Sell limit order at 100.0.
        venue
            .submit(SubmitOrderRequest {
                timestamp: 1,
                internal_order_id: "sell-1".into(),
                actor_id: "Quoter:q".into(),
                instrument: "KURU2.TEST".into(),
                side: monte_core::Side::Sell,
                order_type: monte_core::OrderType::Limit,
                time_in_force: monte_core::TimeInForce::Gtc,
                post_only: true,
                price: 100.0,
                quantity: 1.0,
                reference_price: None,
            })
            .unwrap();

        // Inject a forged better-than-limit held fill at price 1e9 before Accepted arrives.
        venue.hold_fills(
            vec![Kuru2PassiveFill {
                venue_order_id: VenueOrderId::from("77"),
                timestamp: 2,
                fill_id: "kuru2:forged".to_owned(),
                side: monte_core::Side::Sell,
                price: 1_000_000_000.0,
                quantity: 1.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: true,
            }],
            2,
        );
        venue
            .inner
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 3,
                internal_order_id: "sell-1".into(),
                venue_order_id: VenueOrderId::from("77"),
                transaction_hash: None,
            });

        // Only Accepted is emitted; the forged held fill is dropped and check_health fails.
        let events = venue.poll();
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0], OrderEvent::Accepted { .. }));
        assert!(venue.submitted_order_prices.is_empty());
        let err = venue.check_health().unwrap_err();
        assert!(err.message().contains("rejected held fill"), "got {err}");

        // filled_by_packet entries for closed orders are pruned on sync_tracked_state.
        venue.filled_by_packet.insert(VenueOrderId::from("88"));
        venue.filled_by_packet.insert(VenueOrderId::from("77"));
        venue.sync_tracked_state(0.0, BTreeSet::new());
        assert!(!venue.filled_by_packet.contains(&VenueOrderId::from("88")));
        assert!(venue.filled_by_packet.contains(&VenueOrderId::from("77")));
    }
}
