use monte_actors::OrderIntent;
use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{LiveOrder, RejectKind, RejectReason};
use std::collections::{BTreeMap, VecDeque};

const NANOS_PER_SECOND: Timestamp = 1_000_000_000;
const QUANTITY_SCALE: f64 = 1_000_000_000.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmitRejectPolicyConfig {
    pub same_intent_cooldown_ns: Timestamp,
    pub side_reject_threshold: usize,
    pub side_reject_window_ns: Timestamp,
    pub side_cooldown_ns: Timestamp,
    /// Rejects for one actor and instrument within the window that stop the
    /// strategy. Expected rejects do not count: a fast market makes bursts
    /// of them with nothing wrong.
    pub actor_reject_threshold: usize,
    pub actor_reject_window_ns: Timestamp,
    pub stop_strategy_on_actor_threshold: bool,
    /// Rejects of one kind in a row on one actor's side, with no submit on
    /// that side accepted since, that stop the strategy. The cooldowns above
    /// slow a stuck side to a few attempts a minute, which never reaches a
    /// burst threshold; a count that only an accepted order resets reaches
    /// this however slowly the side retries.
    pub consecutive_reject_limits: ConsecutiveRejectLimits,
}

/// How many rejects of each kind in a row stop the strategy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsecutiveRejectLimits {
    /// The same order fails a local check the same way every time.
    pub local_check: usize,
    /// Routine for a market maker, so only a long run is a problem: the
    /// venue, or our view of it, is wrong.
    pub expected: usize,
    pub unexpected: usize,
    pub unknown_outcome: usize,
}

impl ConsecutiveRejectLimits {
    /// A local check fails the same way every time, so three in a row is
    /// already a stuck loop. Expected and unexpected rejects come in runs
    /// during normal trading (crossing post-only quotes, undecoded reverts),
    /// so their limits sit well above those runs while still stopping a side
    /// that never succeeds. A dropped connection resolves within a few
    /// attempts.
    pub fn live() -> Self {
        Self {
            local_check: 3,
            expected: 50,
            unexpected: 25,
            unknown_outcome: 10,
        }
    }

    pub fn limit(&self, kind: RejectKind) -> usize {
        match kind {
            RejectKind::LocalCheck => self.local_check,
            RejectKind::Expected => self.expected,
            RejectKind::Unexpected => self.unexpected,
            RejectKind::UnknownOutcome => self.unknown_outcome,
        }
    }
}

impl SubmitRejectPolicyConfig {
    pub fn minimal_live() -> Self {
        Self {
            same_intent_cooldown_ns: 5 * NANOS_PER_SECOND,
            side_reject_threshold: 3,
            side_reject_window_ns: 10 * NANOS_PER_SECOND,
            side_cooldown_ns: 30 * NANOS_PER_SECOND,
            actor_reject_threshold: 6,
            actor_reject_window_ns: 10 * NANOS_PER_SECOND,
            stop_strategy_on_actor_threshold: true,
            consecutive_reject_limits: ConsecutiveRejectLimits::live(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SubmitRejectPolicyAction {
    /// Why the strategy stops, if it does.
    pub stop_reason: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct SubmitRejectPolicy {
    config: SubmitRejectPolicyConfig,
    default_tick_size: f64,
    tick_sizes: BTreeMap<InstrumentId, f64>,
    same_intent_blocked_until: BTreeMap<SubmitFingerprint, Timestamp>,
    side_rejects: BTreeMap<SubmitSideKey, VecDeque<Timestamp>>,
    side_blocked_until: BTreeMap<SubmitSideKey, Timestamp>,
    actor_rejects: BTreeMap<SubmitActorInstrumentKey, VecDeque<Timestamp>>,
    /// Rejects of each kind in a row on each side, since its last accepted
    /// submit.
    consecutive_rejects: BTreeMap<(SubmitSideKey, RejectKind), usize>,
}

impl SubmitRejectPolicy {
    pub fn new(
        config: SubmitRejectPolicyConfig,
        default_tick_size: f64,
        tick_sizes: BTreeMap<InstrumentId, f64>,
    ) -> Self {
        Self {
            config,
            default_tick_size,
            tick_sizes,
            same_intent_blocked_until: BTreeMap::new(),
            side_rejects: BTreeMap::new(),
            side_blocked_until: BTreeMap::new(),
            actor_rejects: BTreeMap::new(),
            consecutive_rejects: BTreeMap::new(),
        }
    }

    /// Active side blocks at `timestamp`, keyed by `(actor_id, instrument)` as
    /// `[buy_blocked, sell_blocked]`.
    pub fn blocked_sides(
        &self,
        timestamp: Timestamp,
    ) -> BTreeMap<(ActorId, InstrumentId), [bool; 2]> {
        let mut blocked: BTreeMap<(ActorId, InstrumentId), [bool; 2]> = BTreeMap::new();
        for (key, until) in &self.side_blocked_until {
            if timestamp < *until
                && let Some(slot) = blocked
                    .entry((key.actor_id.clone(), key.instrument.clone()))
                    .or_default()
                    .get_mut(key.side as usize)
            {
                *slot = true;
            }
        }
        blocked
    }

    /// Drop side blocks whose cooldown has ended by `timestamp`. Returns
    /// `true` if at least one side block was released.
    pub fn release_side_blocks(&mut self, timestamp: Timestamp) -> bool {
        let before = self.side_blocked_until.len();
        self.side_blocked_until
            .retain(|_, until| timestamp < *until);
        self.side_blocked_until.len() < before
    }

    /// The earliest active side-block expiry, so the engine can schedule a
    /// cycle when a blocked side is free to quote again.
    pub fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.side_blocked_until.values().copied().min()
    }

    /// Only these two maps can block an intent. Skip fingerprinting the
    /// batch when both are empty, even if reject counters remain.
    pub fn has_blocks(&self) -> bool {
        !self.same_intent_blocked_until.is_empty() || !self.side_blocked_until.is_empty()
    }

    pub fn allows_intent(&mut self, intent: &OrderIntent, timestamp: Timestamp) -> bool {
        if let OrderIntent::ModifyLimit {
            actor_id,
            instrument,
            side,
            price,
            quantity,
        } = intent
        {
            // A modify submits a GTC limit with the old order's post-only
            // flag, which the intent does not carry, so a matching reject with
            // either flag blocks it.
            return [false, true].into_iter().all(|post_only| {
                let fingerprint = self.fingerprint(
                    actor_id,
                    instrument,
                    *side,
                    OrderType::Limit,
                    TimeInForce::Gtc,
                    post_only,
                    *price,
                    *quantity,
                );
                self.allows_fingerprint(&fingerprint, timestamp)
            });
        }
        let Some(fingerprint) = self.fingerprint_for_intent(intent) else {
            return true;
        };
        self.allows_fingerprint(&fingerprint, timestamp)
    }

    fn allows_fingerprint(
        &mut self,
        fingerprint: &SubmitFingerprint,
        timestamp: Timestamp,
    ) -> bool {
        if blocked_until(&mut self.same_intent_blocked_until, fingerprint, timestamp) {
            return false;
        }
        let side_key = SubmitSideKey::from(fingerprint);
        !blocked_until(&mut self.side_blocked_until, &side_key, timestamp)
    }

    /// A submit on `order`'s side was accepted: the side is working again.
    pub fn record_accepted_order(&mut self, order: &LiveOrder) {
        let side_key = SubmitSideKey::from(&self.fingerprint_for_order(order));
        self.consecutive_rejects
            .retain(|(side, _), _| *side != side_key);
    }

    /// Count `order`'s reject, and hold back what it calls for: the
    /// identical submit, the side after a burst, and the strategy after a
    /// run of one kind with nothing accepted, or after a burst of rejects
    /// other than expected ones on the actor. A replace whose parent had
    /// already left the book or was not yet live on the venue holds nothing
    /// back, but counts toward the run of expected rejects. A venue's rate
    /// limit is left to the rate-limit backoff, which mutes the whole venue.
    pub fn record_rejected_order(
        &mut self,
        order: &LiveOrder,
        reason: &RejectReason,
        timestamp: Timestamp,
    ) -> SubmitRejectPolicyAction {
        if matches!(reason, RejectReason::RateLimited(_)) {
            return SubmitRejectPolicyAction::default();
        }
        let fingerprint = self.fingerprint_for_order(order);
        let side_key = SubmitSideKey::from(&fingerprint);
        // A recovery refusal throttles retries without advancing or clearing
        // either stop counter. Only an accepted submit clears a run.
        if matches!(reason, RejectReason::Reconnecting(_)) {
            self.apply_cooldowns(fingerprint, side_key, timestamp);
            return SubmitRejectPolicyAction::default();
        }
        let kind = reason.kind();
        let consecutive = self
            .consecutive_rejects
            .entry((side_key.clone(), kind))
            .or_default();
        *consecutive += 1;
        let limit = self.config.consecutive_reject_limits.limit(kind);
        let mut stop_reason =
            (self.config.stop_strategy_on_actor_threshold && *consecutive >= limit).then(|| {
                format!(
                    "submit reject policy: {consecutive} {kind:?} rejects in a row for {} {:?} on \
                     {} with no submit accepted (limit {limit}); last: {reason}",
                    order.actor_id, order.side, order.instrument
                )
            });
        if matches!(
            reason,
            RejectReason::ReplacedOrderGone | RejectReason::OrderNotLive(_)
        ) {
            return SubmitRejectPolicyAction { stop_reason };
        }

        let actor_key = SubmitActorInstrumentKey::from(&fingerprint);
        self.apply_cooldowns(fingerprint, side_key, timestamp);
        // Expected rejects come in bursts in a fast market with nothing
        // wrong, so they stop the strategy only by their own run limit.
        if kind == RejectKind::Expected {
            return SubmitRejectPolicyAction { stop_reason };
        }
        let actor_rejects = self.actor_rejects.entry(actor_key).or_default();
        push_recent(actor_rejects, timestamp, self.config.actor_reject_window_ns);
        if stop_reason.is_none()
            && self.config.stop_strategy_on_actor_threshold
            && actor_rejects.len() >= self.config.actor_reject_threshold
        {
            stop_reason = Some(format!(
                "submit reject policy: {} rejects for {} on {} within {}s (threshold {}); \
                 last: {reason}",
                actor_rejects.len(),
                order.actor_id,
                order.instrument,
                self.config.actor_reject_window_ns / NANOS_PER_SECOND,
                self.config.actor_reject_threshold,
            ));
        }
        SubmitRejectPolicyAction { stop_reason }
    }

    fn apply_cooldowns(
        &mut self,
        fingerprint: SubmitFingerprint,
        side_key: SubmitSideKey,
        timestamp: Timestamp,
    ) {
        self.same_intent_blocked_until.insert(
            fingerprint,
            timestamp.saturating_add(self.config.same_intent_cooldown_ns),
        );
        let side_rejects = self.side_rejects.entry(side_key.clone()).or_default();
        push_recent(side_rejects, timestamp, self.config.side_reject_window_ns);
        if side_rejects.len() >= self.config.side_reject_threshold {
            self.side_blocked_until.insert(
                side_key,
                timestamp.saturating_add(self.config.side_cooldown_ns),
            );
        }
    }

    fn fingerprint_for_intent(&self, intent: &OrderIntent) -> Option<SubmitFingerprint> {
        match intent {
            OrderIntent::SubmitLimit {
                actor_id,
                instrument,
                side,
                price,
                quantity,
                post_only,
            } => Some(self.fingerprint(
                actor_id,
                instrument,
                *side,
                OrderType::Limit,
                TimeInForce::Gtc,
                *post_only,
                *price,
                *quantity,
            )),
            OrderIntent::SubmitIoc {
                actor_id,
                instrument,
                side,
                limit_price,
                quantity,
            } => Some(self.fingerprint(
                actor_id,
                instrument,
                *side,
                OrderType::Ioc,
                TimeInForce::Ioc,
                false,
                *limit_price,
                *quantity,
            )),
            OrderIntent::ModifyLimit { .. }
            | OrderIntent::Cancel { .. }
            | OrderIntent::CancelAllForSide { .. }
            | OrderIntent::CancelOrder { .. }
            | OrderIntent::CancelAllForActor { .. } => None,
        }
    }

    fn fingerprint_for_order(&self, order: &LiveOrder) -> SubmitFingerprint {
        self.fingerprint(
            &order.actor_id,
            &order.instrument,
            order.side,
            order.order_type,
            order.time_in_force,
            order.post_only,
            order.price,
            order.quantity,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn fingerprint(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        side: Side,
        order_type: OrderType,
        time_in_force: TimeInForce,
        post_only: bool,
        price: f64,
        quantity: f64,
    ) -> SubmitFingerprint {
        let tick_size = self.tick_size_for(instrument);
        SubmitFingerprint {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
            side: side_key(side),
            order_type: order_type_key(order_type),
            time_in_force: time_in_force_key(time_in_force),
            post_only,
            price_tick: scaled_by_tick(price, tick_size),
            quantity_tick: scaled_quantity(quantity),
        }
    }

    fn tick_size_for(&self, instrument: &InstrumentId) -> f64 {
        self.tick_sizes
            .get(instrument)
            .copied()
            .unwrap_or(self.default_tick_size)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SubmitFingerprint {
    actor_id: ActorId,
    instrument: InstrumentId,
    side: u8,
    order_type: u8,
    time_in_force: u8,
    post_only: bool,
    price_tick: i64,
    quantity_tick: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SubmitSideKey {
    actor_id: ActorId,
    instrument: InstrumentId,
    side: u8,
}

impl From<&SubmitFingerprint> for SubmitSideKey {
    fn from(fingerprint: &SubmitFingerprint) -> Self {
        Self {
            actor_id: fingerprint.actor_id.clone(),
            instrument: fingerprint.instrument.clone(),
            side: fingerprint.side,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SubmitActorInstrumentKey {
    actor_id: ActorId,
    instrument: InstrumentId,
}

impl From<&SubmitFingerprint> for SubmitActorInstrumentKey {
    fn from(fingerprint: &SubmitFingerprint) -> Self {
        Self {
            actor_id: fingerprint.actor_id.clone(),
            instrument: fingerprint.instrument.clone(),
        }
    }
}

fn blocked_until<K: Ord + Clone>(
    blocked_until: &mut BTreeMap<K, Timestamp>,
    key: &K,
    timestamp: Timestamp,
) -> bool {
    let Some(until) = blocked_until.get(key).copied() else {
        return false;
    };
    if timestamp < until {
        return true;
    }
    blocked_until.remove(key);
    false
}

fn push_recent(rejects: &mut VecDeque<Timestamp>, timestamp: Timestamp, window_ns: Timestamp) {
    let cutoff = timestamp.saturating_sub(window_ns);
    while rejects.front().is_some_and(|value| *value < cutoff) {
        rejects.pop_front();
    }
    rejects.push_back(timestamp);
}

fn scaled_by_tick(value: f64, tick_size: f64) -> i64 {
    scaled_i64(value / tick_size)
}

fn scaled_quantity(quantity: f64) -> i64 {
    scaled_i64(quantity * QUANTITY_SCALE)
}

fn scaled_i64(value: f64) -> i64 {
    let scaled = value.round();
    if scaled < i64::MIN as f64 {
        i64::MIN
    } else if scaled > i64::MAX as f64 {
        i64::MAX
    } else {
        scaled as i64
    }
}

fn side_key(side: Side) -> u8 {
    match side {
        Side::Buy => 0,
        Side::Sell => 1,
    }
}

fn order_type_key(order_type: OrderType) -> u8 {
    match order_type {
        OrderType::Limit => 0,
        OrderType::Ioc => 1,
    }
}

fn time_in_force_key(time_in_force: TimeInForce) -> u8 {
    match time_in_force {
        TimeInForce::Gtc => 0,
        TimeInForce::Ioc => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_execution::{OrderEvent, OrderManager, RejectReason};

    #[test]
    fn either_cooldown_keeps_intent_filtering_enabled() {
        let mut policy = policy();
        let order = live_order(Side::Buy, 100.0, 1.0);
        assert!(!policy.has_blocks());

        policy.record_rejected_order(&order, &venue_error(), 0);
        assert!(policy.has_blocks());
        assert!(!policy.allows_intent(&submit(Side::Buy, 100.0, 1.0), 1));

        policy.record_rejected_order(&order, &venue_error(), 1);
        policy.record_rejected_order(&order, &venue_error(), 2);
        // Looking up the expired fingerprint removes it, leaving only the side block.
        let now = 5 * NANOS_PER_SECOND + 2;
        assert!(!policy.allows_intent(&submit(Side::Buy, 100.0, 1.0), now));
        assert!(policy.same_intent_blocked_until.is_empty());
        assert!(policy.has_blocks());
        assert!(!policy.allows_intent(&submit(Side::Buy, 100.01, 1.0), now));

        assert!(policy.release_side_blocks(30 * NANOS_PER_SECOND + 2));
        assert!(!policy.has_blocks());
    }

    #[test]
    fn same_intent_reject_suppresses_matching_submit_only() {
        let mut policy = policy();
        let order = live_order(Side::Buy, 100.0, 1.0);
        policy.record_rejected_order(&order, &venue_error(), 10);

        assert!(!policy.allows_intent(&submit(Side::Buy, 100.0, 1.0), 11));
        assert!(policy.allows_intent(&submit(Side::Buy, 100.01, 1.0), 11));
        assert!(policy.allows_intent(&submit(Side::Buy, 100.0, 1.0), 5 * NANOS_PER_SECOND + 10));
    }

    /// A rejected modify is a rejected submit of its new order, so the same
    /// modify, or a submit of that order, waits out the same cooldowns.
    #[test]
    fn a_reject_blocks_the_matching_modify_too() {
        let mut policy = policy();
        policy.record_rejected_order(&live_order(Side::Buy, 100.0, 1.0), &venue_error(), 10);

        assert!(!policy.allows_intent(&modify(Side::Buy, 100.0, 1.0), 11));
        assert!(policy.allows_intent(&modify(Side::Buy, 100.01, 1.0), 11));

        for (idx, price) in [100.01, 100.02].into_iter().enumerate() {
            policy.record_rejected_order(
                &live_order(Side::Buy, price, 1.0),
                &venue_error(),
                12 + idx as Timestamp,
            );
        }
        assert!(!policy.allows_intent(&modify(Side::Buy, 100.03, 1.0), 14));
        assert!(policy.allows_intent(&modify(Side::Sell, 100.03, 1.0), 14));
    }

    #[test]
    fn repeated_same_side_rejects_trip_side_cooldown() {
        let mut policy = policy();
        for (idx, price) in [100.0, 100.01, 100.02].into_iter().enumerate() {
            policy.record_rejected_order(
                &live_order(Side::Buy, price, 1.0),
                &venue_error(),
                idx as Timestamp,
            );
        }

        assert!(!policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 3));
        assert!(policy.allows_intent(&submit(Side::Sell, 100.03, 1.0), 3));
        assert!(!policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 30 * NANOS_PER_SECOND + 1));
        assert!(policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 30 * NANOS_PER_SECOND + 2));
    }

    #[test]
    fn same_side_rejects_spread_past_the_window_do_not_trip_side_cooldown() {
        let mut policy = policy();
        for (idx, price) in [100.0, 100.01, 100.02].into_iter().enumerate() {
            let timestamp = idx as Timestamp * 6 * NANOS_PER_SECOND + 1;
            policy.record_rejected_order(
                &live_order(Side::Buy, price, 1.0),
                &venue_error(),
                timestamp,
            );
        }

        assert!(policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 12 * NANOS_PER_SECOND + 2));
    }

    #[test]
    fn invalidated_batch_keeps_cooldowns_without_hitting_the_live_burst_limit() {
        let mut policy = policy();
        let reason = RejectReason::Reconnecting("recovery consumed the placement nonce".into());
        let count = SubmitRejectPolicyConfig::minimal_live().actor_reject_threshold;
        for level in 0..count {
            let order = live_order(Side::Buy, 100.0 - level as f64, 1.0);
            let action = policy.record_rejected_order(&order, &reason, 0);
            assert!(action.stop_reason.is_none());
        }
        assert!(!policy.allows_intent(&submit(Side::Buy, 101.0, 1.0), 1));
        assert!(policy.allows_intent(&submit(Side::Sell, 101.0, 1.0), 1));
    }

    #[test]
    fn recovery_refusals_neither_advance_nor_reset_stop_counters() {
        let mut policy = policy();
        let order = live_order(Side::Buy, 100.0, 1.0);
        let recovering = RejectReason::Reconnecting("venue is reconnecting".into());
        let unknown = RejectReason::NotSent("order outcome unknown".into());
        for timestamp in 0..5 {
            assert!(
                policy
                    .record_rejected_order(&order, &unknown, timestamp)
                    .stop_reason
                    .is_none()
            );
        }
        for timestamp in 5..25 {
            assert!(
                policy
                    .record_rejected_order(&order, &recovering, timestamp)
                    .stop_reason
                    .is_none()
            );
        }
        // The five genuine rejects still count. The sixth trips the burst stop.
        assert!(
            policy
                .record_rejected_order(&order, &unknown, 25)
                .stop_reason
                .is_some()
        );
        // After the burst expires, four more reach the original run limit of ten.
        for attempt in 7..=10 {
            let action =
                policy.record_rejected_order(&order, &unknown, attempt * 60 * NANOS_PER_SECOND);
            assert_eq!(action.stop_reason.is_some(), attempt == 10);
        }
    }

    #[test]
    fn recovery_refusals_keep_both_cooldowns_and_release_the_side() {
        let mut policy = policy();
        let order = live_order(Side::Buy, 100.0, 1.0);
        let reason = RejectReason::Reconnecting("venue is reconnecting".into());
        let same = submit(Side::Buy, 100.0, 1.0);
        let changed = submit(Side::Buy, 101.0, 1.0);
        policy.record_rejected_order(&order, &reason, 0);
        assert!(!policy.allows_intent(&same, 1));
        assert!(policy.allows_intent(&changed, 1));
        policy.record_rejected_order(&order, &reason, 2);
        policy.record_rejected_order(&order, &reason, 3);
        assert!(!policy.allows_intent(&changed, 4));
        assert!(policy.allows_intent(&same, 30 * NANOS_PER_SECOND + 3));
    }

    #[test]
    fn repeated_actor_rejects_request_strategy_stop() {
        let mut policy = policy();
        let mut action = SubmitRejectPolicyAction::default();
        for idx in 0..6 {
            action = policy.record_rejected_order(
                &live_order(Side::Buy, 100.0 + idx as f64, 1.0),
                &venue_error(),
                idx,
            );
        }

        assert!(action.stop_reason.is_some());
    }

    #[test]
    fn actor_rejects_spread_past_the_window_do_not_stop_strategy() {
        let mut policy = policy();
        let mut action = SubmitRejectPolicyAction::default();
        for idx in 0..6 {
            let side = if idx % 2 == 0 { Side::Buy } else { Side::Sell };
            action = policy.record_rejected_order(
                &live_order(side, 100.0 + idx as f64, 1.0),
                &venue_error(),
                idx * 3 * NANOS_PER_SECOND + 1,
            );
        }

        assert!(action.stop_reason.is_none());
    }

    /// A run of one kind of reject stops the strategy at its limit, however
    /// slowly the side retries: a minute apart, past every cooldown and
    /// burst window, as a stuck reducing order retried.
    #[test]
    fn a_run_of_one_kind_stops_the_strategy_at_its_limit() {
        let minute = 60 * NANOS_PER_SECOND;
        for (reason, limit) in [
            (
                RejectReason::InvalidSize("size 1e-11 is below one size unit".to_owned()),
                3,
            ),
            (
                RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned()),
                50,
            ),
            (
                RejectReason::Reverted("transaction reverted: InsufficientBalance()".to_owned()),
                25,
            ),
            (
                RejectReason::NotSent("order outcome unknown".to_owned()),
                10,
            ),
        ] {
            let mut policy = policy();
            for attempt in 1..=limit {
                let action = policy.record_rejected_order(
                    &live_order(Side::Buy, 100.0, 1.0),
                    &reason,
                    attempt as Timestamp * minute,
                );
                assert_eq!(
                    action.stop_reason.is_some(),
                    attempt == limit,
                    "{reason:?} attempt {attempt}"
                );
            }
        }
    }

    /// A burst of expected rejects, as a fast market makes, does not stop
    /// the strategy; the same burst of unexpected ones does. Both hold back
    /// the identical order and block the side alike.
    #[test]
    fn a_burst_stops_the_strategy_unless_its_rejects_are_expected() {
        let cross = RejectReason::PostOnlyWouldCross("post-only order would cross".to_owned());
        for (reason, stops) in [(cross, false), (venue_error(), true)] {
            let mut policy = policy();
            let mut action = SubmitRejectPolicyAction::default();
            for idx in 0..6 {
                let side = if idx % 2 == 0 { Side::Buy } else { Side::Sell };
                action = policy.record_rejected_order(
                    &live_order(side, 100.0 + idx as f64, 1.0),
                    &reason,
                    idx * NANOS_PER_SECOND,
                );
            }
            assert_eq!(action.stop_reason.is_some(), stops, "{reason:?}");
            assert!(!policy.allows_intent(
                &OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q"),
                    instrument: InstrumentId::from("KURU1.XAUT0USDC"),
                    side: Side::Buy,
                    price: 104.0,
                    quantity: 1.0,
                    post_only: true,
                },
                6 * NANOS_PER_SECOND,
            ));
        }
    }

    /// A venue's rate limit is left to the rate-limit backoff: refusals hold
    /// back nothing here and never stop the strategy.
    #[test]
    fn rate_limits_are_left_to_the_backoff() {
        let rate_limited =
            RejectReason::RateLimited("HelloTrade error 4029: Rate limit exceeded".to_owned());
        let mut policy = policy();
        for idx in 0..60 {
            let action = policy.record_rejected_order(
                &live_order(Side::Buy, 100.0, 1.0),
                &rate_limited,
                idx,
            );
            assert!(action.stop_reason.is_none());
        }
        assert!(policy.allows_intent(&submit(Side::Buy, 100.0, 1.0), 60));
    }

    /// An accepted submit on the side starts its count again; the other side
    /// counts on its own.
    #[test]
    fn an_accepted_submit_resets_its_side() {
        let minute = 60 * NANOS_PER_SECOND;
        let local = RejectReason::BelowMinimumValue("order is worth 70000 quote atoms".to_owned());
        let mut policy = policy();
        let bid = live_order(Side::Buy, 100.0, 1.0);
        let ask = live_order(Side::Sell, 101.0, 1.0);
        for attempt in 1..=2 {
            assert!(
                policy
                    .record_rejected_order(&bid, &local, attempt * minute)
                    .stop_reason
                    .is_none()
            );
        }
        policy.record_accepted_order(&bid);
        for attempt in 3..=4 {
            assert!(
                policy
                    .record_rejected_order(&bid, &local, attempt * minute)
                    .stop_reason
                    .is_none()
            );
        }
        for attempt in 5..=6 {
            assert!(
                policy
                    .record_rejected_order(&ask, &local, attempt * minute)
                    .stop_reason
                    .is_none()
            );
        }
        let stop = policy
            .record_rejected_order(&bid, &local, 7 * minute)
            .stop_reason;
        assert!(
            stop.as_deref()
                .is_some_and(|stop| stop.contains("3 LocalCheck rejects in a row")),
            "{stop:?}"
        );
    }

    /// A replace whose parent had already left the book holds nothing back,
    /// but a run of them is still a run of expected rejects.
    #[test]
    fn a_replace_of_a_gone_parent_holds_nothing_back_but_counts() {
        let mut policy = policy();
        let order = live_order(Side::Buy, 100.0, 1.0);
        let intent = OrderIntent::SubmitLimit {
            actor_id: order.actor_id.clone(),
            instrument: order.instrument.clone(),
            side: Side::Buy,
            price: 100.0,
            quantity: 1.0,
            post_only: order.post_only,
        };
        for attempt in 1..50 {
            let action =
                policy.record_rejected_order(&order, &RejectReason::ReplacedOrderGone, attempt);
            assert!(action.stop_reason.is_none());
            assert!(policy.allows_intent(&intent, attempt));
        }
        let action = policy.record_rejected_order(&order, &RejectReason::ReplacedOrderGone, 50);
        assert!(action.stop_reason.is_some());
    }

    #[test]
    fn order_not_live_does_not_hold_back_but_counts_toward_expected_run() {
        let mut policy = policy();
        let order = live_order(Side::Buy, 100.0, 10.0);
        let intent = modify(Side::Buy, 100.0, 10.0);
        let reason = RejectReason::OrderNotLive("parent has not been sent yet".to_owned());

        for attempt in 1..50 {
            let action = policy.record_rejected_order(&order, &reason, attempt);
            assert!(action.stop_reason.is_none());
            assert!(policy.allows_intent(&intent, attempt));
            assert!(policy.blocked_sides(attempt).is_empty());
        }
        let action = policy.record_rejected_order(&order, &reason, 50);
        assert!(action.stop_reason.is_some());
    }

    fn venue_error() -> RejectReason {
        RejectReason::VenueError("rate limited".to_owned())
    }

    fn policy() -> SubmitRejectPolicy {
        SubmitRejectPolicy::new(
            SubmitRejectPolicyConfig::minimal_live(),
            0.01,
            BTreeMap::new(),
        )
    }

    fn submit(side: Side, price: f64, quantity: f64) -> OrderIntent {
        OrderIntent::SubmitLimit {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU1.XAUT0USDC"),
            side,
            price,
            quantity,
            post_only: true,
        }
    }

    fn modify(side: Side, price: f64, quantity: f64) -> OrderIntent {
        OrderIntent::ModifyLimit {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU1.XAUT0USDC"),
            side,
            price,
            quantity,
        }
    }

    fn live_order(side: Side, price: f64, quantity: f64) -> LiveOrder {
        let mut manager = OrderManager::new("Strategy:s");
        let request = manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q"),
                    instrument: InstrumentId::from("KURU1.XAUT0USDC"),
                    side,
                    price,
                    quantity,
                    post_only: true,
                }],
                0,
            )
            .unwrap()
            .remove(0);
        let internal_order_id = request.internal_order_id().clone();
        manager
            .apply_order_event(OrderEvent::Rejected {
                timestamp: 1,
                internal_order_id: internal_order_id.clone(),
                reason: RejectReason::Reverted("transaction reverted".to_owned()),
                transaction_hash: None,
            })
            .unwrap();
        manager.live_order(&internal_order_id).unwrap().clone()
    }
}
