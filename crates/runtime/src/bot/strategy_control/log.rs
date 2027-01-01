use super::StrategyTelemetryHandle;
use monte_core::Timestamp;
use monte_core::strategy_telemetry::{FeedStatusChange, StrategyModeChange};
use monte_execution::{OrderEvent, OrderManager};
use monte_strategy::ModeChange;
use serde::Serialize;
use std::time::Duration;

const FLUSH_TIMEOUT: Duration = Duration::from_millis(500);

/// Venue acks, rejections, fills, and runtime errors for the viewer's
/// per-strategy log. Entries are batched per runtime step and published on the
/// strategy's log subject; the batch sequence lets a reader see dropped batches.
pub(crate) struct StrategyLog {
    publisher: Option<StrategyTelemetryHandle>,
    strategy_id: String,
    session_id: String,
    sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StrategyLogKind {
    Ack,
    CancelAck,
    /// The new order of a modify rested in place of the order it replaces.
    ModifyAck,
    Fill,
    Reject,
    CancelReject,
    ModifyReject,
    /// The order left the book unfilled or part filled without a cancel, such
    /// as an IOC order's remainder.
    Expired,
    ModeChange,
    /// A feed became valid or invalid, or is invalid for other reasons.
    FeedStatus,
    Error,
    /// The runtime repaired something that should not have happened, such as
    /// a feed removing stale orders a trade crossed, and carried on.
    Warn,
    /// A runtime event worth an operator's eye that is not a failure, such as
    /// a stale feed becoming fresh again.
    Info,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct StrategyLogEntry {
    pub(crate) timestamp_ns: Timestamp,
    pub(crate) kind: StrategyLogKind,
    pub(crate) internal_order_id: Option<String>,
    pub(crate) instrument: Option<String>,
    pub(crate) side: Option<&'static str>,
    pub(crate) price: Option<f64>,
    pub(crate) quantity: Option<f64>,
    pub(crate) message: Option<String>,
    pub(crate) transaction_hash: Option<String>,
    /// A reject's reason as `RejectReason::code`, for readers that filter on
    /// it: the viewer leaves a cancel or modify refused because the order had
    /// filled out of its error count. Absent from every other entry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reject_reason: Option<&'static str>,
    /// On a modify's ack or reject, the order it replaces or tried to, so a
    /// reader can follow an order through its modifies.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) replaces_order_id: Option<String>,
    /// On a fill, and on the warning that the venue cancelled that fill.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) fill_id: Option<String>,
    /// On a `mode_change`, whose `message` says more about the reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mode_change: Option<StrategyModeChange>,
    /// On a `feed_status`, about the feed of `instrument`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) feed_status: Option<FeedStatusChange>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct StrategyLogBatch {
    pub(crate) schema_version: u64,
    pub(crate) message_type: &'static str,
    pub(crate) strategy_id: String,
    pub(crate) session_id: String,
    pub(crate) sequence: u64,
    pub(crate) entries: Vec<StrategyLogEntry>,
}

impl StrategyLog {
    /// Logs nowhere until `attach` is called.
    pub(crate) fn disabled() -> Self {
        Self {
            publisher: None,
            strategy_id: String::new(),
            session_id: String::new(),
            sequence: 0,
        }
    }

    pub(crate) fn attach(&mut self, comms: &super::StrategyComms) {
        self.publisher = Some(comms.telemetry.clone());
        self.strategy_id.clone_from(&comms.context.strategy_id);
        self.session_id.clone_from(&comms.context.session_id);
    }

    pub(crate) fn publish(&mut self, entries: Vec<StrategyLogEntry>) {
        if entries.is_empty() {
            return;
        }
        let Some(publisher) = &self.publisher else {
            return;
        };
        self.sequence = self.sequence.saturating_add(1);
        publisher.publish_log(StrategyLogBatch {
            schema_version: 1,
            message_type: "strategy_log",
            strategy_id: self.strategy_id.clone(),
            session_id: self.session_id.clone(),
            sequence: self.sequence,
            entries,
        });
    }

    pub(crate) fn flush(&self) {
        if let Some(publisher) = &self.publisher {
            publisher.flush(FLUSH_TIMEOUT);
        }
    }

    pub(crate) fn error(&mut self, timestamp_ns: Timestamp, message: impl Into<String>) {
        self.message(timestamp_ns, StrategyLogKind::Error, message);
    }

    pub(crate) fn warn(&mut self, timestamp_ns: Timestamp, message: impl Into<String>) {
        self.message(timestamp_ns, StrategyLogKind::Warn, message);
    }

    pub(crate) fn info(&mut self, timestamp_ns: Timestamp, message: impl Into<String>) {
        self.message(timestamp_ns, StrategyLogKind::Info, message);
    }

    pub(crate) fn mode_change(&mut self, timestamp_ns: Timestamp, change: &ModeChange) {
        self.publish(vec![mode_change_entry(timestamp_ns, change)]);
    }

    fn message(
        &mut self,
        timestamp_ns: Timestamp,
        kind: StrategyLogKind,
        message: impl Into<String>,
    ) {
        self.publish(vec![StrategyLogEntry {
            message: Some(message.into()),
            ..StrategyLogEntry::new(timestamp_ns, kind)
        }]);
    }
}

impl StrategyLogEntry {
    /// An entry with only its time and kind.
    pub(crate) fn new(timestamp_ns: Timestamp, kind: StrategyLogKind) -> Self {
        Self {
            timestamp_ns,
            kind,
            internal_order_id: None,
            instrument: None,
            side: None,
            price: None,
            quantity: None,
            message: None,
            transaction_hash: None,
            reject_reason: None,
            replaces_order_id: None,
            fill_id: None,
            mode_change: None,
            feed_status: None,
        }
    }
}

fn mode_change_entry(timestamp_ns: Timestamp, change: &ModeChange) -> StrategyLogEntry {
    StrategyLogEntry {
        message: Some(change.reason.clone()),
        mode_change: Some(StrategyModeChange {
            from: format!("{:?}", change.from),
            to: format!("{:?}", change.to),
            reason: change.cause.code().to_owned(),
        }),
        ..StrategyLogEntry::new(timestamp_ns, StrategyLogKind::ModeChange)
    }
}

/// Venue outcomes, described with the order they belong to. Run after the
/// event is applied so a submit reject still finds its order. Orders are
/// logged when the venue answers rather than when the strategy acts, so a line
/// can carry the transaction that carried it. A modify is one line, the new
/// order's ack or reject naming the order it replaces; the parent's cancel ack
/// that comes with it is not logged.
pub(crate) fn order_event_entry(
    event: &OrderEvent,
    orders: &OrderManager,
) -> Option<StrategyLogEntry> {
    let order = orders.live_order(event.internal_order_id());
    let parent = order.and_then(|order| order.parent_internal_order_id.as_ref());
    let (kind, message, transaction_hash, reject_reason) = match event {
        OrderEvent::Accepted {
            transaction_hash, ..
        } => match parent {
            Some(_) => (StrategyLogKind::ModifyAck, None, transaction_hash, None),
            None => (StrategyLogKind::Ack, None, transaction_hash, None),
        },
        OrderEvent::CancelAccepted {
            transaction_hash, ..
        } => {
            // The cancel half of a modify, whose outcome is the modify's line.
            // The order manager clears `replaced_by` when a modify fails, so a
            // standalone cancel of the order it left resting still logs.
            if order.is_some_and(|order| order.replaced_by.is_some()) {
                return None;
            }
            (StrategyLogKind::CancelAck, None, transaction_hash, None)
        }
        OrderEvent::Rejected {
            reason,
            transaction_hash,
            ..
        } => (
            if parent.is_some() {
                StrategyLogKind::ModifyReject
            } else {
                StrategyLogKind::Reject
            },
            Some(reason.to_string()),
            transaction_hash,
            Some(reason.code()),
        ),
        OrderEvent::CancelRejected {
            reason,
            transaction_hash,
            ..
        } => (
            StrategyLogKind::CancelReject,
            Some(reason.to_string()),
            transaction_hash,
            Some(reason.code()),
        ),
        OrderEvent::Expired {
            transaction_hash, ..
        } => (StrategyLogKind::Expired, None, transaction_hash, None),
        OrderEvent::Filled {
            timestamp,
            internal_order_id,
            fill_id,
            side,
            price,
            quantity,
            transaction_hash,
            ..
        } => {
            return Some(StrategyLogEntry {
                timestamp_ns: *timestamp,
                kind: StrategyLogKind::Fill,
                internal_order_id: Some(internal_order_id.to_string()),
                instrument: order.map(|order| order.instrument.to_string()),
                side: Some(side.as_str()),
                price: Some(*price),
                quantity: Some(*quantity),
                message: None,
                transaction_hash: transaction_hash.clone(),
                reject_reason: None,
                replaces_order_id: None,
                fill_id: Some(fill_id.clone()),
                mode_change: None,
                feed_status: None,
            });
        }
        OrderEvent::FillReversed {
            timestamp,
            internal_order_id,
            fill_id,
            side,
            price,
            quantity,
            ..
        } => {
            return Some(StrategyLogEntry {
                timestamp_ns: *timestamp,
                kind: StrategyLogKind::Warn,
                internal_order_id: Some(internal_order_id.to_string()),
                instrument: order.map(|order| order.instrument.to_string()),
                side: Some(side.as_str()),
                price: Some(*price),
                quantity: Some(*quantity),
                message: Some(format!("the venue cancelled fill {fill_id}")),
                transaction_hash: None,
                reject_reason: None,
                replaces_order_id: None,
                fill_id: Some(fill_id.clone()),
                mode_change: None,
                feed_status: None,
            });
        }
        OrderEvent::GroupFill { .. } => return None,
    };
    // A rejected cancel leaves what was still resting. An accepted cancel or an
    // expiry has already zeroed that, so it took off whatever had not filled.
    // Anything else is the order as submitted.
    let quantity = order.map(|order| match kind {
        StrategyLogKind::CancelReject => order.remaining_quantity,
        StrategyLogKind::CancelAck | StrategyLogKind::Expired => {
            order.quantity - order.filled_quantity
        }
        _ => order.quantity,
    });
    let replaces_order_id = match kind {
        StrategyLogKind::ModifyAck | StrategyLogKind::ModifyReject => {
            parent.map(ToString::to_string)
        }
        _ => None,
    };
    Some(StrategyLogEntry {
        timestamp_ns: event.timestamp(),
        kind,
        internal_order_id: Some(event.internal_order_id().to_string()),
        instrument: order.map(|order| order.instrument.to_string()),
        side: order.map(|order| order.side.as_str()),
        price: order.map(|order| order.price),
        quantity,
        message,
        transaction_hash: transaction_hash.clone(),
        reject_reason,
        replaces_order_id,
        fill_id: None,
        mode_change: None,
        feed_status: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_actors::OrderIntent;
    use monte_core::{ActorId, InstrumentId, InternalOrderId, Side};
    use monte_execution::{FillLiquidity, RejectReason};

    /// The viewer keys a line's level and text on `kind`, so the wire names
    /// are a contract: a stale feed is an error, its recovery is info, and a
    /// feed removing stale orders is a warning.
    #[test]
    fn kinds_serialize_as_the_viewer_expects() {
        for (kind, wire) in [
            (StrategyLogKind::Ack, "ack"),
            (StrategyLogKind::CancelAck, "cancel_ack"),
            (StrategyLogKind::ModifyAck, "modify_ack"),
            (StrategyLogKind::Fill, "fill"),
            (StrategyLogKind::Reject, "reject"),
            (StrategyLogKind::CancelReject, "cancel_reject"),
            (StrategyLogKind::ModifyReject, "modify_reject"),
            (StrategyLogKind::Expired, "expired"),
            (StrategyLogKind::ModeChange, "mode_change"),
            (StrategyLogKind::FeedStatus, "feed_status"),
            (StrategyLogKind::Error, "error"),
            (StrategyLogKind::Warn, "warn"),
            (StrategyLogKind::Info, "info"),
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), serde_json::json!(wire));
        }
    }

    const BID: &str = "Strategy:test|Quoter:q1|buy|1";

    fn manager_with_pending_bid() -> OrderManager {
        let mut manager = OrderManager::new("Strategy:test");
        manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 0.0341,
                    quantity: 120.0,
                    post_only: true,
                }],
                100,
            )
            .unwrap();
        manager
    }

    #[test]
    fn rejected_submit_is_described_by_its_order() {
        let mut manager = manager_with_pending_bid();
        let rejected = OrderEvent::Rejected {
            timestamp: 200,
            internal_order_id: InternalOrderId::from(BID),
            reason: RejectReason::Reverted("transaction reverted: PostOnlyError()".to_owned()),
            transaction_hash: Some("0xabc".to_owned()),
        };
        manager.apply_order_event(rejected.clone()).unwrap();

        assert_eq!(
            order_event_entry(&rejected, &manager),
            Some(StrategyLogEntry {
                timestamp_ns: 200,
                kind: StrategyLogKind::Reject,
                internal_order_id: Some(BID.to_owned()),
                instrument: Some("KURU1.MONUSDC".to_owned()),
                side: Some("buy"),
                price: Some(0.0341),
                quantity: Some(120.0),
                message: Some("transaction reverted: PostOnlyError()".to_owned()),
                transaction_hash: Some("0xabc".to_owned()),
                reject_reason: Some("reverted"),
                replaces_order_id: None,
                fill_id: None,
                mode_change: None,
                feed_status: None,
            })
        );
    }

    /// The viewer's `strategy_log` parser reads exactly these fields.
    #[test]
    fn batch_wire_format() {
        let batch = StrategyLogBatch {
            schema_version: 1,
            message_type: "strategy_log",
            strategy_id: "Strategy:test".to_owned(),
            session_id: "s1".to_owned(),
            sequence: 7,
            entries: vec![StrategyLogEntry {
                timestamp_ns: 200,
                kind: StrategyLogKind::CancelReject,
                internal_order_id: Some(BID.to_owned()),
                instrument: Some("KURU1.MONUSDC".to_owned()),
                side: Some("sell"),
                price: Some(0.0345),
                quantity: Some(12.5),
                message: Some("order already filled".to_owned()),
                transaction_hash: None,
                reject_reason: Some("order_already_filled"),
                replaces_order_id: None,
                fill_id: None,
                mode_change: None,
                feed_status: None,
            }],
        };
        assert_eq!(
            serde_json::to_value(&batch).unwrap(),
            serde_json::json!({
                "schema_version": 1,
                "message_type": "strategy_log",
                "strategy_id": "Strategy:test",
                "session_id": "s1",
                "sequence": 7,
                "entries": [{
                    "timestamp_ns": 200,
                    "kind": "cancel_reject",
                    "internal_order_id": BID,
                    "instrument": "KURU1.MONUSDC",
                    "side": "sell",
                    "price": 0.0345,
                    "quantity": 12.5,
                    "message": "order already filled",
                    "transaction_hash": null,
                    "reject_reason": "order_already_filled"
                }]
            })
        );
    }

    #[test]
    fn mode_change_wire_format() {
        let entry = mode_change_entry(
            200,
            &ModeChange {
                from: monte_actors::StrategyMode::Normal,
                to: monte_actors::StrategyMode::Stopped,
                cause: monte_strategy::ModeChangeCause::DrawdownShutdown,
                reason: "drawdown 12.0000 reached drawdown_shutdown 10".to_owned(),
            },
        );
        let json = serde_json::to_value(&entry).unwrap();
        assert_eq!(json["kind"], "mode_change");
        assert_eq!(
            json["mode_change"],
            serde_json::json!({"from": "Normal", "to": "Stopped", "reason": "drawdown_shutdown"})
        );
        assert_eq!(
            json["message"],
            "drawdown 12.0000 reached drawdown_shutdown 10"
        );
    }

    const NEW_BID: &str = "Strategy:test|Quoter:q1|buy|2";

    fn manager_with_resting_bid() -> OrderManager {
        let mut manager = manager_with_pending_bid();
        apply(&mut manager, accepted(BID, 150, "0xsubmit"));
        manager
    }

    fn modify_bid(manager: &mut OrderManager) {
        manager
            .apply_intents(
                [OrderIntent::ModifyLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 0.0342,
                    quantity: 100.0,
                }],
                300,
            )
            .unwrap();
    }

    fn cancel_bid(manager: &mut OrderManager) {
        manager
            .apply_intents(
                [OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                }],
                300,
            )
            .unwrap();
    }

    fn accepted(id: &str, timestamp: Timestamp, tx: &str) -> OrderEvent {
        OrderEvent::Accepted {
            timestamp,
            internal_order_id: InternalOrderId::from(id),
            venue_order_id: "7".into(),
            transaction_hash: Some(tx.to_owned()),
        }
    }

    fn cancel_accepted(id: &str, tx: &str) -> OrderEvent {
        OrderEvent::CancelAccepted {
            timestamp: 400,
            internal_order_id: InternalOrderId::from(id),
            transaction_hash: Some(tx.to_owned()),
        }
    }

    /// Applies one event and returns its log line.
    fn apply(manager: &mut OrderManager, event: OrderEvent) -> Option<StrategyLogEntry> {
        apply_batch(manager, [event]).pop()
    }

    /// One venue poll: the runtime applies every event it answered with and
    /// only then builds the batch's lines, from the order manager as it stands
    /// after all of them. A line that reads order state has to survive that.
    fn apply_batch(
        manager: &mut OrderManager,
        events: impl IntoIterator<Item = OrderEvent>,
    ) -> Vec<StrategyLogEntry> {
        let events: Vec<OrderEvent> = events.into_iter().collect();
        for event in &events {
            manager.apply_order_event(event.clone()).unwrap();
        }
        events
            .iter()
            .filter_map(|event| order_event_entry(event, manager))
            .collect()
    }

    #[test]
    fn submit_is_logged_when_acked_with_its_transaction() {
        let mut manager = manager_with_pending_bid();

        assert_eq!(
            apply(&mut manager, accepted(BID, 200, "0xsubmit")),
            Some(StrategyLogEntry {
                timestamp_ns: 200,
                kind: StrategyLogKind::Ack,
                internal_order_id: Some(BID.to_owned()),
                instrument: Some("KURU1.MONUSDC".to_owned()),
                side: Some("buy"),
                price: Some(0.0341),
                quantity: Some(120.0),
                message: None,
                transaction_hash: Some("0xsubmit".to_owned()),
                reject_reason: None,
                replaces_order_id: None,
                fill_id: None,
                mode_change: None,
                feed_status: None,
            })
        );
    }

    fn filled_20() -> OrderEvent {
        OrderEvent::Filled {
            timestamp: 250,
            internal_order_id: InternalOrderId::from(BID),
            fill_id: "kuru2:8".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: 0.0341,
            quantity: 20.0,
            fee_quote: 0.0,
            transaction_hash: Some("0xtrade".to_owned()),
            left_book: false,
        }
    }

    #[test]
    fn fill_and_cancel_ack_carry_their_transactions() {
        let mut manager = manager_with_resting_bid();
        let fill = filled_20();
        let entry = apply(&mut manager, fill).unwrap();
        assert_eq!(entry.kind, StrategyLogKind::Fill);
        assert_eq!(entry.quantity, Some(20.0));
        assert_eq!(entry.transaction_hash.as_deref(), Some("0xtrade"));
        assert_eq!(entry.fill_id.as_deref(), Some("kuru2:8"));

        // What left the book is what had not filled.
        cancel_bid(&mut manager);

        let entry = apply(&mut manager, cancel_accepted(BID, "0xcancel")).unwrap();
        assert_eq!(entry.kind, StrategyLogKind::CancelAck);
        assert_eq!(entry.quantity, Some(100.0));
        assert_eq!(entry.price, Some(0.0341));
        assert_eq!(entry.transaction_hash.as_deref(), Some("0xcancel"));
    }

    fn rejected(id: &str, reason: &str, tx: &str) -> OrderEvent {
        OrderEvent::Rejected {
            timestamp: 400,
            internal_order_id: InternalOrderId::from(id),
            reason: RejectReason::Reverted(reason.to_owned()),
            transaction_hash: Some(tx.to_owned()),
        }
    }

    const POST_ONLY_REASON: &str = "transaction reverted: PostOnlyError()";

    /// The venue answers a modify with the parent's cancel ack and the new
    /// order's ack, in one transaction and so in one poll; the log shows it
    /// once, as the modify.
    #[test]
    fn modify_is_logged_once_as_the_new_orders_ack() {
        let mut manager = manager_with_resting_bid();
        modify_bid(&mut manager);

        assert_eq!(
            apply_batch(
                &mut manager,
                [
                    cancel_accepted(BID, "0xmodify"),
                    accepted(NEW_BID, 400, "0xmodify"),
                ],
            ),
            [StrategyLogEntry {
                timestamp_ns: 400,
                kind: StrategyLogKind::ModifyAck,
                internal_order_id: Some(NEW_BID.to_owned()),
                instrument: Some("KURU1.MONUSDC".to_owned()),
                side: Some("buy"),
                price: Some(0.0342),
                quantity: Some(100.0),
                message: None,
                transaction_hash: Some("0xmodify".to_owned()),
                reject_reason: None,
                replaces_order_id: Some(BID.to_owned()),
                fill_id: None,
                mode_change: None,
                feed_status: None,
            }]
        );
    }

    /// A modify whose new order the venue would not place still cancelled the
    /// parent, so the reject is the modify's one line.
    #[test]
    fn modify_rejected_after_its_cancel_landed_is_logged_once() {
        let mut manager = manager_with_resting_bid();
        modify_bid(&mut manager);

        let entries = apply_batch(
            &mut manager,
            [
                cancel_accepted(BID, "0xmodify"),
                rejected(NEW_BID, POST_ONLY_REASON, "0xmodify"),
            ],
        );

        assert_eq!(kinds(&entries), [StrategyLogKind::ModifyReject]);
        assert_eq!(entries[0].price, Some(0.0342));
        assert_eq!(entries[0].reject_reason, Some("reverted"));
        assert_eq!(entries[0].replaces_order_id.as_deref(), Some(BID));
    }

    /// A rolled-back modify leaves the parent resting, so a later plain cancel
    /// of it is logged like any other.
    #[test]
    fn rejected_modify_is_named_and_does_not_hide_a_later_cancel() {
        let mut manager = manager_with_resting_bid();
        modify_bid(&mut manager);
        let rollback = OrderEvent::CancelRejected {
            timestamp: 400,
            internal_order_id: InternalOrderId::from(BID),
            reason: RejectReason::BatchRolledBack,
            transaction_hash: Some("0xmodify".to_owned()),
        };

        let entries = apply_batch(
            &mut manager,
            [rollback, rejected(NEW_BID, POST_ONLY_REASON, "0xmodify")],
        );

        assert_eq!(
            kinds(&entries),
            [StrategyLogKind::CancelReject, StrategyLogKind::ModifyReject]
        );
        assert_eq!(entries[0].reject_reason, Some("batch_rolled_back"));
        assert_eq!(entries[1].price, Some(0.0342));
        assert_eq!(entries[0].replaces_order_id, None);
        assert_eq!(entries[1].replaces_order_id.as_deref(), Some(BID));

        cancel_bid(&mut manager);
        assert_eq!(
            apply(&mut manager, cancel_accepted(BID, "0xcancel")).map(|entry| entry.kind),
            Some(StrategyLogKind::CancelAck)
        );
    }

    fn kinds(entries: &[StrategyLogEntry]) -> Vec<StrategyLogKind> {
        entries.iter().map(|entry| entry.kind).collect()
    }

    /// An expiry ends an order like a cancel does, so the log says so, with
    /// what had not filled.
    #[test]
    fn expiry_is_logged_with_what_had_not_filled() {
        let mut manager = manager_with_resting_bid();
        apply(&mut manager, filled_20());

        let entry = apply(
            &mut manager,
            OrderEvent::Expired {
                timestamp: 400,
                internal_order_id: InternalOrderId::from(BID),
                transaction_hash: Some("0xexpire".to_owned()),
            },
        )
        .unwrap();

        assert_eq!(entry.kind, StrategyLogKind::Expired);
        assert_eq!(entry.internal_order_id.as_deref(), Some(BID));
        assert_eq!(entry.quantity, Some(100.0));
        assert_eq!(entry.transaction_hash.as_deref(), Some("0xexpire"));
    }

    #[test]
    fn reversed_fill_names_the_fill_it_takes_back() {
        let mut manager = manager_with_resting_bid();
        apply(&mut manager, filled_20());

        let entry = apply(
            &mut manager,
            OrderEvent::FillReversed {
                timestamp: 400,
                internal_order_id: InternalOrderId::from(BID),
                fill_id: "kuru2:8".to_owned(),
                side: Side::Buy,
                price: 0.0341,
                quantity: 20.0,
                fee_quote: 0.0,
            },
        )
        .unwrap();

        assert_eq!(entry.kind, StrategyLogKind::Warn);
        assert_eq!(entry.fill_id.as_deref(), Some("kuru2:8"));
    }
}
