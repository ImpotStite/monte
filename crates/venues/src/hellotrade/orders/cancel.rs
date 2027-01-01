//! Cancelling orders: one by one, or a graceful shutdown's as one
//! `cancelAll` for the instrument.

use super::{CancelAction, CancelAll, CancelState, HelloTradeOrders, SIMPLE_DEADLINE_SECS};
use monte_core::Timestamp;
use monte_execution::{CancelOrderRequest, OrderEvent, RejectReason};

impl HelloTradeOrders {
    pub(crate) fn cancel(&mut self, request: &CancelOrderRequest, now: Timestamp) -> CancelAction {
        let Some(&trader_order_id) = self.trader_order_ids.get(&request.internal_order_id) else {
            return CancelAction::Refused(not_open(request));
        };
        let order = self
            .orders
            .get_mut(&trader_order_id)
            .expect("indexed orders are open");
        match order.cancel {
            CancelState::None if order.placing => {
                order.live.cancel();
                order.cancel = CancelState::Deferred;
                CancelAction::Deferred
            }
            CancelState::None => match self.cancel_message(trader_order_id, now) {
                Ok(message) => {
                    let order = self
                        .orders
                        .get_mut(&trader_order_id)
                        .expect("indexed orders are open");
                    order.live.cancel();
                    order.cancel = CancelState::Sent;
                    CancelAction::Send(message)
                }
                Err(reason) => CancelAction::Refused(RejectReason::InvalidOrder(reason)),
            },
            // The cancel already sent decides the outcome.
            CancelState::Deferred | CancelState::Sent => CancelAction::Deferred,
        }
    }

    /// Cancel `requests` with one `cancelAll` for the instrument rather than a
    /// `cancelOrder` each. Each order's `Cancelled` report still ends it. As
    /// with [`Self::cancel`], an order whose placement is unanswered waits for
    /// it and then sends its own cancel, and an order whose cancel is already
    /// on its way keeps it. Returns the `cancelAll` to send, if any order needs
    /// it, and the cancel rejections of the rest.
    pub(crate) fn cancel_all_of(
        &mut self,
        requests: &[CancelOrderRequest],
        now: Timestamp,
    ) -> (Option<CancelAll>, Vec<OrderEvent>) {
        let mut covered = Vec::new();
        let mut rejected = Vec::new();
        for request in requests {
            let Some(&trader_order_id) = self.trader_order_ids.get(&request.internal_order_id)
            else {
                rejected.push(cancel_rejected(request, not_open(request), now));
                continue;
            };
            let order = self
                .orders
                .get_mut(&trader_order_id)
                .expect("indexed orders are open");
            order.live.cancel();
            match order.cancel {
                CancelState::None if order.placing => order.cancel = CancelState::Deferred,
                CancelState::None => {
                    order.cancel = CancelState::Sent;
                    covered.push((trader_order_id, request));
                }
                CancelState::Deferred | CancelState::Sent => {}
            }
        }
        if covered.is_empty() {
            return (None, rejected);
        }
        match self.cancel_all(now) {
            Ok(message) => {
                let covered = covered
                    .into_iter()
                    .map(|(_, request)| request.internal_order_id.clone())
                    .collect();
                (Some(CancelAll { message, covered }), rejected)
            }
            Err(reason) => {
                for (trader_order_id, request) in covered {
                    let order = self
                        .orders
                        .get_mut(&trader_order_id)
                        .expect("indexed orders are open");
                    order.live.cancel_refused();
                    order.cancel = CancelState::None;
                    rejected.push(cancel_rejected(
                        request,
                        RejectReason::InvalidOrder(reason.clone()),
                        now,
                    ));
                }
                (None, rejected)
            }
        }
    }

    /// A signed `cancelAll` for this instrument.
    pub(crate) fn cancel_all(&mut self, now: Timestamp) -> Result<String, String> {
        let nonce = self.nonces.next(now / 1_000_000);
        self.cancel_all_with_nonce(nonce, now)
    }

    pub(super) fn cancel_all_with_nonce(
        &self,
        nonce: u64,
        now: Timestamp,
    ) -> Result<String, String> {
        use std::fmt::Write as _;

        let signature = self
            .signer
            .simple(nonce, now / 1_000_000_000 + SIMPLE_DEADLINE_SECS)?;
        let mut out = String::with_capacity(512);
        let _ = write!(
            out,
            r#"{{"type":"cancelAll","targetScope":"Instrument","instrument":"{}","signature":"#,
            self.units.native_id
        );
        signature.write_json(&mut out);
        out.push('}');
        Ok(out)
    }
}

fn not_open(request: &CancelOrderRequest) -> RejectReason {
    RejectReason::OrderNotLive(format!(
        "HelloTrade order {} is not open",
        request.internal_order_id
    ))
}

fn cancel_rejected(
    request: &CancelOrderRequest,
    reason: RejectReason,
    timestamp: Timestamp,
) -> OrderEvent {
    OrderEvent::CancelRejected {
        timestamp,
        internal_order_id: request.internal_order_id.clone(),
        reason,
        transaction_hash: None,
    }
}
