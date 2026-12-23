//! Passive maker fill, aggressive taker fill, and expire-maker STP decoding
//! for [`super::adapter::AftermathPerpsOrderEntry`].

use super::adapter::AftermathPerpsOrderEntry;
use super::events::{CanceledOrder, FilledMakerOrders, FilledTakerOrder, decode, ifixed_to_f64};
use super::ids::{order_price, order_side};
use crate::aftermath_perps::definition::raw_to_f64;
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{FillLiquidity, OrderEvent};
use crate::sui::exec::Execution;

pub(super) struct TakerFill {
    pub(super) fill_id: String,
    pub(super) price: f64,
    pub(super) quantity: f64,
    pub(super) fee_quote: f64,
}

impl AftermathPerpsOrderEntry {
    /// Decode an external `CanceledOrder` event from the checkpoint stream.
    ///
    /// Returns `Some(OrderEvent::Expired)` if the canceled order belongs to our
    /// account and market and is still tracked as active (i.e. it was canceled
    /// externally by a keeper, liquidation, or another key rather than already
    /// processed by our own `executed()`).
    pub fn decode_checkpoint_cancel_event(
        &mut self,
        tx_digest: &str,
        contents: &[u8],
        timestamp: Timestamp,
    ) -> Result<Option<OrderEvent>, String> {
        let account_id = self.config.account.account_id;
        let market = self.config.market.clearing_house.id.into_inner();
        let decoded: CanceledOrder = decode(contents)?;
        if decoded.ch_id != market || decoded.account_id != account_id {
            return Ok(None);
        }
        if self.ended_orders.remove(&decoded.order_id).is_some() {
            return Ok(None);
        }
        let client_order_id = decoded
            .client_order_id
            .or_else(|| self.resting_order_ids.get(&decoded.order_id).copied());
        let Some(client_order_id) = client_order_id else {
            return Ok(None);
        };
        let Some(internal_order_id) = self.client_order_ids.internal(client_order_id).cloned()
        else {
            return Ok(None);
        };
        self.resting_order_ids.remove(&decoded.order_id);
        self.client_order_ids.forget(client_order_id);
        let hash = (!tx_digest.is_empty()).then(|| tx_digest.to_owned());
        Ok(Some(OrderEvent::Expired {
            timestamp,
            internal_order_id,
            transaction_hash: hash,
        }))
    }

    /// Decode passive maker fills and expiry/STP removals for this account from
    /// a Sui checkpoint or executed-finality stream's `FilledMakerOrders` Move
    /// event.
    pub fn decode_checkpoint_maker_events(
        &mut self,
        tx_digest: &str,
        event_index: u64,
        contents: &[u8],
        timestamp: Timestamp,
    ) -> Result<Vec<OrderEvent>, String> {
        let account_id = self.config.account.account_id;
        let market = self.config.market.clearing_house.id.into_inner();
        let decoded: FilledMakerOrders = decode(contents)?;
        let hash = (!tx_digest.is_empty()).then(|| tx_digest.to_owned());
        let mut events = Vec::new();
        for (fill_idx, fill) in decoded.fills.into_iter().enumerate() {
            if fill.ch_id != market || fill.maker_account_id != account_id {
                continue;
            }
            let fill_id = format!("{tx_digest}:{event_index}:{fill_idx}:maker");
            let internal_order_id = fill.client_order_id.and_then(|id| {
                self.client_order_ids
                    .internal(id)
                    .or_else(|| self.ended_orders.get(&fill.order_id))
                    .cloned()
            });
            let (Some(client_order_id), Some(internal_order_id)) =
                (fill.client_order_id, internal_order_id)
            else {
                // One of ours that has ended (a repeat delivery) is skipped,
                // as is a removal without a trade. A trade on our account by
                // an order this venue never sent is another client's: the
                // position would drift unseen.
                let ours = fill
                    .client_order_id
                    .is_some_and(|id| self.client_order_ids.issued(id));
                if fill.filled_size > 0 && !ours {
                    return Err(format!(
                        "our account's resting order {} (client order ID {:?}) filled {} in \
                         {tx_digest}, and this venue never sent it; another client is trading \
                         this account",
                        fill.order_id, fill.client_order_id, fill.filled_size
                    ));
                }
                continue;
            };
            if fill.filled_size == 0 {
                if fill.canceled_size > 0 && fill.remaining_size == 0 {
                    self.resting_order_ids.remove(&fill.order_id);
                    self.client_order_ids.forget(client_order_id);
                    // Our own self-match, already answered.
                    if self.ended_orders.remove(&fill.order_id).is_some() {
                        continue;
                    }
                    events.push(OrderEvent::Expired {
                        timestamp,
                        internal_order_id,
                        transaction_hash: hash.clone(),
                    });
                }
                continue;
            }
            let left_book = fill.remaining_size == 0;
            if left_book {
                self.resting_order_ids.remove(&fill.order_id);
                self.client_order_ids.forget(client_order_id);
            }
            events.push(OrderEvent::Filled {
                timestamp,
                internal_order_id,
                fill_id,
                liquidity: FillLiquidity::Passive,
                side: order_side(fill.order_id),
                price: raw_to_f64(order_price(fill.order_id)),
                quantity: raw_to_f64(fill.filled_size),
                fee_quote: ifixed_to_f64(&fill.maker_fees),
                transaction_hash: hash.clone(),
                left_book,
            });
        }
        Ok(events)
    }

    /// Report our resting orders that expired before `chain_ms`, the time of a
    /// checkpoint whose events have been read. The venue emits nothing when an
    /// order expires, and leaves it on the book. Later transactions run at or
    /// after `chain_ms`, so none can still fill it.
    pub fn expire_resting_orders(
        &mut self,
        chain_ms: u64,
        timestamp: Timestamp,
    ) -> Vec<OrderEvent> {
        let mut events = Vec::new();
        while let Some(&(expiration_ms, order_id)) = self.expirations.first()
            && expiration_ms < chain_ms
        {
            self.expirations.pop_first();
            // Not resting: it filled or was canceled first.
            let Some(client_order_id) = self.resting_order_ids.remove(&order_id) else {
                continue;
            };
            self.expired_order_ids.insert(order_id);
            if let Some(internal_order_id) =
                self.client_order_ids.internal(client_order_id).cloned()
            {
                self.client_order_ids.forget(client_order_id);
                events.push(OrderEvent::Expired {
                    timestamp,
                    internal_order_id,
                    transaction_hash: None,
                });
            }
        }
        events
    }

    pub(super) fn taker_fills_in(&self, execution: &Execution) -> Result<Vec<TakerFill>, String> {
        let account_id = self.config.account.account_id;
        let market = self.config.market.clearing_house.id.into_inner();
        let maker_type = self.config.deployment.event_type("FilledMakerOrders");
        let taker_type = self.config.deployment.event_type("FilledTakerOrder");

        let mut total_taker_fee = 0.0_f64;
        for event in execution.events_of(&taker_type) {
            let decoded: FilledTakerOrder = decode(&event.contents)?;
            if decoded.ch_id == market && decoded.taker_account_id == account_id {
                total_taker_fee += ifixed_to_f64(&decoded.taker_fees)
                    + ifixed_to_f64(&decoded.integrator_fee_paid_usd);
            }
        }

        let mut raw_fills: Vec<(String, f64, f64)> = Vec::new();
        for (event_idx, event) in execution.events_of(&maker_type).enumerate() {
            let decoded: FilledMakerOrders = decode(&event.contents)?;
            for (fill_idx, fill) in decoded.fills.into_iter().enumerate() {
                if fill.ch_id != market
                    || fill.taker_account_id != account_id
                    || fill.filled_size == 0
                {
                    continue;
                }
                let price = raw_to_f64(order_price(fill.order_id));
                let quantity = raw_to_f64(fill.filled_size);
                let fill_id = format!("{}:{}:{}:taker", execution.digest, event_idx, fill_idx);
                raw_fills.push((fill_id, price, quantity));
            }
        }
        let total_notional: f64 = raw_fills.iter().map(|(_, p, q)| p * q).sum();
        Ok(raw_fills
            .into_iter()
            .map(|(fill_id, price, quantity)| {
                let fee_quote = if total_notional > 0.0 {
                    total_taker_fee * ((price * quantity) / total_notional)
                } else {
                    0.0
                };
                TakerFill {
                    fill_id,
                    price,
                    quantity,
                    fee_quote,
                }
            })
            .collect())
    }

    /// Our resting orders that this transaction removed without trading:
    /// self-matched by one of our own new orders, or expired and swept.
    pub(super) fn removed_by_self_match(
        &mut self,
        execution: &Execution,
    ) -> Result<Vec<InternalOrderId>, String> {
        let account_id = self.config.account.account_id;
        let market = self.config.market.clearing_house.id.into_inner();
        let mut removed = Vec::new();
        let event_type = self.config.deployment.event_type("FilledMakerOrders");
        for event in execution.events_of(&event_type) {
            let event: FilledMakerOrders = decode(&event.contents)?;
            for fill in event.fills {
                if fill.ch_id != market || fill.maker_account_id != account_id {
                    continue;
                }
                if fill.filled_size != 0 || fill.remaining_size != 0 || fill.canceled_size == 0 {
                    return Err(format!(
                        "our resting order {} met an order in our own transaction and \
                         did not simply leave the book (filled {}, remaining {}, canceled {}, \
                         taker account {})",
                        fill.order_id,
                        fill.filled_size,
                        fill.remaining_size,
                        fill.canceled_size,
                        fill.taker_account_id
                    ));
                }
                let Some(client_order_id) = fill.client_order_id else {
                    continue;
                };
                if let Some(internal_order_id) =
                    self.client_order_ids.internal(client_order_id).cloned()
                {
                    self.resting_order_ids.remove(&fill.order_id);
                    self.client_order_ids.forget(client_order_id);
                    self.ended_orders
                        .insert(fill.order_id, internal_order_id.clone());
                    removed.push(internal_order_id);
                }
            }
        }
        Ok(removed)
    }
}
