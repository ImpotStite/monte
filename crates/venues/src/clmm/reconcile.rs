//! Receipt reconciliation, fill settlement, and auto-burn handling for
//! [`ClmmExecutionVenue`].

use super::abi::{
    ExecutorEvent, REJECT_ORDER_NOT_LIVE, REJECT_POST_ONLY_WOULD_CROSS, decode_log,
    encode_cancel_limit,
};
use super::math::{human_to_raw, raw_to_human};
use super::venue::{CANCEL_LIMIT_GAS_LIMIT, ClmmExecutionVenue, PendingAction, QTY_EPSILON};
use crate::evm::transport::{ChainReceipt, ChainTransport};
use monte_core::{InternalOrderId, Side, VenueOrderId};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason, fill_slack};
use std::collections::HashSet;

impl<T: ChainTransport> ClmmExecutionVenue<T> {
    pub(super) fn apply_receipt(
        &mut self,
        receipt: ChainReceipt,
        out: &mut Vec<OrderEvent>,
    ) -> Result<(), ExecutionError> {
        let tx_hash = receipt.transaction_hash.clone();
        let ts = receipt.timestamp;

        let mut decoded = Vec::new();
        for log in &receipt.logs {
            if let Some(ev) = decode_log(log, &self.params.executor, &self.params.target) {
                decoded.push(ev);
            }
        }

        if let Some(action) = self.pending.remove(&tx_hash) {
            if !receipt.success {
                self.handle_reverted_action(action, ts, tx_hash, out);
                return Ok(());
            }
            self.handle_confirmed_action(action, &decoded, ts, tx_hash, out)?;
        }

        for ev in decoded {
            let tick = match ev {
                ExecutorEvent::PoolSwapTick { tick, .. }
                | ExecutorEvent::SwapExecuted { tick, .. } => tick,
                _ => continue,
            };
            self.trigger_auto_burns(tick);
        }
        Ok(())
    }

    fn trigger_auto_burns(&mut self, pool_tick: i32) {
        // A failed venue sends nothing more.
        if self.health.is_some() {
            return;
        }
        let crossed: Vec<(InternalOrderId, u64)> = self
            .orders
            .iter()
            .filter(|(id, o)| {
                o.live
                    && !o.ioc
                    && !o.auto_burning
                    && !self.has_pending_action(id)
                    && if self.params.rests_below_tick(o.side) {
                        pool_tick < o.tick_lower
                    } else {
                        pool_tick >= o.tick_upper
                    }
            })
            .map(|(id, o)| (id.clone(), o.cloid))
            .collect();

        for (id, cloid) in crossed {
            let calldata = encode_cancel_limit(&self.params.target, cloid);
            if let Ok(tx_hash) = self.transport.send(calldata, CANCEL_LIMIT_GAS_LIMIT) {
                if let Some(o) = self.orders.get_mut(&id) {
                    o.auto_burning = true;
                }
                self.pending.insert(
                    tx_hash,
                    PendingAction::CancelLimit {
                        id,
                        auto_burn: true,
                    },
                );
            }
        }
    }

    fn handle_reverted_action(
        &mut self,
        action: PendingAction,
        ts: monte_core::Timestamp,
        tx_hash: String,
        out: &mut Vec<OrderEvent>,
    ) {
        let reverted = || RejectReason::Reverted("transaction reverted".to_owned());
        match action {
            PendingAction::Swap(id) | PendingAction::PlaceLimit(id) => {
                if let Some(o) = self.orders.get_mut(&id) {
                    o.live = false;
                }
                out.push(OrderEvent::Rejected {
                    timestamp: ts,
                    internal_order_id: id,
                    reason: reverted(),
                    transaction_hash: Some(tx_hash),
                });
            }
            PendingAction::CancelLimit { id, auto_burn } => {
                if auto_burn {
                    if let Some(o) = self.orders.get_mut(&id) {
                        o.auto_burning = false;
                    }
                } else {
                    out.push(OrderEvent::CancelRejected {
                        timestamp: ts,
                        internal_order_id: id,
                        reason: reverted(),
                        transaction_hash: Some(tx_hash),
                    });
                }
            }
            PendingAction::ReplaceLimit { parent, child } => {
                if let Some(o) = self.orders.get_mut(&child) {
                    o.live = false;
                }
                let parent_live = self.orders.get(&parent).is_some_and(|o| o.live);
                if !parent_live {
                    out.push(OrderEvent::Rejected {
                        timestamp: ts,
                        internal_order_id: child,
                        reason: RejectReason::ReplacedOrderGone,
                        transaction_hash: Some(tx_hash),
                    });
                } else {
                    out.push(OrderEvent::CancelRejected {
                        timestamp: ts,
                        internal_order_id: parent,
                        reason: RejectReason::BatchRolledBack,
                        transaction_hash: Some(tx_hash.clone()),
                    });
                    out.push(OrderEvent::Rejected {
                        timestamp: ts,
                        internal_order_id: child,
                        reason: reverted(),
                        transaction_hash: Some(tx_hash),
                    });
                }
            }
            PendingAction::CancelAll { ids, .. } => {
                for id in ids {
                    out.push(OrderEvent::CancelRejected {
                        timestamp: ts,
                        internal_order_id: id,
                        reason: reverted(),
                        transaction_hash: Some(tx_hash.clone()),
                    });
                }
            }
        }
    }

    fn handle_confirmed_action(
        &mut self,
        action: PendingAction,
        decoded: &[ExecutorEvent],
        ts: monte_core::Timestamp,
        tx_hash: String,
        out: &mut Vec<OrderEvent>,
    ) -> Result<(), ExecutionError> {
        match action {
            PendingAction::Swap(id) => {
                let Some(order) = self.orders.get_mut(&id) else {
                    return Ok(());
                };
                let cloid = order.cloid;
                let side = order.side;
                let order_qty = order.quantity;
                let limit = order.price;
                order.live = false;
                let Some((a0, a1)) = decoded.iter().find_map(|e| match e {
                    ExecutorEvent::SwapExecuted {
                        cloid: c,
                        amount0,
                        amount1,
                        ..
                    } if *c == cloid => Some((*amount0, *amount1)),
                    _ => None,
                }) else {
                    return Err(ExecutionError::new(format!(
                        "confirmed swap receipt {tx_hash} missing SwapExecuted for cloid {cloid}"
                    )));
                };
                let venue_order_id = VenueOrderId::from(cloid.to_string());
                out.push(OrderEvent::Accepted {
                    timestamp: ts,
                    internal_order_id: id.clone(),
                    venue_order_id,
                    transaction_hash: Some(tx_hash.clone()),
                });
                let (base, quote) = if self.params.inverted {
                    (
                        raw_to_human(a1.unsigned_abs(), self.params.quote_decimals),
                        raw_to_human(a0.unsigned_abs(), self.params.base_decimals),
                    )
                } else {
                    (
                        raw_to_human(a0.unsigned_abs(), self.params.base_decimals),
                        raw_to_human(a1.unsigned_abs(), self.params.quote_decimals),
                    )
                };
                // An older executor may settle a one-sided swap. Stop
                // trading rather than recording a debit as an expiration.
                if (a0 < 0 && a1 <= 0) || (a1 < 0 && a0 <= 0) {
                    return Err(ExecutionError::new(format!(
                        "swap {tx_hash} debited input without output ({a0}, {a1}), reconcile balances"
                    )));
                }
                if base > 0.0 && quote > 0.0 {
                    let raw_base = if self.params.inverted { a1 } else { a0 }.unsigned_abs();
                    let raw_order = human_to_raw(order_qty, self.params.named_base_decimals())
                        .map_err(ExecutionError::new)?;
                    // One part in a billion is rounding, not a partial fill. Neither is
                    // anything within OrderManager's own fill slack, which is wider for
                    // tiny orders: it cannot expire an order it already counts as filled.
                    let fully_filled = raw_base >= raw_order - raw_order / 1_000_000_000
                        || order_qty - base <= fill_slack(order_qty);
                    let reported_base = base.min(order_qty);
                    // Each executor swap targets one pool. Prefer its Swap
                    // event over slot0 at startup if the protocol fee changed.
                    let fee_pips = decoded
                        .iter()
                        .find_map(|event| match event {
                            ExecutorEvent::PoolSwapTick {
                                fee_pips: Some(pips),
                                ..
                            } => Some(*pips),
                            _ => None,
                        })
                        .unwrap_or_else(|| self.params.taker_fee_pips(side));
                    let (input, output) = if self.params.zero_for_one(side) {
                        (a0.unsigned_abs(), a1.unsigned_abs())
                    } else {
                        (a1.unsigned_abs(), a0.unsigned_abs())
                    };
                    let no_net_input = || ExecutionError::new("swap has no net input");
                    let net_input =
                        super::math::net_swap_input(input, fee_pips).ok_or_else(no_net_input)?;
                    let pre_fee_price = super::math::pre_fee_swap_price(
                        side,
                        quote / reported_base,
                        input,
                        fee_pips,
                    )
                    .ok_or_else(no_net_input)?;
                    // Whatever this moves out of the price goes into the fee.
                    let pre_fee_price = super::math::undo_dust_rounding(
                        side,
                        pre_fee_price,
                        limit,
                        net_input,
                        output,
                    );
                    let fee_quote = (quote - pre_fee_price * reported_base).abs();
                    let fill_id = self.next_fill_id(&tx_hash);
                    out.push(OrderEvent::Filled {
                        timestamp: ts,
                        internal_order_id: id.clone(),
                        fill_id,
                        liquidity: FillLiquidity::Aggressive,
                        side,
                        price: pre_fee_price,
                        quantity: reported_base,
                        fee_quote,
                        transaction_hash: Some(tx_hash.clone()),
                        left_book: fully_filled,
                    });
                    if !fully_filled {
                        out.push(OrderEvent::Expired {
                            timestamp: ts,
                            internal_order_id: id,
                            transaction_hash: Some(tx_hash),
                        });
                    }
                } else {
                    out.push(OrderEvent::Expired {
                        timestamp: ts,
                        internal_order_id: id,
                        transaction_hash: Some(tx_hash),
                    });
                }
            }
            PendingAction::PlaceLimit(id) => {
                let Some(order) = self.orders.get_mut(&id) else {
                    return Ok(());
                };
                let cloid = order.cloid;
                if let Some(reason_code) = find_limit_rejected(decoded, cloid) {
                    order.live = false;
                    out.push(OrderEvent::Rejected {
                        timestamp: ts,
                        internal_order_id: id,
                        reason: reject_code_to_reason(reason_code),
                        transaction_hash: Some(tx_hash),
                    });
                    return Ok(());
                }
                let Some((a0, a1)) = decoded.iter().find_map(|e| match e {
                    ExecutorEvent::LimitPlaced {
                        cloid: c,
                        amount0,
                        amount1,
                        ..
                    } if *c == cloid => Some((*amount0, *amount1)),
                    _ => None,
                }) else {
                    return Err(ExecutionError::new(format!(
                        "confirmed place receipt {tx_hash} missing LimitPlaced for cloid {cloid}"
                    )));
                };
                order.deposited0 = a0;
                order.deposited1 = a1;
                order.live = true;
                order.placed = true;
                out.push(OrderEvent::Accepted {
                    timestamp: ts,
                    internal_order_id: id,
                    venue_order_id: VenueOrderId::from(cloid.to_string()),
                    transaction_hash: Some(tx_hash),
                });
            }
            PendingAction::CancelLimit { id, auto_burn } => {
                let Some(cloid) = self.orders.get(&id).map(|o| o.cloid) else {
                    return Ok(());
                };
                if let Some(reason_code) = find_limit_rejected(decoded, cloid) {
                    if auto_burn {
                        if let Some(o) = self.orders.get_mut(&id) {
                            o.auto_burning = false;
                        }
                    } else {
                        out.push(OrderEvent::CancelRejected {
                            timestamp: ts,
                            internal_order_id: id,
                            reason: reject_code_to_reason(reason_code),
                            transaction_hash: Some(tx_hash),
                        });
                    }
                    return Ok(());
                }
                let Some(burn_ev) = decoded.iter().find_map(|e| match e {
                    ExecutorEvent::LimitCanceled {
                        cloid: c,
                        amount0,
                        amount1,
                        fee0,
                        fee1,
                    } if *c == cloid => Some((*amount0, *amount1, *fee0, *fee1)),
                    _ => None,
                }) else {
                    return Err(ExecutionError::new(format!(
                        "confirmed cancel receipt {tx_hash} missing LimitCanceled for cloid {cloid}"
                    )));
                };
                let kind = if auto_burn {
                    BurnKind::AutoBurn
                } else {
                    BurnKind::RequestedCancel
                };
                self.emit_burn_settlement(&id, burn_ev, kind, ts, &tx_hash, out);
            }
            PendingAction::ReplaceLimit { parent, child } => {
                let Some(parent_cloid) = self.orders.get(&parent).map(|o| o.cloid) else {
                    return Ok(());
                };
                let Some(child_cloid) = self.orders.get(&child).map(|o| o.cloid) else {
                    return Ok(());
                };
                if let Some(reason_code) = find_limit_rejected(decoded, child_cloid) {
                    if let Some(o) = self.orders.get_mut(&child) {
                        o.live = false;
                    }
                    if reason_code == REJECT_ORDER_NOT_LIVE {
                        out.push(OrderEvent::Rejected {
                            timestamp: ts,
                            internal_order_id: child,
                            reason: RejectReason::ReplacedOrderGone,
                            transaction_hash: Some(tx_hash),
                        });
                    } else {
                        out.push(OrderEvent::CancelRejected {
                            timestamp: ts,
                            internal_order_id: parent,
                            reason: RejectReason::BatchRolledBack,
                            transaction_hash: Some(tx_hash.clone()),
                        });
                        out.push(OrderEvent::Rejected {
                            timestamp: ts,
                            internal_order_id: child,
                            reason: reject_code_to_reason(reason_code),
                            transaction_hash: Some(tx_hash),
                        });
                    }
                    return Ok(());
                }
                let Some((old_burn, new_dep)) = decoded.iter().find_map(|e| match e {
                    ExecutorEvent::LimitReplaced {
                        old_cloid,
                        new_cloid,
                        old_amount0,
                        old_amount1,
                        old_fee0,
                        old_fee1,
                        new_amount0,
                        new_amount1,
                        ..
                    } if *old_cloid == parent_cloid && *new_cloid == child_cloid => Some((
                        (*old_amount0, *old_amount1, *old_fee0, *old_fee1),
                        (*new_amount0, *new_amount1),
                    )),
                    _ => None,
                }) else {
                    return Err(ExecutionError::new(format!(
                        "confirmed replace receipt {tx_hash} missing LimitReplaced for cloids {parent_cloid}->{child_cloid}"
                    )));
                };
                self.emit_burn_settlement(
                    &parent,
                    old_burn,
                    BurnKind::RequestedCancel,
                    ts,
                    &tx_hash,
                    out,
                );
                if let Some(child_order) = self.orders.get_mut(&child) {
                    child_order.deposited0 = new_dep.0;
                    child_order.deposited1 = new_dep.1;
                    child_order.live = true;
                    child_order.placed = true;
                }
                out.push(OrderEvent::Accepted {
                    timestamp: ts,
                    internal_order_id: child,
                    venue_order_id: VenueOrderId::from(child_cloid.to_string()),
                    transaction_hash: Some(tx_hash),
                });
            }
            PendingAction::CancelAll { ids, .. } => {
                let mut remaining: HashSet<_> = ids.into_iter().collect();
                for ev in decoded {
                    if let ExecutorEvent::LimitCanceled {
                        cloid,
                        amount0,
                        amount1,
                        fee0,
                        fee1,
                    } = ev
                    {
                        let id = self.cloid_to_id.get(cloid).cloned().ok_or_else(|| {
                            ExecutionError::new(format!(
                                "cancelAll receipt {tx_hash} burned unknown cloid {cloid}"
                            ))
                        })?;
                        // A failed replace can restore a parent while cancelAll
                        // is in flight. Its burn ends it without a cancel request.
                        let kind = if remaining.remove(&id) {
                            BurnKind::RequestedCancel
                        } else {
                            BurnKind::UnsolicitedCancel
                        };
                        self.emit_burn_settlement(
                            &id,
                            (*amount0, *amount1, *fee0, *fee1),
                            kind,
                            ts,
                            &tx_hash,
                            out,
                        );
                    }
                }
                for id in remaining {
                    if self.orders.get(&id).is_some_and(|o| o.live) {
                        return Err(ExecutionError::new(format!(
                            "cancelAll receipt {tx_hash} left live order {id} unburned"
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn emit_burn_settlement(
        &mut self,
        id: &InternalOrderId,
        burn: (u128, u128, u128, u128),
        kind: BurnKind,
        ts: monte_core::Timestamp,
        tx_hash: &str,
        out: &mut Vec<OrderEvent>,
    ) {
        let Some(order) = self.orders.get_mut(id) else {
            return;
        };
        order.live = false;
        order.auto_burning = false;
        let side = order.side;
        let fallback_price = order.price;
        let order_qty = order.quantity;
        let dep0 = order.deposited0;
        let dep1 = order.deposited1;

        let (a0, a1, f0, f1) = burn;
        let (raw_filled_base, quote_delta) = match (self.params.inverted, side) {
            (false, Side::Buy) => (
                raw_to_human(a0, self.params.base_decimals),
                raw_to_human(dep1.saturating_sub(a1), self.params.quote_decimals),
            ),
            (false, Side::Sell) => (
                raw_to_human(dep0.saturating_sub(a0), self.params.base_decimals),
                raw_to_human(a1, self.params.quote_decimals),
            ),
            (true, Side::Buy) => (
                raw_to_human(a1, self.params.quote_decimals),
                raw_to_human(dep0.saturating_sub(a0), self.params.base_decimals),
            ),
            (true, Side::Sell) => (
                raw_to_human(dep1.saturating_sub(a1), self.params.quote_decimals),
                raw_to_human(a0, self.params.base_decimals),
            ),
        };

        // Clamp minor rounding overfill from f64 liquidity conversion / Uniswap
        // mint ceil-rounding so OrderManager never rejects `filled > order_qty`.
        let reported_qty = raw_filled_base.min(order_qty);
        let fill_price = if reported_qty > QTY_EPSILON && quote_delta > QTY_EPSILON {
            quote_delta / reported_qty
        } else {
            fallback_price
        };
        let rebate = if self.params.inverted {
            raw_to_human(f0, self.params.base_decimals)
                + raw_to_human(f1, self.params.quote_decimals) * fill_price
        } else {
            raw_to_human(f1, self.params.quote_decimals)
                + raw_to_human(f0, self.params.base_decimals) * fill_price
        };
        let fee_quote = -rebate;

        let fully_filled = reported_qty >= order_qty - QTY_EPSILON;
        let fill_closes_order = matches!(kind, BurnKind::AutoBurn) || fully_filled;
        if reported_qty > QTY_EPSILON {
            let fill_id = self.next_fill_id(tx_hash);
            out.push(OrderEvent::Filled {
                timestamp: ts,
                internal_order_id: id.clone(),
                fill_id,
                liquidity: FillLiquidity::Passive,
                side,
                price: fill_price,
                quantity: reported_qty,
                fee_quote,
                transaction_hash: Some(tx_hash.to_owned()),
                left_book: fill_closes_order,
            });
            if fill_closes_order {
                return;
            }
        }

        match kind {
            BurnKind::RequestedCancel => out.push(OrderEvent::CancelAccepted {
                timestamp: ts,
                internal_order_id: id.clone(),
                transaction_hash: Some(tx_hash.to_owned()),
            }),
            BurnKind::AutoBurn | BurnKind::UnsolicitedCancel => out.push(OrderEvent::Expired {
                timestamp: ts,
                internal_order_id: id.clone(),
                transaction_hash: Some(tx_hash.to_owned()),
            }),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BurnKind {
    RequestedCancel,
    AutoBurn,
    UnsolicitedCancel,
}

fn find_limit_rejected(decoded: &[ExecutorEvent], cloid: u64) -> Option<u8> {
    decoded.iter().find_map(|e| match e {
        ExecutorEvent::LimitRejected { cloid: c, reason } if *c == cloid => Some(*reason),
        _ => None,
    })
}

fn reject_code_to_reason(code: u8) -> RejectReason {
    match code {
        REJECT_POST_ONLY_WOULD_CROSS => {
            RejectReason::PostOnlyWouldCross("pool tick crossed post-only range".to_owned())
        }
        REJECT_ORDER_NOT_LIVE => RejectReason::OrderNotLive("order not live on-chain".to_owned()),
        other => RejectReason::VenueError(format!("unknown executor reject code {other}")),
    }
}
