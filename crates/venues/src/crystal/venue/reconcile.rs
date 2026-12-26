use super::*;
use crate::crystal::events::decode;
use monte_execution::RejectReason;

pub(super) fn apply(
    state: &mut State,
    params: &CrystalMarketParams,
    router: &str,
    owner: &str,
    receipt: ChainReceipt,
) -> Result<Vec<OrderEvent>> {
    let pending = state.pending.remove(&receipt.transaction_hash);
    let timestamp = receipt.timestamp;
    let tx = Some(receipt.transaction_hash.clone());
    let mut events = Vec::new();
    // For a replace, the parent and the new order that shares its cloid.
    let replacement = match &pending {
        Some((child, Action::Replace { parent })) => Some(Replacement {
            parent: parent.clone(),
            child: child.clone(),
        }),
        _ => None,
    };
    if !receipt.success {
        match (&pending, &replacement) {
            (_, Some(replacement)) if !state.orders[&replacement.parent].live => {
                events.push(replacement.parent_gone(timestamp, tx));
            }
            (_, Some(replacement)) => {
                events.extend(replacement.rejected(timestamp, reverted(), tx))
            }
            (Some((id, action)), None) => {
                events.push(rejected(id.clone(), action, timestamp, tx, reverted()))
            }
            (None, None) => {}
        }
        return Ok(events);
    }
    let mut decoded = Vec::new();
    let mut last_index = None;
    for log in receipt.logs {
        let index = u64::from_str_radix(log.log_index.trim_start_matches("0x"), 16)
            .map_err(|_| error("invalid log index"))?;
        if last_index.is_some_and(|prev| index <= prev) {
            return Err(error("Crystal logs duplicate or out of order"));
        }
        last_index = Some(index);
        for event in decode(&log, router, &params.market_address, owner)? {
            decoded.push((index, event));
        }
    }
    if let Some((id, Action::Submit)) = &pending {
        let order = state.orders.get_mut(id).unwrap();
        if order.ioc {
            order.live = true;
            events.push(OrderEvent::Accepted {
                timestamp,
                internal_order_id: id.clone(),
                venue_order_id: VenueOrderId::from(receipt.transaction_hash.clone()),
                transaction_hash: tx.clone(),
            });
        }
    }
    let mut matched = false;
    let mut replacement_cancelled_old = false;
    for (index, event) in decoded {
        match event {
            CrystalEvent::Order {
                kind,
                side,
                price,
                id: pointer,
                size,
            } => {
                let cloid = (pointer >> 41) as u16;
                if let Some(replacement) = replacement
                    .as_ref()
                    .filter(|replacement| state.orders[&replacement.child].cloid == cloid)
                {
                    let parent_was_live = state.orders[&replacement.parent].live;
                    if apply_replace_update(
                        state,
                        replacement,
                        kind,
                        side,
                        price,
                        size,
                        matched,
                        &mut replacement_cancelled_old,
                    )? {
                        matched = true;
                        let [cancel, accept] = replacement.accepted(
                            timestamp,
                            VenueOrderId::from(cloid.to_string()),
                            tx.clone(),
                        );
                        // A parent removed on chain before the replace landed
                        // was already reported expired; only the new order is
                        // news.
                        if parent_was_live {
                            events.push(cancel);
                        }
                        events.push(accept);
                    }
                    continue;
                }
                // A submit owns the placement it makes before it is live. A
                // cancel owns nothing it did not rest: one sent before its
                // order's submit or replace failed removes whatever is live
                // under the cloid, such as the parent a reverted replace left.
                let pending_id = pending
                    .as_ref()
                    .filter(|(_, action)| !matches!(action, Action::Cancel))
                    .map(|(id, _)| id);
                let Some(id) = cloid_owner(state, cloid, pending_id)? else {
                    continue;
                };
                let order = state.orders.get_mut(&id).unwrap();
                if order.side != side {
                    return Err(error("Crystal order side mismatch"));
                }
                let action = pending.as_ref().filter(|(p, _)| *p == id).map(|(_, a)| a);
                match action {
                    Some(Action::Submit) if kind == 2 || kind == 3 => {
                        if matched || price != order.raw_price || size != order.raw_size {
                            return Err(error("Crystal placement differs from request"));
                        }
                        matched = true;
                        order.live = true;
                        order.placed = true;
                        events.push(OrderEvent::Accepted {
                            timestamp,
                            internal_order_id: id,
                            venue_order_id: VenueOrderId::from(cloid.to_string()),
                            transaction_hash: tx.clone(),
                        });
                    }
                    Some(Action::Cancel) if kind <= 1 => {
                        if matched || price != order.raw_price || size != order.raw_size {
                            return Err(error("Crystal cancel differs from tracked order"));
                        }
                        matched = true;
                        order.live = false;
                        events.push(OrderEvent::CancelAccepted {
                            timestamp,
                            internal_order_id: id,
                            transaction_hash: tx.clone(),
                        });
                    }
                    None if kind <= 1 && order.live => {
                        order.live = false;
                        events.push(OrderEvent::Expired {
                            timestamp,
                            internal_order_id: id,
                            transaction_hash: tx.clone(),
                        });
                    }
                    _ => return Err(error("unexpected Crystal order mutation")),
                }
            }
            CrystalEvent::Fill {
                side,
                price,
                id: pointer,
                remaining,
                received,
                paid,
            } => {
                let cloid = (pointer >> 41) as u16;
                let Some(id) = cloid_owner(state, cloid, None)? else {
                    continue;
                };
                let order = state.orders.get_mut(&id).unwrap();
                if !order.live
                    || order.side != side
                    || order.raw_price != price
                    || paid == 0
                    || received == 0
                    || order.raw_size.checked_sub(paid) != Some(remaining)
                {
                    return Err(error("Crystal fill differs from tracked order"));
                }
                let fill_price = params.price(price);
                let quantity = if remaining == 0 {
                    order.remaining
                } else if side == Side::Buy {
                    params.quote(paid) / fill_price
                } else {
                    params.base(paid)
                };
                let fee_quote = if side == Side::Buy {
                    params.quote(paid) - params.base(received) * fill_price
                } else {
                    params.base(paid) * fill_price - params.quote(received)
                };
                if quantity <= 0.0 || quantity > order.remaining {
                    return Err(error("Crystal fill exceeds remaining quantity"));
                }
                order.remaining -= quantity;
                order.raw_size = remaining;
                order.live = remaining != 0;
                events.push(OrderEvent::Filled {
                    timestamp,
                    internal_order_id: id,
                    fill_id: format!("{}:{index}", receipt.transaction_hash),
                    liquidity: FillLiquidity::Passive,
                    side,
                    price: fill_price,
                    quantity,
                    fee_quote,
                    transaction_hash: Some(receipt.transaction_hash.clone()),
                    left_book: false,
                });
            }
            CrystalEvent::Trade {
                side,
                amount_in,
                amount_out,
            } => {
                let Some((id, Action::Submit)) = &pending else {
                    continue;
                };
                let order = state.orders.get_mut(id).unwrap();
                if !order.ioc || order.side != side || amount_in == 0 || amount_out == 0 {
                    return Err(error("unexpected Crystal taker trade"));
                }
                let (base, quote) = if side == Side::Buy {
                    (amount_out, amount_in)
                } else {
                    (amount_in, amount_out)
                };
                // Compare raw sizes: as a float, a raw size can land just
                // above or below the size requested.
                let Some(left) = order.raw_size.checked_sub(base) else {
                    return Err(error("Crystal IOC overfill"));
                };
                let quantity = if left == 0 {
                    order.remaining
                } else {
                    params.base(base).min(order.remaining)
                };
                if quantity <= 0.0 {
                    return Err(error("Crystal IOC overfill"));
                }
                order.raw_size = left;
                order.remaining -= quantity;
                events.push(OrderEvent::Filled {
                    timestamp,
                    internal_order_id: id.clone(),
                    fill_id: format!("{}:{index}", receipt.transaction_hash),
                    liquidity: FillLiquidity::Aggressive,
                    side,
                    price: params.quote(quote) / quantity,
                    quantity,
                    fee_quote: 0.0,
                    transaction_hash: Some(receipt.transaction_hash.clone()),
                    left_book: false,
                });
            }
        }
    }
    if let Some(replacement) = replacement {
        if !matched {
            events.extend(unmatched_replace(
                state,
                &replacement,
                replacement_cancelled_old,
                timestamp,
                tx,
            )?);
        }
        return Ok(events);
    }
    if let Some((id, action)) = pending {
        let order = state.orders.get_mut(&id).unwrap();
        if order.ioc {
            order.live = false;
            if order.remaining > 0.0 {
                events.push(OrderEvent::Expired {
                    timestamp,
                    internal_order_id: id,
                    transaction_hash: tx,
                });
            }
        } else if !matched {
            if matches!(action, Action::Submit) {
                return Err(error(
                    "successful Crystal submit has no matching placement event",
                ));
            }
            let (cloid, placed) = (order.cloid, order.placed);
            if matches!(action, Action::Cancel) && cloid_owner(state, cloid, None)?.is_none() {
                // An order that never rested was already reported rejected,
                // so a cancel sent before then has nothing to report.
                if placed {
                    events.push(OrderEvent::CancelAccepted {
                        timestamp,
                        internal_order_id: id,
                        transaction_hash: tx,
                    });
                }
            } else {
                return Err(error(
                    "successful Crystal cancel of live order made no matching order change",
                ));
            }
        }
    }
    Ok(events)
}

/// The order that owns `cloid` for an event in this receipt: the live order,
/// or the one this receipt's pending action is for. A replace leaves at most
/// one of the orders sharing a cloid live, so more than one is a bug.
fn cloid_owner(
    state: &State,
    cloid: u16,
    pending_id: Option<&InternalOrderId>,
) -> Result<Option<InternalOrderId>> {
    if cloid == 0 {
        return Ok(None);
    }
    let mut owners = state
        .orders
        .iter()
        .filter(|(id, order)| order.cloid == cloid && (order.live || pending_id == Some(*id)))
        .map(|(id, _)| id);
    let owner = owners.next().cloned();
    if owners.next().is_some() {
        return Err(error("two tracked Crystal orders share a live cloid"));
    }
    Ok(owner)
}

/// Apply one order update from this receipt's replace. Crystal logs the
/// parent's cancel, then the new placement; or one in-place size decrease at
/// the same price. Returns whether the new order now rests in the parent's
/// place.
#[allow(clippy::too_many_arguments)]
fn apply_replace_update(
    state: &mut State,
    replacement: &Replacement,
    kind: u8,
    side: Side,
    price: u128,
    size: u128,
    matched: bool,
    cancelled_old: &mut bool,
) -> Result<bool> {
    let parent = &state.orders[&replacement.parent];
    let child = &state.orders[&replacement.child];
    if parent.side != side || child.side != side {
        return Err(error("Crystal order side mismatch"));
    }
    if kind <= 1 {
        if *cancelled_old || !parent.live || price != parent.raw_price || size != parent.raw_size {
            return Err(error(
                "Crystal replacement cancellation differs from tracked order",
            ));
        }
        *cancelled_old = true;
        return Ok(false);
    }
    let valid = if kind <= 3 {
        (!parent.live || *cancelled_old) && price == child.raw_price && size == child.raw_size
    } else {
        parent.live
            && price == parent.raw_price
            && price == child.raw_price
            && parent.raw_size.checked_sub(size) == Some(child.raw_size)
    };
    if matched || !valid {
        return Err(error("Crystal replacement differs from request"));
    }
    state.orders.get_mut(&replacement.parent).unwrap().live = false;
    let child = state.orders.get_mut(&replacement.child).unwrap();
    child.live = true;
    child.placed = true;
    Ok(true)
}

/// A replace that confirmed without resting the new order.
fn unmatched_replace(
    state: &mut State,
    replacement: &Replacement,
    cancelled_old: bool,
    timestamp: u64,
    tx: Option<String>,
) -> Result<Vec<OrderEvent>> {
    let parent = state.orders.get_mut(&replacement.parent).unwrap();
    if cancelled_old {
        // Crystal can cancel successfully but fail to rest a replacement
        // (for example when the new price crosses). The old order is gone.
        parent.live = false;
        parent.remaining = 0.0;
        parent.raw_size = 0;
        return Ok(replacement
            .canceled_without_child(
                timestamp,
                RejectReason::PostOnlyWouldCross("Crystal replacement did not rest".to_owned()),
                tx,
            )
            .into());
    }
    if !parent.live {
        // A fill already made the parent terminal before this replace.
        return Ok(vec![replacement.parent_gone(timestamp, tx)]);
    }
    Err(error(
        "successful Crystal replace of live order made no matching order change",
    ))
}

fn rejected(
    id: InternalOrderId,
    action: &Action,
    timestamp: u64,
    transaction_hash: Option<String>,
    reason: RejectReason,
) -> OrderEvent {
    match action {
        Action::Submit | Action::Replace { .. } => OrderEvent::Rejected {
            timestamp,
            internal_order_id: id,
            reason,
            transaction_hash,
        },
        Action::Cancel => OrderEvent::CancelRejected {
            timestamp,
            internal_order_id: id,
            reason,
            transaction_hash,
        },
    }
}

fn reverted() -> RejectReason {
    RejectReason::Reverted("Crystal transaction reverted".to_owned())
}
