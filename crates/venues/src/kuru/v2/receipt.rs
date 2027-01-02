//! Reading a KURU2 receipt: each leg's result is the record its operation
//! index tags, and our own records settle the slot book.
use super::*;
use std::collections::BTreeSet;

/// What one operation produced, read from the receipt's tagged records.
#[derive(Default)]
struct OperationResult {
    outcome: Option<Outcome>,
    /// The order it left resting, if any.
    rested: Option<BookRecord>,
    /// Its taker fills and each fill's share of the match's taker fee.
    fills: Vec<(TradeRecord, f64)>,
}

/// What a successful receipt says about this account.
struct ReceiptResults {
    /// Each tagged operation's result.
    operations: BTreeMap<u8, OperationResult>,
    /// Every order of ours the transaction removed from the book, tagged or
    /// not. An in-place replace removes the old order with an untagged delete
    /// (its operation's tag goes to the new order), so a cancel leg is read
    /// from here rather than from its operation.
    deleted: BTreeSet<u64>,
    /// Every resting order of ours a trade in the transaction emptied. Its
    /// fill reaches the order through market data.
    emptied: BTreeSet<u64>,
}

/// Group the receipt's records by operation, and apply what they say about
/// our own orders to the slot book.
fn read_receipt(
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
    receipt: &KuruTransactionReceipt,
    slots: &mut SlotBook,
) -> ReceiptResults {
    let mut results: BTreeMap<u8, OperationResult> = BTreeMap::new();
    let mut deleted = BTreeSet::new();
    let mut emptied = BTreeSet::new();
    let mut run: Vec<TradeRecord> = Vec::new();
    for log in &receipt.logs {
        if !log.address.eq_ignore_ascii_case(&ctx.market_address) {
            continue;
        }
        if log.topic0.eq_ignore_ascii_case(BOOK_UPDATES_PACKED_TOPIC0) {
            let Ok(updates) = decode_book_updates(&log.data) else {
                crate::events::order_state_unknown(
                    "kuru2",
                    format_args!(
                        "undecodable BookUpdatesPacked in receipt {}",
                        receipt.tx_hash
                    ),
                );
                continue;
            };
            for record in updates.records {
                if record.user_id == ctx.account_id {
                    match record.kind {
                        BookRecordKind::Live => slots.rested(record.slot_idx, record.order_id),
                        BookRecordKind::Delete => {
                            slots.gone(record.order_id);
                            deleted.insert(record.order_id);
                        }
                        BookRecordKind::Sentinel => {}
                    }
                }
                if record.outcome == Outcome::None {
                    continue;
                }
                let result = results.entry(record.operation_index).or_default();
                result.outcome = Some(record.outcome);
                match record.kind {
                    BookRecordKind::Live => result.rested = Some(record),
                    BookRecordKind::Delete | BookRecordKind::Sentinel => {}
                }
            }
        } else if log.topic0.eq_ignore_ascii_case(TRADES_PACKED_TOPIC0) {
            let Ok(trades) = decode_trades(&log.data) else {
                crate::events::order_state_unknown(
                    "kuru2",
                    format_args!("undecodable TradesPacked in receipt {}", receipt.tx_hash),
                );
                continue;
            };
            for record in trades.records {
                if record.user_id == ctx.account_id && record.updated_size == 0 {
                    slots.gone(record.order_id);
                    emptied.insert(record.order_id);
                }
                run.push(record);
                if !record.match_end {
                    continue;
                }
                // One match ends here: its taker fee is ceiled once.
                let scales = quote_scales(params);
                let quotes: Vec<u128> = run
                    .iter()
                    .map(|r| scales.fill(r.maker_is_buy, u64::from(r.price), r.fill_size))
                    .collect();
                let total: u128 = quotes.iter().sum();
                let fee_atoms =
                    (total * u128::from(trades.effective_taker_fee_pps)).div_ceil(PPS_DENOMINATOR);
                let scale = 10f64.powi(params.quote_asset_decimals as i32);
                let result = results.entry(record.operation_index).or_default();
                if record.outcome != Outcome::None {
                    result.outcome = Some(record.outcome);
                }
                for (fill, quote) in run.drain(..).zip(quotes) {
                    let share = match total {
                        0 => 0.0,
                        _ => fee_atoms as f64 * quote as f64 / total as f64 / scale,
                    };
                    result.fills.push((fill, share));
                }
            }
        }
    }
    ReceiptResults {
        operations: results,
        deleted,
        emptied,
    }
}

fn filled_event(
    params: &KuruOrderBookParams,
    receipt: &KuruTransactionReceipt,
    leg: &PendingKuruTransaction,
    fill: &TradeRecord,
    fee_quote: f64,
    left_book: bool,
) -> KuruOrderEvent {
    KuruOrderEvent::Filled {
        timestamp: receipt.timestamp,
        internal_order_id: leg.internal_order_id.clone(),
        fill_id: fill_id(fill.trade_id),
        side: leg.side.unwrap_or(if fill.maker_is_buy {
            Side::Sell
        } else {
            Side::Buy
        }),
        price: f64::from(fill.price) / params.price_precision as f64,
        quantity: fill.fill_size as f64 / params.size_precision as f64,
        fee_quote,
        transaction_hash: Some(receipt.tx_hash.clone()),
        left_book,
    }
}

/// Fill ids name the market-local trade id, the same one market data carries.
pub fn fill_id(trade_id: u64) -> String {
    format!("kuru2:{trade_id}")
}

/// The events for one leg, from its operation's result.
fn leg_events(
    params: &KuruOrderBookParams,
    receipt: &KuruTransactionReceipt,
    leg: &PendingKuruTransaction,
    kind: Kuru2Leg,
    results: &ReceiptResults,
) -> Vec<KuruOrderEvent> {
    let (timestamp, tx_hash) = (receipt.timestamp, receipt.tx_hash.clone());
    // A cancel succeeded if its order left the book in this transaction:
    // cancelled alone, or replaced in place. Otherwise it was already gone.
    if let Kuru2Leg::Cancel { order_id, .. } = kind {
        return vec![match results.deleted.contains(&order_id) {
            true => KuruOrderEvent::CancelAccepted {
                timestamp,
                internal_order_id: leg.internal_order_id.clone(),
                transaction_hash: Some(tx_hash),
            },
            false => leg.rejected(timestamp, RejectReason::OrderAlreadyFilled, tx_hash),
        }];
    }
    let result = results.operations.get(&kind.operation_index());
    let Some(result) = result else {
        return vec![leg.rejected(
            timestamp,
            RejectReason::VenueError(
                "transaction succeeded without a result for this order".to_owned(),
            ),
            tx_hash,
        )];
    };
    // A placement or IOC that matched in full ends with its last fill, so that
    // fill takes the order off the book: the float order quantity can exceed
    // the raw size that filled by dust no later fill will ever take. Nothing is
    // left to expire, and an Expired after the order filled is an invalid
    // transition. Other outcomes end the order with Expired or leave it
    // resting.
    let ends_on_last_fill = matches!(kind, Kuru2Leg::Place { .. } | Kuru2Leg::Ioc)
        && result.outcome == Some(Outcome::Filled);
    let last = result.fills.len().saturating_sub(1);
    let fills = result.fills.iter().enumerate().map(|(i, (fill, fee))| {
        filled_event(
            params,
            receipt,
            leg,
            fill,
            *fee,
            ends_on_last_fill && i == last,
        )
    });
    let accepted = |venue_order_id: String| KuruOrderEvent::Accepted {
        timestamp,
        internal_order_id: leg.internal_order_id.clone(),
        venue_order_id: VenueOrderId::from(venue_order_id),
        transaction_hash: Some(tx_hash.clone()),
    };
    let expired = KuruOrderEvent::Expired {
        timestamp,
        internal_order_id: leg.internal_order_id.clone(),
        transaction_hash: Some(tx_hash.clone()),
    };
    match kind {
        Kuru2Leg::Cancel { .. } => unreachable!("cancel legs are answered above"),
        Kuru2Leg::Place { .. } => match result.outcome {
            Some(Outcome::PostOnlyNotPlaced) => {
                vec![leg.rejected(
                    timestamp,
                    RejectReason::PostOnlyWouldCross(POST_ONLY_CROSS_REASON.to_owned()),
                    tx_hash,
                )]
            }
            Some(Outcome::Rested) => match result.rested {
                Some(rested) => std::iter::once(accepted(rested.order_id.to_string()))
                    .chain(fills)
                    .collect(),
                None => vec![leg.rejected(
                    timestamp,
                    RejectReason::VenueError("rested without a live record".to_owned()),
                    tx_hash,
                )],
            },
            Some(Outcome::Filled) => std::iter::once(accepted(tx_hash.clone()))
                .chain(fills)
                .collect(),
            // Matching finished with something left that it would not rest.
            Some(_) => std::iter::once(accepted(tx_hash.clone()))
                .chain(fills)
                .chain(std::iter::once(expired))
                .collect(),
            None => vec![leg.rejected(
                timestamp,
                RejectReason::VenueError("no outcome for this order".to_owned()),
                tx_hash,
            )],
        },
        // Without a fill to end it, the order still needs its Expired.
        Kuru2Leg::Ioc if ends_on_last_fill && !result.fills.is_empty() => {
            std::iter::once(accepted(tx_hash.clone()))
                .chain(fills)
                .collect()
        }
        Kuru2Leg::Ioc => std::iter::once(accepted(tx_hash.clone()))
            .chain(fills)
            .chain(std::iter::once(expired))
            .collect(),
    }
}

/// Every leg's events for a call whose intent never ran (its Relay reply was
/// lost, and it expired unrun): each is rejected, and the slots it named
/// settle as they were, as for a reverted transaction, but with no transaction
/// to name.
pub(in crate::kuru) fn events_for_never_ran(
    pending: &PendingKuruTransaction,
    ctx: &Kuru2Context,
    timestamp: Timestamp,
    reason: &str,
) -> Vec<KuruOrderEvent> {
    let legs: Vec<&PendingKuruTransaction> = match pending.batch.is_empty() {
        true => vec![pending],
        false => pending.batch.iter().collect(),
    };
    let mut slots = ctx.slots();
    for leg in &legs {
        if let Some(slot) = leg.kuru2.and_then(Kuru2Leg::slot) {
            slots.settle(slot);
        }
    }
    drop(slots);
    legs.iter()
        .map(|leg| leg.rejected_in(timestamp, RejectReason::NotSent(reason.to_owned()), None))
        .collect()
}

/// Every leg's events from a receipt, and settle the slots the transaction
/// named. A reverted transaction changed nothing, so its slots are as before.
pub(in crate::kuru) fn events_from_receipt(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
) -> Vec<KuruOrderEvent> {
    let legs: Vec<&PendingKuruTransaction> = match pending.batch.is_empty() {
        true => vec![pending],
        false => pending.batch.iter().collect(),
    };
    let mut slots = ctx.slots();
    let results = match receipt.success {
        true => Some(read_receipt(params, ctx, receipt, &mut slots)),
        false => None,
    };
    for leg in &legs {
        if let Some(slot) = leg.kuru2.and_then(Kuru2Leg::slot) {
            slots.settle(slot);
        }
    }
    drop(slots);
    // A failed intent rolls back whole, as a reverted transaction does: the
    // cancels of a batch were rolled back with it, so their orders still rest
    // and each needs a cancel of its own.
    let batch = legs.len() > 1;
    let rolled_back = |leg: &PendingKuruTransaction, failure: RejectReason| {
        let reason = match (batch, leg.action) {
            (true, KuruOnchainAction::Cancel) => RejectReason::BatchRolledBack,
            _ => failure,
        };
        leg.rejected(receipt.timestamp, reason, receipt.tx_hash.clone())
    };
    if let Some(reason) = results
        .as_ref()
        .and_then(|_| relayed_intent_failure(receipt))
    {
        return legs
            .iter()
            .map(|leg| rolled_back(leg, RejectReason::Reverted(reason.clone())))
            .collect();
    }
    let Some(results) = results else {
        return legs
            .iter()
            .map(|leg| {
                rolled_back(
                    leg,
                    RejectReason::Reverted(revert::REVERTED_REASON.to_owned()),
                )
            })
            .collect();
    };
    let mut events: Vec<KuruOrderEvent> = legs
        .iter()
        .flat_map(|leg| {
            let kind = leg.kuru2.expect("KURU2 legs carry their op");
            leg_events(params, receipt, leg, kind, &results)
        })
        .collect();
    let removed = unannounced_removals(receipt, &legs, &results, &events, ctx);
    events.extend(removed);
    events
}

/// Expire each order of ours the transaction removed without any of its legs
/// cancelling it, such as a resting order our own IOC crossed, which the venue
/// removes rather than trades against. Record which order each newly rested order id
/// is, and expire one an earlier receipt already removed.
fn unannounced_removals(
    receipt: &KuruTransactionReceipt,
    legs: &[&PendingKuruTransaction],
    results: &ReceiptResults,
    events: &[KuruOrderEvent],
    ctx: &Kuru2Context,
) -> Vec<KuruOrderEvent> {
    let expired = |internal_order_id: InternalOrderId| KuruOrderEvent::Expired {
        timestamp: receipt.timestamp,
        internal_order_id,
        transaction_hash: Some(receipt.tx_hash.clone()),
    };
    let cancelled: BTreeSet<u64> = legs
        .iter()
        .filter_map(|leg| match leg.kuru2 {
            Some(Kuru2Leg::Cancel { order_id, .. }) => Some(order_id),
            _ => None,
        })
        .collect();
    let mut removed = Vec::new();
    let mut ended_as_rested = Vec::new();
    let mut own_orders = ctx.own_orders();
    // Accepted names a rested order by its numeric order id; one that filled
    // in full is named by its transaction hash and never rests.
    for event in events {
        if let KuruOrderEvent::Accepted {
            internal_order_id,
            venue_order_id,
            ..
        } = event
            && let Ok(order_id) = venue_order_id.as_str().parse::<u64>()
            && own_orders.rested(order_id, internal_order_id.clone())
        {
            eprintln!(
                "KURU2 receipt {}: {internal_order_id} (order {order_id}) was already removed \
                 from the book; expiring it",
                receipt.tx_hash
            );
            ended_as_rested.push(order_id);
            removed.push(expired(internal_order_id.clone()));
        }
    }
    for order_id in &results.emptied {
        own_orders.gone(*order_id);
    }
    for order_id in &results.deleted {
        if cancelled.contains(order_id) || results.emptied.contains(order_id) {
            own_orders.gone(*order_id);
        } else if let Some(internal_order_id) = own_orders.removed_unannounced(*order_id) {
            eprintln!(
                "KURU2 receipt {}: removed {internal_order_id} (order {order_id}) without \
                 cancelling it; expiring it",
                receipt.tx_hash
            );
            removed.push(expired(internal_order_id));
        }
    }
    drop(own_orders);
    // The receipt that rested an order already removed marked its slot taken.
    if !ended_as_rested.is_empty() {
        let mut slots = ctx.slots();
        for order_id in ended_as_rested {
            slots.gone(order_id);
        }
    }
    removed
}

/// Topic of the event Kuru Relay's wrapper logs when a wallet intent inside a
/// successful transaction fails; its data is the ABI-encoded revert bytes.
/// Seen from `0xd32edf6642d917dbbe7b8bf8e5d6f5df6a9fff58` on mainnet.
pub(in crate::kuru) const RELAYED_INTENT_FAILED_TOPIC0: &str =
    "0xbe877e9fd96672907d8df80a513570f0220a522480acbe4c0e8b2c63af9fbec2";

/// Topic of the event the same wrapper logs when a wallet intent succeeds.
pub(in crate::kuru) const RELAYED_INTENT_SUCCEEDED_TOPIC0: &str =
    "0x17f45ae963f99b4d1929ba44f0acd3d95021fd4ccf3ec9af9d3dcdb7417274bd";

/// Prefixes the decoded error of an intent Relay's wrapper caught.
pub(in crate::kuru) const INTENT_FAILED_REASON: &str = "intent failed";

/// The wrapper's outcome logs: one per intent it ran.
fn relayed_intent_outcomes(
    receipt: &KuruTransactionReceipt,
) -> impl Iterator<Item = &KuruTransactionLog> {
    receipt.logs.iter().filter(|log| {
        log.topic0
            .eq_ignore_ascii_case(RELAYED_INTENT_FAILED_TOPIC0)
            || log
                .topic0
                .eq_ignore_ascii_case(RELAYED_INTENT_SUCCEEDED_TOPIC0)
    })
}

/// A fatal for a receipt in which Relay's wrapper ran more than one intent.
/// Receipts are read as one intent's: its records are told apart by op index
/// alone, which two bundled intents (even two of our own keys') would share.
/// None has been seen, so rather than guess which records are ours, the
/// strategy stops.
pub(in crate::kuru) fn bundled_intents(
    receipt: &KuruTransactionReceipt,
) -> Option<KuruClientError> {
    let intents = relayed_intent_outcomes(receipt).count();
    (intents > 1).then(|| {
        KuruClientError::new(format!(
            "KURU2 transaction {} ran {intents} Relay intents; its records cannot be \
             attributed to our legs",
            receipt.tx_hash
        ))
    })
}

/// Why our intent failed inside a successful Relay transaction, if it did.
/// A receipt carries one intent ([`bundled_intents`]), so a failure the
/// wrapper logged is ours; the market records of an intent that failed were
/// rolled back with it.
pub(in crate::kuru) fn relayed_intent_failure(receipt: &KuruTransactionReceipt) -> Option<String> {
    let failure = relayed_intent_outcomes(receipt).find(|log| {
        log.topic0
            .eq_ignore_ascii_case(RELAYED_INTENT_FAILED_TOPIC0)
    })?;
    // ABI `bytes`: offset, length, then the revert data.
    let error = failure
        .data
        .get(32..64)
        .and_then(word_to_u128)
        .and_then(|length| usize::try_from(length).ok())
        .and_then(|length| length.checked_add(64))
        .and_then(|end| failure.data.get(64..end));
    Some(match error {
        Some(error) => format!(
            "{INTENT_FAILED_REASON}: {}",
            revert::decode_revert_data(error)
        ),
        None => format!("{INTENT_FAILED_REASON}: undecodable failure"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `BookUpdatesPacked` `Sentinel` record with a non-`None` outcome and no
    /// `TradesPacked` log decodes an `Ioc` leg as `Accepted` followed by
    /// `Expired` with zero fills. This documents why receipt-only accounting
    /// cannot detect stripped `TradesPacked` logs on its own and needs
    /// independent AccountCore balance reconciliation.
    #[test]
    fn sentinel_outcome_without_trades_decodes_ioc_as_accepted_then_expired() {
        let params = test_params(&[]);
        let ctx = params.kuru2();
        // Sentinel record: order_id = 0, size = 0, outcome = 3 (NotRested / non-None), op = 0.
        let mut header = [0u8; 32];
        header[..5].copy_from_slice(&ctx.account_id.to_be_bytes()[3..]);
        header[6] = 3u8 << 3;
        let mut payload = header.to_vec();
        payload.extend_from_slice(&[0u8; 7]);

        let mut data = vec![0x11; 32];
        push_word_u128(&mut data, 0x40);
        push_word_u128(&mut data, payload.len() as u128);
        data.extend_from_slice(&payload);
        data.resize(data.len().div_ceil(32) * 32, 0);

        let receipt = KuruTransactionReceipt {
            tx_hash: "0xdeadbeef".to_owned(),
            timestamp: 100,
            receipt_poll_start_ts: 90,
            block_number: Some(1),
            block_ts: Some(100),
            success: true,
            effective_gas_price: None,
            logs: vec![KuruTransactionLog {
                address: ctx.market_address.clone(),
                topic0: BOOK_UPDATES_PACKED_TOPIC0.to_owned(),
                data,
                log_index: Some("0x0".to_owned()),
            }],
        };
        let pending = PendingKuruTransaction {
            internal_order_id: InternalOrderId::new("ioc-1"),
            action: KuruOnchainAction::SubmitIoc,
            side: Some(Side::Buy),
            batch: Vec::new(),
            kuru2: Some(Kuru2Leg::Ioc),
        };

        let events = events_from_receipt(&pending, &receipt, &params, ctx);
        assert_eq!(events.len(), 2);
        assert!(matches!(
            &events[0],
            KuruOrderEvent::Accepted {
                internal_order_id,
                ..
            } if internal_order_id == &InternalOrderId::new("ioc-1")
        ));
        assert!(matches!(
            &events[1],
            KuruOrderEvent::Expired {
                internal_order_id,
                ..
            } if internal_order_id == &InternalOrderId::new("ioc-1")
        ));
    }
}
